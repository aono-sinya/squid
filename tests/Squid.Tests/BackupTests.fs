module Squid.Tests.BackupTests

open System
open System.Diagnostics
open System.IO
open System.Reflection
open System.Threading
open System.Threading.Tasks
open Xunit
open Squid
open Squid.Cluster
open Squid.Tests.PersistenceTests

let private equal expected actual =
    if expected <> actual then failwithf "Expected %A, got %A" expected actual

let private require = function
    | Ok value -> value
    | Error error -> failwithf "Unexpected error %A" error

type private Workspace() =
    let dir = Directory.CreateTempSubdirectory("squid-backup-tests-")
    member _.Path name = Path.Combine(dir.FullName, name)
    member _.Stages = dir.GetDirectories(".squid-staging-*")
    interface IDisposable with
        member _.Dispose() =
            if dir.Parent.FullName = DirectoryInfo(Path.GetTempPath()).FullName.TrimEnd(Path.DirectorySeparatorChar)
               && dir.Name.StartsWith("squid-backup-tests-") then dir.Delete(true)

type private PausedExport() =
    let entered = TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
    let resume = new ManualResetEventSlim()
    member _.Options =
        { BackupOptions.Default with
            PartBytes = 1L
            PartsWritten = Some { new IProgress<int> with
                                    member _.Report(n) =
                                        if n = 1 then
                                            entered.TrySetResult() |> ignore
                                            if not (resume.Wait(TimeSpan.FromSeconds 15.)) then failwith "Export stalled" } }
    member _.Wait() = entered.Task.WaitAsync(TimeSpan.FromSeconds 10.)
    member _.Resume() = resume.Set()
    interface IDisposable with
        member _.Dispose() =
            resume.Set()
            resume.Dispose()

type private Inventory() =
    let schema = Schema()
    let stock = schema.DefineSet("stock", Durable, 1, (fun (_: int) -> 0), Codec.int32, Codec.int32)
    let orders = schema.DefineSet("orders", Durable, 1, id, Codec.int32, Codec.int32)
    let group = schema.DefineIndex(orders, "parity", (fun n -> n % 2), Codec.int32)
    member _.Schema = schema
    member _.Reserve (tx: ITransaction) id =
        let remaining = defaultArg (tx.TryGet(stock, 0)) 10 - 1
        tx.Put(stock, remaining)
        tx.Put(orders, id)
        if id < 0 then Error "invalid order" else Ok remaining
    member _.Read (view: IReadView) =
        view.TryGet(stock, 0), view.Scan orders, view.Find(group, 1)
    member this.Commands = { Command = Codec.int32; Reply = Codec.int32; Handle = this.Reserve }

[<Fact>]
let ``online backup captures durable rows and sequence while updates and checkpoints continue`` () = task {
    use work = new Workspace()
    let items = Inventory()
    let schema = items.Schema
    let cache = schema.DefineSet("cache", Memory, 1, id, Codec.int32, Codec.int32)
    let backup, target = work.Path "backup", work.Path "restored"
    use! db = Db.openAsync schema (work.Path "live")
    do! commit db (fun tx -> tx.Put(cache, 1))
    do! commit db (fun tx -> equal (Ok 9) (items.Reserve tx 1))
    use paused = new PausedExport()
    let saving = db.BackupAsync(backup, paused.Options)
    do! paused.Wait()
    Assert.False(Directory.Exists backup)
    do! commit db (fun tx -> equal (Ok 8) (items.Reserve tx 2))
    let! rotated = db.CheckpointAsync()
    equal (Ok ()) rotated
    paused.Resume()
    let! result = saving
    let report = require result
    equal 1L report.Info.Position
    equal 2 report.Info.PartCount
    equal (Map.ofList ["orders", 1; "stock", 1]) report.Info.TableRows
    Assert.True(report.SnapshotDuration > TimeSpan.Zero)
    Assert.True(report.PeakManagedBytes > 0L && report.AllocatedBytes > 0L)
    let! verified = Backup.verifyAsync schema backup
    equal report.Info verified
    Directory.CreateDirectory target |> ignore
    let! restored = Db.restoreAsync schema backup target
    equal verified restored
    use! copy = Db.openAsync schema target
    equal 1L copy.Status.Durability.Value.Sequence
    equal (Ok None) (copy.Read(fun v -> v.TryGet(cache, 1)))
    equal (Ok (Some 9, [|1|], [|1|])) (copy.Read items.Read)
    equal (Ok (Some 8, [|1; 2|], [|1|])) (db.Read items.Read)
    do! commit copy (fun tx -> equal (Ok 8) (items.Reserve tx 3))
    equal 2L copy.Status.Durability.Value.Sequence
    let! _ = Assert.ThrowsAsync<IOException>(Func<Task>(fun () -> Db.restoreAsync schema backup target))
    equal (Ok (Some 8, [|1; 3|], [|1; 3|])) (copy.Read items.Read)
}

[<Theory>]
[<InlineData("backup.manifest")>]
[<InlineData("part-00000000.bin")>]
let ``corrupt backup cannot be verified or restored and live database is unchanged`` (name: string) = task {
    use work = new Workspace()
    let schema, numbers, _, _ = tables ()
    let backup, target = work.Path "backup", work.Path "target"
    use! db = Db.openAsync schema (work.Path "live")
    do! commit db (fun tx -> tx.Put(numbers, 7))
    let! result = db.BackupAsync backup
    require result |> ignore
    let path = Path.Combine(backup, name)
    let bytes = File.ReadAllBytes path
    bytes[0] <- bytes[0] ^^^ 1uy
    File.WriteAllBytes(path, bytes)
    let! _ = Assert.ThrowsAsync<InvalidDataException>(Func<Task>(fun () -> Backup.verifyAsync schema backup))
    let! _ = Assert.ThrowsAsync<InvalidDataException>(Func<Task>(fun () -> Db.restoreAsync schema backup target))
    Assert.False(Directory.Exists target)
    equal (Ok [|7|]) (db.Read(fun view -> view.Scan numbers))
    do! commit db (fun tx -> tx.Put(numbers, 8))
}

[<Fact>]
let ``cancellation after a part leaves no published output and rejects unsafe paths`` () = task {
    use work = new Workspace()
    let schema, numbers, _, _ = tables ()
    let live, backup = work.Path "live", work.Path "backup"
    use! db = Db.openAsync schema live
    do! commit db (fun tx -> tx.Put(numbers, 1); tx.Put(numbers, 2))
    use cancel = new CancellationTokenSource()
    let settings =
        { BackupOptions.Default with
            PartBytes = 1L
            CancellationToken = cancel.Token
            PartsWritten = Some { new IProgress<int> with member _.Report(_) = cancel.Cancel() } }
    let! _ = Assert.ThrowsAnyAsync<OperationCanceledException>(Func<Task>(fun () -> db.BackupAsync(backup, settings)))
    Assert.Empty work.Stages
    Assert.False(Directory.Exists backup)
    let! unsafePath = db.BackupAsync(Path.Combine(live, "bad"))
    Assert.True(Result.isError unsafePath)
    let! saved = db.BackupAsync backup
    require saved |> ignore
    let! overwrite = db.BackupAsync backup
    Assert.True(Result.isError overwrite)
    let! _ = Assert.ThrowsAsync<InvalidDataException>(Func<Task>(fun () -> Backup.verifyAsync (Schema()) backup))
    let! verified = Backup.verifyAsync schema backup
    equal 2 verified.TableRows["numbers"]
}

[<Fact>]
let ``cluster restore cancellation before publication preserves the live directory and allows retry`` () = task {
    use work = new Workspace()
    let items = Inventory()
    let live,backup,target = work.Path "live",work.Path "backup",work.Path "replicas"
    let members = ClusterTests.endpoints () |> List.ofArray
    use! db = Db.openAsync items.Schema live
    do! commit db (fun tx -> equal (Ok 9) (items.Reserve tx 1))
    let! report = db.BackupAsync backup
    let info = (require report).Info
    let restore output options =
        Cluster.restoreWithOptionsAsync (Guid.NewGuid()) members items.Schema items.Commands backup output options
    let! _ = Assert.ThrowsAsync<IOException>(Func<Task>(fun () -> restore live RestoreOptions.Default))
    for stopAt in [1;3] do
        use stop = new CancellationTokenSource()
        let progress = ResizeArray<int>()
        let settings =
            { CancellationToken = stop.Token
              ReplicasWritten = Some { new IProgress<int> with
                                           member _.Report n =
                                               progress.Add n
                                               if n = stopAt then stop.Cancel() } }
        let pending = restore target settings
        let! _ = Assert.ThrowsAnyAsync<OperationCanceledException>(Func<Task>(fun () -> pending))
        Assert.True(pending.IsCanceled)
        equal [1..stopAt] (List.ofSeq progress)
        Assert.Empty work.Stages
        Assert.False(Directory.Exists target)
        let! verified = Backup.verifyAsync items.Schema backup
        equal info verified
    let! restored = restore target RestoreOptions.Default
    equal info restored
    for n in 0..2 do Assert.True(File.Exists(Path.Combine(target,string n,"cluster.seed")))
    equal (Ok (Some 9,[|1|],[|1|])) (db.Read items.Read)
    do! commit db (fun tx -> equal (Ok 8) (items.Reserve tx 2))
}

[<Fact>]
let ``process exit during export leaves the source usable and never publishes a partial backup`` () = task {
    use work = new Workspace()
    let schema, numbers, _, _ = tables ()
    let live, backup = work.Path "live", work.Path "backup"
    let! first = Db.openAsync schema live
    do! commit first (fun tx -> tx.Put(numbers, 1); tx.Put(numbers, 2))
    do! first.DisposeAsync()
    let info = ProcessStartInfo("dotnet", UseShellExecute = false, CreateNoWindow = true)
    for arg in [ Assembly.GetExecutingAssembly().Location; "--interrupt-backup"; live; backup ] do
        info.ArgumentList.Add arg
    use child = Process.Start info
    do! child.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds 30.)
    equal 42 child.ExitCode
    Assert.False(Directory.Exists backup)
    let stage = Array.exactlyOne work.Stages
    let! _ = Assert.ThrowsAsync<FileNotFoundException>(Func<Task>(fun () -> Backup.verifyAsync schema stage.FullName))
    use! db = Db.openAsync schema live
    equal (Ok [|1; 2|]) (db.Read(fun v -> v.Scan numbers))
    let! retry = db.BackupAsync backup
    let! verified = Backup.verifyAsync schema backup
    equal verified (require retry).Info
}

let private replicas id members directory (items: Inventory) action = task {
    let start i =
        let options = Cluster.options id (Path.Combine(directory, string i)) (List.item i members) members
        ClusterTests.startReplica { options with SnapshotEvery = 3 } items.Schema items.Commands
    use! a = start 0
    use! b = start 1
    use! c = start 2
    use timeout = new CancellationTokenSource(TimeSpan.FromSeconds 15.)
    let mutable leader = None
    while leader.IsNone do
        do! Task.Delay(50, timeout.Token)
        match [a; b; c] |> List.tryFind _.IsLeader with
        | Some node ->
            let! probe = node.ReadAsync ignore
            if Result.isOk probe then leader <- Some node
        | None -> ()
    return! action leader.Value
}

[<Fact>]
let ``new cluster restores the same rows and receipts and reconciles post-cut requests before retry`` () = task {
    use work = new Workspace()
    let items = Inventory()
    let oldId, newId = Guid.NewGuid(), Guid.NewGuid()
    let members = ClusterTests.endpoints () |> List.ofArray
    let accepted, rejected, later = Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid()
    let backup, target = work.Path "backup", work.Path "new"
    let! info = replicas oldId members (work.Path "original") items (fun node -> task {
        let! first = node.ExecuteAsync(accepted, 1)
        equal (Ok 9) first
        let! refused = node.ExecuteAsync(rejected, -1)
        equal (Error (Rejected "invalid order")) refused
        let position = node.LocalStatus.AppliedIndex
        use paused = new PausedExport()
        let saving = node.BackupAsync(backup, paused.Options)
        do! paused.Wait()
        let! after = node.ExecuteAsync(later, 2)
        equal (Ok 8) after
        paused.Resume()
        let! result = saving
        let info = (require result).Info
        equal position info.Position
        equal (Some oldId) info.SourceClusterId
        equal 4 info.PartCount
        equal 2 info.ReceiptCount
        return info
    })
    let! verified = Backup.verifyAsync items.Schema backup
    equal info verified
    let! journal = Cluster.checkRequestsAsync items.Schema items.Commands backup [accepted, 1; rejected, -1; later, 2]
    equal BackupRequest.Accepted journal[accepted]
    equal BackupRequest.Rejected journal[rejected]
    equal BackupRequest.NotRecorded journal[later]
    let! mismatch = Cluster.checkRequestsAsync items.Schema items.Commands backup [accepted, 2]
    equal BackupRequest.Conflict mismatch[accepted]
    let restore id cmds = Cluster.restoreAsync id members items.Schema cmds backup target
    let! _ = Assert.ThrowsAsync<InvalidDataException>(Func<Task>(fun () -> restore oldId items.Commands))
    let incompatible = { items.Commands with Reply = { Codec.int32 with FormatId = "new" } }
    let! _ = Assert.ThrowsAsync<InvalidDataException>(Func<Task>(fun () -> restore newId incompatible))
    let! _ = Assert.ThrowsAsync<InvalidDataException>(Func<Task>(fun () -> Db.restoreAsync items.Schema backup target))
    Assert.False(Directory.Exists target)
    let! restored = restore newId items.Commands
    equal info restored
    do! replicas newId members target items (fun node -> task {
        let! replay = node.ExecuteAsync(accepted, 1)
        equal (Ok 9) replay
        let! refused = node.ExecuteAsync(rejected, -1)
        equal (Error (Rejected "invalid order")) refused
        let! before = node.ReadAsync items.Read
        equal (Ok (Some 9, [|1|], [|1|])) before
        equal 2 node.LocalStatus.ReceiptCount
        // The retained client journal says order 2 succeeded after the backup.
        // Only after checking the restored orders can we explicitly replay it.
        match journal[later], require before with
        | BackupRequest.NotRecorded, (_, orders, _) when not (Array.contains 2 orders) ->
            let! result = node.ExecuteAsync(later, 2)
            equal (Ok 8) result
        | _ -> failwith "Unreconciled request"
    })
    do! replicas newId members target items (fun node -> task {
        let! after = node.ReadAsync items.Read
        equal (Ok (Some 8, [|1; 2|], [|1|])) after
        let! replay = node.ExecuteAsync(accepted, 1)
        equal (Ok 9) replay
        equal 3 node.LocalStatus.ReceiptCount
    })
}

[<Fact>]
let ``session fences and acknowledged sequences survive backup restoration and restart`` () = task {
    use work = new Workspace()
    let items = Inventory()
    let members = ClusterTests.endpoints () |> List.ofArray
    let backup, target = work.Path "saved", work.Path "new"
    let id, expired, restoredId = Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid()
    let key n = { SessionId = id; Sequence = n }
    let expect expected operation = task {
        let! actual = (operation: Task<_>)
        equal expected actual
    }
    do! replicas (Guid.NewGuid()) members (work.Path "old") items (fun node -> task {
        do! node.OpenSessionAsync id |> expect (Ok ())
        do! node.OpenSessionAsync expired |> expect (Ok ())
        do! node.ExpireSessionAsync expired |> expect (Ok ())
        do! node.ExecuteSessionAsync(key 1L, 1) |> expect (Ok 9)
        do! node.ExecuteSessionAsync(key 2L, -1) |> expect (Error (Rejected "invalid order"))
        do! node.ExecuteSessionAsync(key 3L, 3) |> expect (Ok 8)
        do! node.AcknowledgeAsync(id, 1L) |> expect (Ok ())
        let! saved = node.BackupAsync(backup, { BackupOptions.Default with PartBytes = 1L })
        equal 2 (require saved).Info.SessionCount
        equal 2 (require saved).Info.ReceiptCount
        do! node.ExecuteSessionAsync(key 4L, 4) |> expect (Ok 7)
    })
    let! journal = Cluster.checkSessionRequestsAsync items.Schema items.Commands backup
                        [key 1L, 1; key 2L, -1; key 3L, 3; key 4L, 4]
    equal BackupRequest.Acknowledged journal[key 1L]
    equal BackupRequest.Rejected journal[key 2L]
    equal BackupRequest.Accepted journal[key 3L]
    equal BackupRequest.NotRecorded journal[key 4L]
    let! _ = Cluster.restoreAsync restoredId members items.Schema items.Commands backup target
    for _ in 1..2 do
        do! replicas restoredId members target items (fun node -> task {
            do! node.OpenSessionAsync expired |> expect (Error SessionExpired)
            do! node.ExecuteSessionAsync(key 1L, 1) |> expect (Error AlreadyAcknowledged)
            do! node.ExecuteSessionAsync(key 2L, -1) |> expect (Error (Rejected "invalid order"))
            do! node.ExecuteSessionAsync(key 3L, 3) |> expect (Ok 8)
            do! node.ExecuteSessionAsync(key 4L, 4) |> expect (Error SessionSealed)
            do! node.ReadAsync items.Read |> expect (Ok (Some 8, [|1;3|], [|1;3|]))
        })
}

[<Fact>]
let ``standalone backup seeds fresh replicas without memory tables or request history`` () = task {
    use work = new Workspace()
    let items = Inventory()
    let cache = items.Schema.DefineSet("cache", Memory, 1, id, Codec.int32, Codec.int32)
    let backup, target = work.Path "backup", work.Path "cluster"
    use! db = Db.openAsync items.Schema (work.Path "local")
    do! commit db (fun tx -> tx.Put(cache, 3))
    do! commit db (fun tx -> equal (Ok 9) (items.Reserve tx 1))
    let! result = db.BackupAsync backup
    require result |> ignore
    let id = Guid.NewGuid()
    let members = ClusterTests.endpoints () |> List.ofArray
    let replica = Inventory()
    let! _ = Cluster.restoreAsync id members replica.Schema replica.Commands backup target
    do! replicas id members target replica (fun node -> task {
        equal 0 node.LocalStatus.ReceiptCount
        let! current = node.ReadAsync replica.Read
        equal (Ok (Some 9, [|1|], [|1|])) current
        for n in 2..5 do
            let! ok = node.ExecuteAsync(Guid.NewGuid(), n)
            equal (Ok (10 - n)) ok
    })
    do! replicas id members target replica (fun node -> task {
        let! latest = node.ReadAsync replica.Read
        equal (Ok (Some 5, [|1; 2; 3; 4; 5|], [|1; 3; 5|])) latest
    })
    File.Delete(Path.Combine(target, "0", "cluster.seed"))
    let options = Cluster.options id (Path.Combine(target, "0")) members[0] members
    let! _ = Assert.ThrowsAsync<InvalidDataException>(Func<Task>(fun () ->
        Cluster.startAsync options replica.Schema replica.Commands))
    return ()
}
