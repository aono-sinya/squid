module Squid.Tests.MigrationTests

open System
open System.Diagnostics
open System.IO
open System.Reflection
open System.Threading
open System.Threading.Tasks
open Squid
open Squid.Cluster
open Xunit

let private fixture name = Path.Combine(AppContext.BaseDirectory, "Fixtures", name)
let private legacy = fixture "phase7"
let private replicated = fixture "phase7-cluster"

type private Workspace() =
    let root = Directory.CreateTempSubdirectory("squid-migration-tests-")
    member _.Path name = Path.Combine(root.FullName, name)
    interface IDisposable with
        member _.Dispose() =
            if root.Parent.FullName = DirectoryInfo(Path.GetTempPath()).FullName.TrimEnd(Path.DirectorySeparatorChar)
               && root.Name.StartsWith("squid-migration-tests-") then root.Delete(true)

let private equal expected actual =
    if expected <> actual then failwithf "Expected %A, got %A" expected actual

let private require = function
    | Ok x -> x
    | Error e -> failwithf "Unexpected error %A" e

let private oldSchema () =
    let schema = Schema()
    let items = schema.DefineSet("items", Durable, 1, id, Codec.int32, Codec.int32)
    schema, items

type Item = { Id: int; Label: string }

let private newSchema version =
    let schema = Schema()
    let codec = Codec.versioned "inventory" 2 Codec.json<Item>
    let items = schema.DefineSet("inventory", Durable, 2, (fun row -> row.Id), Codec.int32, codec)
    let index = schema.DefineIndex(items, "label", (fun row -> row.Label), Codec.string, version)
    schema, items, index

let private transform n = { Id = n; Label = $"row-{n}" }

let private localPlan revision convert =
    let old, numbers = oldSchema ()
    let target, items, index = newSchema 1
    let plan = MigrationPlan(old, target, revision)
    plan.Transform(numbers, items, convert)
    plan, target, items, index

let private small = { MigrationOptions.Default with RowsPerBatch = 1 }

let interrupt work output =
    let plan, _, _, _ = localPlan "rev1" transform
    let options =
        { small with BatchesCompleted = Some { new IProgress<int> with member _.Report _ = Environment.Exit 42 } }
    plan.MigrateAsync(legacy, work, output, options).GetAwaiter().GetResult() |> ignore
    1

[<Fact>]
let ``phase 7 backup resumes after process death and rollback preserves post-cut writes`` () = task {
    use dir = new Workspace()
    let work, output = dir.Path "work", dir.Path "output"
    let original, numbers = oldSchema ()
    let oldPath, newPath = dir.Path "original", dir.Path "new"
    let! _ = Db.restoreAsync original legacy oldPath
    let info = ProcessStartInfo("dotnet", UseShellExecute = false, CreateNoWindow = true)
    for arg in [Assembly.GetExecutingAssembly().Location; "--interrupt-migration"; work; output] do
        info.ArgumentList.Add arg
    use child = Process.Start info
    do! child.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds 30.)
    equal 42 child.ExitCode
    Assert.False(Directory.Exists output)
    let changed, _, _, _ = localPlan "rev2" transform
    let! _ = Assert.ThrowsAsync<InvalidDataException>(Func<Task>(fun () ->
        changed.MigrateAsync(legacy, work, output, small)))
    let mutable calls = 0
    let plan, target, items, index = localPlan "rev1" (fun n -> calls <- calls + 1; transform n)
    let! resumed = plan.MigrateAsync(legacy, work, output, small)
    equal 1 (require resumed).ResumedBatches
    equal 2 calls
    equal 3 (require resumed).TargetRows["inventory"]
    let! restored = Db.restoreAsync target output newPath
    equal (Some restored) (require resumed).Output
    let! db = Db.openAsync target newPath
    equal (Ok [|transform 1|]) (db.Read(fun view -> view.Find(index, "row-1")))
    do! PersistenceTests.commit db (fun tx ->
        tx.Delete(items, 1)
        tx.Put(items, { Id = 2; Label = "changed" })
        tx.Put(items, transform 4))
    let preserved = dir.Path "before-rollback"
    let! report = Migration.prepareRollbackAsync target output preserved (fun path -> db.BackupAsync path)
    equal { Added = 1; Changed = 1; Deleted = 1 } (require report).Changes["inventory"]
    let! failed = Migration.prepareRollbackAsync target output preserved (fun path -> db.BackupAsync path)
    Assert.True(Result.isError failed)
    do! db.DisposeAsync()
    use! old = Db.openAsync original oldPath
    equal (Ok [|1;2;3|]) (old.Read(fun view -> view.Scan numbers))
    let! _ = Db.restoreAsync target preserved (dir.Path "preserved")
    use! recovered = Db.openAsync target (dir.Path "preserved")
    equal (Ok (None,Some "changed",Some (transform 4)))
        (recovered.Read(fun v -> v.TryGet(items,1), v.TryGet(items,2) |> Option.map _.Label, v.TryGet(items,4)))
}

[<Fact>]
let ``a unique index added by migration checks earlier batches before publication`` () = task {
    use dir = new Workspace()
    let source, _ = oldSchema ()
    let target, items = oldSchema ()
    target.DefineUniqueIndex(items, "parity", (fun n -> n % 2), Codec.orderedInt32, 1) |> ignore
    let plan = MigrationPlan(source, target, "unique-parity")
    let expected = Error [MigrationIssue.UniqueViolation("items", "parity", 3)]
    let! check = plan.ValidateAsync(legacy, small)
    equal expected check
    let attempt () = plan.MigrateAsync(legacy, dir.Path "work", dir.Path "output", small)
    let! first = attempt ()
    equal expected first
    let! resumed = attempt ()
    equal expected resumed
    Assert.False(Directory.Exists(dir.Path "output"))
}

[<Fact>]
let ``preflight reports collisions and row errors without publishing an output`` () = task {
    use dir = new Workspace()
    let plan,_,_,_ = localPlan "bad" (fun n -> if n = 3 then failwith "cannot convert" else transform 1)
    let expected = Error [MigrationIssue.DuplicateKey("inventory",2); MigrationIssue.InvalidRow("items",3,"cannot convert")]
    let! result = plan.ValidateAsync legacy
    equal expected result
    let! attempted = plan.MigrateAsync(legacy, dir.Path "work", dir.Path "output")
    equal expected attempted
    Assert.False(Directory.Exists(dir.Path "output"))
    let old,_ = oldSchema ()
    let target,_,_ = newSchema 1
    let! noRule = MigrationPlan(old,target,"missing").ValidateAsync legacy
    equal (Error [MigrationIssue.MissingRule "items"]) noRule
    let broken = Schema()
    let codec = { Codec.int32 with Decode = fun _ -> Error "old bytes unsupported" }
    broken.DefineSet("items", Durable, 1, id, Codec.int32, codec) |> ignore
    let! errors = MigrationPlan(broken,old,"broken").ValidateAsync legacy
    match errors with
    | Error issues ->
        equal 3 issues.Length
        for e in issues do
            match e with
            | MigrationIssue.InvalidRow("items",_,message) -> Assert.Contains("old bytes unsupported",message)
            | other -> failwithf "Unexpected %A" other
    | _ -> failwith "Unreadable rows must block migration"
}

[<Fact>]
let ``unchanged tables copy through, new tables start empty and drops are explicit`` () = task {
    use dir = new Workspace()
    let original, numbers = oldSchema ()
    let target, copied = oldSchema ()
    let index = target.DefineIndex(copied, "parity", (fun n -> n % 2), Codec.int32, 1)
    target.DefineSet("extra",Durable,1,id,Codec.int32,Codec.int32) |> ignore
    let plan = MigrationPlan(original,target,"keep")
    let! dryRun = plan.ValidateAsync legacy
    equal (Map.ofList ["items",3; "extra",0]) (require dryRun).TargetRows
    equal None (require dryRun).Output
    let! saved = plan.MigrateAsync(legacy,dir.Path "work",dir.Path "output")
    equal (require dryRun).TargetRows (require saved).Output.Value.TableRows
    let! _ = Db.restoreAsync target (dir.Path "output") (dir.Path "restored")
    use! copy = Db.openAsync target (dir.Path "restored")
    equal (Ok [|1;3|]) (copy.Read(fun view -> view.Find(index,1)))
    let drop = MigrationPlan(original,Schema(),"drop")
    drop.Drop numbers
    let! empty = drop.MigrateAsync(legacy,dir.Path "drop-work",dir.Path "empty")
    equal Map.empty (require empty).TargetRows
    let! verified = Backup.verifyAsync (Schema()) (dir.Path "empty")
    equal 0 verified.PartCount
}

[<Fact>]
let ``cancelled migration rejects damaged checkpoints and leaves the source readable`` () = task {
    use dir = new Workspace()
    use stop = new CancellationTokenSource()
    let plan, _, _, _ = localPlan "cancel" transform
    let work, output = dir.Path "work", dir.Path "output"
    let settings =
        { small with CancellationToken = stop.Token
                     BatchesCompleted = Some { new IProgress<int> with member _.Report _ = stop.Cancel() } }
    let! _ = Assert.ThrowsAnyAsync<OperationCanceledException>(Func<Task>(fun () ->
        plan.MigrateAsync(legacy,work,output,settings)))
    File.WriteAllBytes(Directory.GetFiles(work,"batch-*.bin") |> Array.exactlyOne, [|1uy|])
    let! _ = Assert.ThrowsAsync<InvalidDataException>(Func<Task>(fun () -> plan.MigrateAsync(legacy,work,output,small)))
    Assert.False(Directory.Exists output)
    let old,_ = oldSchema ()
    let! verified = Backup.verifyAsync old legacy
    equal 3 verified.TableRows["items"]
}

let private commands =
    { Command = Codec.int32; Reply = Codec.int32; Handle = fun _ n -> Ok(n*2) }

[<Fact>]
let ``preflight decodes both legacy and unacknowledged successful replies`` () = task {
    let old, _ = oldSchema ()
    let unreadable = { commands with Reply = { Codec.int32 with Decode = fun _ -> Error "unreadable reply" } }
    let plan = Cluster.migrationPlan "bad-replies" old commands old unreadable
    let! result = plan.ValidateAsync replicated
    equal (Error [MigrationIssue.InvalidReply "unreadable reply"; MigrationIssue.InvalidReply "unreadable reply"]) result
}

[<Fact>]
let ``contract versions determine upgrade policy and protect persistent indexes`` () = task {
    use dir = new Workspace()
    let v1,_,_ = newSchema 1
    let v2,_,_ = newSchema 2
    let old = Commands.versioned "inventory" 1 1 commands
    let next = Commands.versioned "inventory" 2 2 commands
    let before = Cluster.contract v1 old
    equal UpgradeCompatibility.Rolling (Cluster.compareContracts before (Cluster.contract v1 old))
    equal (UpgradeCompatibility.StopAll ["indexes"; "command"; "reply"])
        (Cluster.compareContracts before (Cluster.contract v2 next))
    let! db = Db.openAsync v1 (dir.Path "database")
    do! db.DisposeAsync()
    let! _ = Assert.ThrowsAsync<InvalidDataException>(Func<Task>(fun () -> Db.openAsync v2 (dir.Path "database")))
    let members = ClusterTests.endpoints () |> List.ofArray
    let options = Cluster.options (Guid.NewGuid()) (dir.Path "node") members.Head members
    let! node = Cluster.startAsync options v1 old
    do! (node :> IAsyncDisposable).DisposeAsync()
    let! _ = Assert.ThrowsAsync<InvalidDataException>(Func<Task>(fun () -> Cluster.startAsync options v2 old))
    let! _ = Assert.ThrowsAsync<InvalidDataException>(Func<Task>(fun () -> Cluster.startAsync options v1 next))
    return ()
}

[<Fact>]
let ``migration keeps legacy and session deduplication while converting replies and rebuilding indexes`` () = task {
    use dir = new Workspace()
    let old, numbers = oldSchema ()
    let target, items, index = newSchema 1
    let mutable calls = 0
    let next =
        { Command = Codec.int32; Reply = Codec.versioned "result" 2 Codec.string
          Handle = fun tx n ->
              calls <- calls + 1
              tx.Put(items, transform n)
              Ok (string (n*2)) }
    let incompatible = { next with Command = Codec.versioned "request" 2 Codec.int32 }
    let wrong = Cluster.migrationPlan "bad" old commands target incompatible
    wrong.Transform(numbers,items,transform)
    let! issues = wrong.ValidateAsync replicated
    equal (Error [MigrationIssue.UnsupportedCommand "int32-le"; MigrationIssue.UnsupportedReply "int32-le"]) issues
    let plan = Cluster.migrationWithReplies "v2" old commands target next string
    plan.Transform(numbers,items,transform)
    let! valid = plan.ValidateAsync replicated
    equal 3 (require valid).Source.ReceiptCount
    let output = dir.Path "converted"
    let! result = plan.MigrateAsync(replicated,dir.Path "work",output,small)
    equal 1 (require result).Output.Value.SessionCount
    let members = ClusterTests.endpoints () |> List.ofArray
    let clusterId, path = Guid.NewGuid(), dir.Path "cluster"
    let! _ = Cluster.restoreAsync clusterId members target next output path
    let start i = ClusterTests.startReplica (Cluster.options clusterId (Path.Combine(path,string i)) members[i] members) target next
    use! a = start 0
    use! b = start 1
    use! c = start 2
    use timeout = new CancellationTokenSource(TimeSpan.FromSeconds 15.)
    let mutable leader = None
    while leader.IsNone do
        do! Task.Delay(50,timeout.Token)
        match [a;b;c] |> List.tryFind _.IsLeader with
        | Some node ->
            let! probe = node.ReadAsync ignore
            if Result.isOk probe then leader <- Some node
        | None -> ()
    let node = leader.Value
    let id = Guid.Parse("11111111-1111-1111-1111-111111111111")
    let key n = { SessionId = Guid.Parse("22222222-2222-2222-2222-222222222222"); Sequence = n }
    let! original = node.ExecuteAsync(id,1)
    let! deleted = node.ExecuteSessionAsync(key 1L,2)
    let! successful = node.ExecuteSessionAsync(key 2L,3)
    let! rejected = node.ExecuteSessionAsync(key 3L,-1)
    let! sealedSession = node.ExecuteSessionAsync(key 4L,4)
    equal (Ok "2") original
    equal (Error AlreadyAcknowledged) deleted
    equal (Ok "6") successful
    equal (Error (Rejected "negative")) rejected
    equal (Error SessionSealed) sealedSession
    equal 0 calls
    let! indexed = node.ReadAsync(fun view -> view.Find(index,"row-2"))
    equal (Ok [|transform 2|]) indexed
    let! fresh = node.ExecuteAsync(Guid.NewGuid(),4)
    equal (Ok "8") fresh
    equal 1 calls
    let! rollback = Migration.prepareRollbackAsync target output (dir.Path "rollback") (fun p -> node.BackupAsync p)
    equal 1 (require rollback).Changes["inventory"].Added
    equal 4 (require rollback).Preserved.ReceiptCount
}
