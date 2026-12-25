module Squid.Tests.DiskTests

open System
open System.Diagnostics
open System.IO
open System.Reflection
open System.Threading
open System.Threading.Tasks
open Squid
open Squid.Tests.PersistenceTests
open Xunit

let private equal expected actual =
    if actual <> expected then failwithf "Expected %A, got %A" expected actual

let private require = function Ok value -> value | Error e -> failwithf "%A" e
let private timeout = TimeSpan.FromSeconds 15.

type private Workspace() =
    let dir = Directory.CreateTempSubdirectory("squid-disk-tests-")
    member _.Path name = Path.Combine(dir.FullName,name)
    interface IDisposable with
        member _.Dispose() =
            if dir.Parent.FullName = DirectoryInfo(Path.GetTempPath()).FullName.TrimEnd(Path.DirectorySeparatorChar)
               && dir.Name.StartsWith("squid-disk-tests-") then dir.Delete(true)

let private define storage =
    let schema = Schema()
    let data = schema.DefineSet("data",storage,1,fst,Codec.string,Codec.pair Codec.string Codec.int32)
    let meta = schema.DefineSet("meta",Durable,1,id,Codec.int32,Codec.int32)
    let volatile = schema.DefineSet("volatile",Memory,1,id,Codec.int32,Codec.int32)
    schema,data,meta,volatile

let private get (db: IDatabase) table key = db.Read(fun v -> v.TryGet(table,key)) |> require
let private checkpoint (db: IDatabase) = task {
    let! result = db.CheckpointAsync()
    require result
}

[<Fact>]
let ``disk set rejects unsupported schema and access paths explicitly`` () = task {
    use dir = new TempDb()
    let schema = Schema()
    let rows = schema.DefineSet("disk",Disk,1,id,Codec.int32,Codec.int32)
    let rejects f = Assert.Throws<ArgumentException>(Action f) |> ignore
    rejects (fun () -> schema.DefineBag("bag",Disk,1,id,Codec.int32,Codec.int32) |> ignore)
    rejects (fun () -> schema.DefineIndex(rows,"idx",id,Codec.int32) |> ignore)
    rejects (fun () -> schema.DefineUniqueIndex(rows,"idx",id,Codec.int32,1) |> ignore)
    rejects (fun () -> schema.DefineOnlineIndex(rows,"idx",id,Codec.int32,1) |> ignore)
    rejects (fun () -> Db.openMemory schema |> ignore)
    rejects (fun () -> Db.openAsyncWithOptions { DatabaseOptions.Default with DiskCacheBytes = -1L } schema dir.Path |> ignore)
    let commands : Squid.Cluster.Commands<int,int> =
        { Command = Codec.int32; Reply = Codec.int32; Handle = fun _ n -> Ok n }
    rejects (fun () -> Squid.Cluster.Cluster.contract schema commands |> ignore)
    use! db = Db.openAsync schema dir.Path
    let invalid = function Error (InvalidUsage _) -> () | result -> failwithf "%A" result
    db.Read(fun v -> v.Scan rows) |> invalid
    db.Read(fun v -> v.Range(rows,KeyRange.all,1)) |> invalid
    db.Read(fun v -> v.Fold(rows,0,(+))) |> invalid
    db.Read(fun v -> v.Choose(rows,1,Some)) |> invalid
    db.OpenCursor(rows,KeyRange.all) |> invalid
    db.Subscribe(rows) |> invalid
}

[<Fact>]
let ``disk and durable share group commit, rollback and checkpoint visibility`` () = task {
    use dir = new TempDb()
    let schema,data,meta,volatile = define Disk
    let settings = { DatabaseOptions.Default with MaxGroupCommitSize = 8; DiskCacheBytes = 160L }
    let! db = Db.openAsyncWithOptions settings schema dir.Path
    do! commit db (fun tx ->
        tx.Put(data,("a",0))
        tx.Put(meta,42)
        let aborted = tx.Savepoint(fun nested ->
            nested.Delete(data,"a")
            nested.Put(data,("b",999))
            Error "abort" : Result<unit,_>)
        equal (Error "abort") aborted
        equal (Some ("a",0)) (tx.TryGet(data,"a")))
    let! rejected = db.Transact(fun tx ->
        tx.Put(data,("a",99))
        tx.Put(volatile,1)
        Ok () : Result<unit,unit>)
    equal (Error (Failed MixedStorage)) rejected
    equal None (get db volatile 1)
    let increment _ = commit db (fun tx ->
        Assert.True(tx.UpdateIf(data,"a",Option.isSome,fun old -> Some ("a",1 + snd old.Value))))
    let! _ = Array.init 50 increment |> Task.WhenAll
    equal (Some ("a",50)) (get db data "a")
    equal (Some ("a",50)) (get db data "a")
    Assert.True(db.Status.DiskCache.Value.Hits > 0L)
    do! checkpoint db
    equal 1 db.Status.TableRows["data"]
    do! commit db (fun tx ->
        tx.Put(data,("a",51))
        tx.Put(data,("b",11))
        tx.Delete(data,"missing"))
    equal (Some ("a",51)) (get db data "a")
    equal (Some ("b",11)) (get db data "b")
    equal (Some ("a",51)) (get db data "a")
    let cache = db.Status.DiskCache.Value
    equal 1 cache.Entries
    Assert.InRange(cache.UsedBytes,1L,160L)
    equal 2 db.Status.TableRows["data"]
    do! db.DisposeAsync()
    equal 0 db.Status.DiskCache.Value.Entries
    use! recovered = Db.openAsync schema dir.Path
    equal (Some ("a",51)) (get recovered data "a")
    equal (Some ("b",11)) (get recovered data "b")
    equal (Some 42) (get recovered meta 42)
}

[<Fact>]
let ``pinned readers and delayed backups survive replacement deletion and compaction`` () = task {
    use space = new Workspace()
    let schema,data,_,_ = define Disk
    use! db = Db.openAsync schema (space.Path "live")
    do! commit db (fun tx -> for k in 1..50 do tx.Put(data,(string k,k)))
    do! checkpoint db
    do! commit db (fun tx -> tx.Put(data,("1",101)))
    use entered = new ManualResetEventSlim()
    use exporting = new ManualResetEventSlim()
    use resume = new ManualResetEventSlim()
    let reading = Task.Run(fun () -> db.Read(fun v ->
        entered.Set()
        Assert.True(resume.Wait timeout)
        v.TryGet(data,"1"), v.TryGet(data,"49")))
    let settings =
        { BackupOptions.Default with PartBytes = 1L
                                     PartsWritten = Some { new IProgress<int> with
                                        member _.Report n =
                                            if n = 1 then
                                                exporting.Set()
                                                Assert.True(resume.Wait timeout) } }
    let backup = db.BackupAsync(space.Path "backup", settings)
    try
        Assert.True(entered.Wait timeout)
        Assert.True(exporting.Wait timeout)
        do! commit db (fun tx ->
            tx.Put(data,("1",201))
            tx.Delete(data,"49"))
        do! checkpoint db
        equal (Some ("1",201)) (get db data "1")
        equal None (get db data "49")
    finally resume.Set()
    let! old = reading
    equal (Ok (Some ("1",101),Some ("49",49))) old
    let! report = backup
    equal 50 (require report).Info.TableRows["data"]
    let! _ = Db.restoreAsync schema (space.Path "backup") (space.Path "copy")
    use! copy = Db.openAsync schema (space.Path "copy")
    equal (Some ("1",101)) (get copy data "1")
    equal (Some ("49",49)) (get copy data "49")
}

[<Fact>]
let ``mixed key lengths survive streaming merges and Durable to Disk to Durable migration`` () = task {
    use space = new Workspace()
    let path = space.Path "db"
    let normal,rows,_,_ = define Durable
    let disk,data,_,_ = define Disk
    let keys = [| ""; "z"; "a"; "bb"; "aaa"; "あ"; "one"; "two"; "three"; "🔑" |]
    let mutable model = Map.empty
    let! seed = Db.openAsync normal path
    do! commit seed (fun tx ->
        for key in keys do
            tx.Put(rows,(key,1))
            model <- model.Add(key,1))
    do! checkpoint seed
    do! commit seed (fun tx -> tx.Delete(rows,"z"))
    model <- model.Remove "z"
    do! seed.DisposeAsync()
    let! db = Db.openAsyncWithOptions { DatabaseOptions.Default with DiskCacheBytes = 0L } disk path
    let random = Random 20
    for step in 1..75 do
        let key = keys[random.Next keys.Length]
        do! commit db (fun tx ->
            if step % 3 = 0 then
                tx.Delete(data,key)
                model <- model.Remove key
            else
                tx.Put(data,(key,step))
                model <- model.Add(key,step))
        if step % 11 = 0 then do! checkpoint db
        equal model.Count db.Status.TableRows["data"]
        for k in keys do equal (model.TryFind k |> Option.map (fun v -> k,v)) (get db data k)
    equal 0L db.Status.DiskCache.Value.UsedBytes
    let! saved = db.BackupAsync(space.Path "backup")
    let! info = Backup.verifyAsync disk (space.Path "backup")
    equal (require saved).Info info
    do! db.DisposeAsync()
    let! _ = Db.restoreAsync normal (space.Path "backup") (space.Path "copy")
    for target in [path;space.Path "copy"] do
        use! opened = Db.openAsync normal target
        equal model (opened.Read(fun v -> Map.ofArray (v.Scan rows)) |> require)
    let plan = MigrationPlan(disk,normal,"disk-to-durable")
    let! migrated = plan.MigrateAsync(space.Path "backup",space.Path "work",space.Path "migrated")
    equal model.Count (require migrated).TargetRows["data"]
    let! _ = Db.restoreAsync disk (space.Path "migrated") (space.Path "restored")
    use! migratedDb = Db.openAsync disk (space.Path "restored")
    for k in keys do equal (model.TryFind k |> Option.map (fun v -> k,v)) (get migratedDb data k)
}

[<Fact>]
let ``cached byte arrays cannot be mutated and oversized rows bypass the cache`` () = task {
    use dir = new TempDb()
    let schema = Schema()
    let rows = schema.DefineSet("bytes",Disk,1,id,Codec.bytes,Codec.bytes)
    let options = { DatabaseOptions.Default with DiskCacheBytes = 256L; CheckpointWalBytes = Some 1L }
    use! db = Db.openAsyncWithOptions options schema dir.Path
    let big = Array.create 4096 10uy
    do! commit db (fun tx -> tx.Put(rows,[||]); tx.Put(rows,[|1uy|]); tx.Put(rows,big))
    do! checkpoint db
    equal (Some [||]) (get db rows [||])
    let copy = get db rows [|1uy|] |> Option.get
    copy[0] <- 2uy
    equal (Some [|1uy|]) (get db rows [|1uy|])
    let before = db.Status.DiskCache.Value
    equal (Some big) (get db rows big)
    equal before.UsedBytes db.Status.DiskCache.Value.UsedBytes
    Assert.True(db.Status.Durability.Value.AutomaticCheckpoints > 0L)
}

let interrupt directory point =
    let schema,data,meta,_ = define Disk
    let observe event = if string event = point then Environment.Exit 42
    let db = (Db.openWith observe 8 schema directory).GetAwaiter().GetResult()
    (commit db (fun tx -> tx.Put(data,("item",7)); tx.Put(meta,42))).GetAwaiter().GetResult()
    (checkpoint db).GetAwaiter().GetResult()
    1

[<Theory>]
[<InlineData("AfterFlush")>]
[<InlineData("BeforeSwitch")>]
[<InlineData("AfterSwitch")>]
let ``abrupt exit around WAL sync and switching snapshots preserves disk and ordinary rows`` (point: string) = task {
    use dir = new TempDb()
    let info = ProcessStartInfo("dotnet", UseShellExecute = false, CreateNoWindow = true)
    for arg in [ Assembly.GetExecutingAssembly().Location; "--interrupt-disk"; dir.Path; point ] do
        info.ArgumentList.Add arg
    use child = Process.Start info
    do! child.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds 30.)
    equal 42 child.ExitCode
    let schema,data,meta,_ = define Disk
    use! db = Db.openAsync schema dir.Path
    equal (Some ("item",7)) (get db data "item")
    equal (Some 42) (get db meta 42)
    equal 1L db.Status.Durability.Value.Sequence
}
