module Squid.Tests.OnlineIndexTests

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
    if expected <> actual then failwithf "Expected %A, got %A" expected actual

let private require = function Ok x -> x | Error error -> failwithf "%A" error
let private timeout = TimeSpan.FromSeconds 15.
let private missing = IndexNotReady("items","bucket")

let private define storage =
    let schema = Schema()
    let table = schema.DefineSet("items", storage, 1, fst, Codec.orderedInt32, Codec.pair Codec.int32 Codec.int32)
    schema, table

let private verify (db: IDatabase) table index =
    let read (v: IReadView) =
        let rows = v.Scan table
        for n in 0..7 do
            equal (rows |> Array.filter (fun (_,value) -> value % 8 = n)) (v.Find(index,n))
        equal (rows |> Array.sortBy (fun (k,v) -> v % 8, k)) (v.FindRange(index,KeyRange.all,1000))
        rows
    let rows = db.Read read |> require
    use cursor = db.OpenIndexCursor(index,KeyRange.halfOpen 2 5) |> require
    let expected =
        rows |> Array.filter (fun (_,v) -> v % 8 >= 2 && v % 8 < 5)
        |> Array.sortBy (fun (k,v) -> v % 8, k)
    equal expected (cursor.ReadPage(1000) |> require).Items

[<Fact>]
let ``snapshot scan and catch up admit commits without exposing incomplete buckets`` () = task {
    use dir = new TempDb()
    let schema, table = define Durable
    let options = { DatabaseOptions.Default with MaxGroupCommitSize = 8 }
    use! db = Db.openAsyncWithOptions options schema dir.Path
    do! commit db (fun tx -> for k in 0..199 do tx.Put(table,(k,k)))
    use scanning = new ManualResetEventSlim()
    use resume = new ManualResetEventSlim()
    use replaying = new ManualResetEventSlim()
    use finish = new ManualResetEventSlim()
    let select (key,value) =
        if key = 0 && value = 0 then
            scanning.Set()
            if not (resume.Wait timeout) then failwith "Scan blocked"
        if key = 200 && value = 999 then
            replaying.Set()
            if not (finish.Wait timeout) then failwith "Replay blocked"
        value % 8
    let index = schema.DefineOnlineIndex(table,"bucket",select,Codec.orderedInt32,2)
    equal 2 index.Version
    let building = db.BuildIndexAsync index
    try
        Assert.True(scanning.Wait timeout)
        equal (Error missing) (db.Read(fun v -> v.Find(index,3)))
        equal (Error missing) (db.Read(fun v -> v.FindRange(index,KeyRange.all,5)))
        equal (Error missing) (db.OpenIndexCursor(index,KeyRange.all) |> Result.map ignore)
        let! duplicate = db.BuildIndexAsync index
        equal (Error Busy) duplicate
        let! aborted = db.Transact(fun tx ->
            tx.Put(table,(800,1))
            Error "abort" : Result<unit,string>)
        equal (Error (Aborted "abort")) aborted
        let! failed = db.Transact(fun tx ->
            tx.Put(table,(801,1))
            try tx.Find(index,1) |> ignore with _ -> ()
            Ok () : Result<unit,unit>)
        equal (Error (Failed missing)) failed
        let! _ = Array.init 8 (fun w -> commit db (fun tx ->
            for k in w..8..199 do
                if k % 3 = 0 then tx.Delete(table,k)
                else
                    tx.Put(table,(k,7))
                    tx.Put(table,(k,k+1)))) |> Task.WhenAll
        do! commit db (fun tx -> tx.Put(table,(200,999)))
        let! saved = db.CheckpointAsync()
        require saved
        resume.Set()
        Assert.True(replaying.Wait timeout)
        // A second generation of changes, including delete/reinsert of a changed key.
        do! commit db (fun tx ->
            tx.Delete(table,200)
            tx.Put(table,(0,27))
            tx.Put(table,(202,15))
            tx.Delete(table,1))
        equal (Error missing) (db.Read(fun v -> v.Find(index,3)))
    finally
        resume.Set()
        finish.Set()
    let! built = building.WaitAsync timeout
    require built
    verify db table index
    equal (Ok None) (db.Read(fun v -> v.TryGet(table,800)))
    equal (Ok None) (db.Read(fun v -> v.TryGet(table,801)))
    do! commit db (fun tx ->
        tx.Put(table,(0,16))
        Assert.Contains((0,16), tx.Find(index,0))
        tx.Delete(table,202))
    verify db table index
}

[<Fact>]
let ``old snapshots and other instances never gain access by name`` () = task {
    let schema, table = define Memory
    let index = schema.DefineOnlineIndex(table,"bucket",snd,Codec.int32,1)
    use db = Db.openMemory schema
    use other = Db.openMemory schema
    use entered = new ManualResetEventSlim()
    use doneBuilding = new ManualResetEventSlim()
    let old = Task.Run(fun () -> db.Read(fun v ->
        entered.Set()
        Assert.True(doneBuilding.Wait timeout)
        v.Find(index,3)))
    Assert.True(entered.Wait timeout)
    let! built = db.BuildIndexAsync index
    doneBuilding.Set()
    require built
    let! prior = old
    equal (Error missing) prior
    equal (Ok [||]) (db.Read(fun v -> v.Find(index,3)))
    equal (Error missing) (other.Read(fun v -> v.Find(index,3)))
    let! again = db.BuildIndexAsync index
    require again
    do! commit db (fun tx -> tx.Put(table,(1,3)))
    equal (Ok [|1,3|]) (db.Read(fun v -> v.Find(index,3)))
}

[<Fact>]
let ``cancellation and projection failure discard all private state and allow retry`` () = task {
    let schema, table = define Memory
    use db = Db.openMemory schema
    do! commit db (fun tx -> for k in 1..10 do tx.Put(table,(k,k)))
    use cancel = new CancellationTokenSource()
    let mutable attempt = 1
    let select (_,v) =
        if v = 5 then
            if attempt = 1 then cancel.Cancel()
            if attempt = 2 then invalidOp "invalid value"
        v % 8
    let index = schema.DefineOnlineIndex(table,"bucket",select,Codec.orderedInt32,1)
    let! _ = Assert.ThrowsAnyAsync<OperationCanceledException>(Func<Task>(fun () ->
        db.BuildIndexAsync(index, cancel.Token)))
    equal (Error missing) (db.Read(fun v -> v.Find(index,1)))
    attempt <- 2
    let! failed = db.BuildIndexAsync index
    match failed with
    | Error (CodecError message) -> Assert.Contains("items.bucket", message)
    | result -> failwithf "%A" result
    equal (Error missing) (db.Read(fun v -> v.Find(index,1)))
    do! commit db (fun tx -> tx.Put(table,(11,5)))
    attempt <- 3
    let! retried = db.BuildIndexAsync index
    require retried
    verify db table index
}

[<Fact>]
let ``backup and restart retain only published versioned contracts with the same WAL`` () = task {
    use dir = new TempDb()
    use before = new TempDb()
    use after = new TempDb()
    use restored = new TempDb()
    let schema, table = define Durable
    let _ = schema.DefineUniqueIndex(table,"id",fst,Codec.int32,1)
    let! db = Db.openAsync schema dir.Path
    do! commit db (fun tx -> tx.Put(table,(1,2)))
    let index = schema.DefineOnlineIndex(table,"bucket",snd,Codec.orderedInt32,2)
    let unused = schema.DefineOnlineIndex(table,"unused",fst,Codec.int32,1)
    let! old = db.BackupAsync before.Path
    require old |> ignore
    let status, wal = db.Status.Durability, dir.File "*.wal"
    let! built = db.BuildIndexAsync index
    require built
    equal wal (dir.File "*.wal")
    equal status db.Status.Durability
    do! commit db (fun tx -> tx.Put(table,(2,2)))
    let! snapshot = db.BackupAsync after.Path
    require snapshot |> ignore
    do! db.DisposeAsync()
    let check (database: IDatabase) =
        equal (Ok [|1,2; 2,2|]) (database.Read(fun v -> v.Find(index,2)))
        equal (Error (IndexNotReady("items","unused"))) (database.Read(fun v -> v.Find(unused,1)))
    let! loaded = Db.openAsync schema dir.Path
    check loaded
    let! saved = loaded.CheckpointAsync()
    require saved
    do! loaded.DisposeAsync()
    let! _ = Db.restoreAsync schema after.Path restored.Path
    use! copy = Db.openAsync schema restored.Path
    check copy
    let! _ = Backup.verifyAsync schema before.Path
    let fixedSchema revision codec =
        let fixedSchema, rows = define Durable
        fixedSchema.DefineUniqueIndex(rows,"id",fst,Codec.int32,1) |> ignore
        let handle = fixedSchema.DefineIndex(rows,"bucket",snd,codec,revision)
        fixedSchema, handle
    for version, codec in [1,Codec.orderedInt32; 2,Codec.int32] do
        let wrong, _ = fixedSchema version codec
        let! _ = Assert.ThrowsAsync<InvalidDataException>(Func<Task>(fun () -> Db.openAsync wrong dir.Path))
        let! _ = Assert.ThrowsAsync<InvalidDataException>(Func<Task>(fun () -> Backup.verifyAsync wrong after.Path))
        ()
    let normal, handle = fixedSchema 2 Codec.orderedInt32
    use! compatible = Db.openAsync normal dir.Path
    equal (Ok [|1,2; 2,2|]) (compatible.Read(fun v -> v.Find(handle,2)))
}

[<Fact>]
let ``shutdown interrupts private scan and releases the directory before rebuilding`` () = task {
    use dir = new TempDb()
    let schema, table = define Durable
    let! db = Db.openAsync schema dir.Path
    do! commit db (fun tx -> tx.Put(table,(1,3)))
    use entered = new ManualResetEventSlim()
    use resume = new ManualResetEventSlim()
    let index = schema.DefineOnlineIndex(table,"bucket",(fun (_,v) ->
        entered.Set()
        Assert.True(resume.Wait timeout)
        v),Codec.int32,1)
    let build = db.BuildIndexAsync index
    Assert.True(entered.Wait timeout)
    let closing = db.DisposeAsync().AsTask()
    resume.Set()
    let! result = build.WaitAsync timeout
    equal (Error Closed) result
    do! closing.WaitAsync timeout
    do! db.DisposeAsync()
    let! closed = db.BuildIndexAsync index
    equal (Error Closed) closed
    use! db = Db.openAsync schema dir.Path
    equal (Error missing) (db.Read(fun v -> v.Find(index,3)))
    let! rebuilt = db.BuildIndexAsync index
    require rebuilt
    equal (Ok [|1,3|]) (db.Read(fun v -> v.Find(index,3)))
}

let private persistent () =
    let schema, table = define Durable
    let index = schema.DefineOnlineIndex(table,"bucket",snd,Codec.int32,1)
    schema, table, index

[<Fact>]
let ``online indexes reject unsafe definitions and incompatible revisions`` () = task {
    use dir = new TempDb()
    let schema, table, index = persistent ()
    let unique = schema.DefineUniqueIndex(table,"id",fst,Codec.int32,1)
    let commands : Squid.Cluster.Commands<int,int> =
        { Command = Codec.int32; Reply = Codec.int32; Handle = fun _ n -> Ok n }
    Assert.Throws<ArgumentException>(fun () -> Squid.Cluster.Cluster.contract schema commands |> ignore) |> ignore
    let! db = Db.openAsync schema dir.Path
    for name, revision in ["bucket",2; "id",1; "other",0] do
        Assert.Throws<ArgumentException>(fun () ->
            schema.DefineOnlineIndex(table,name,snd,Codec.int32,revision) |> ignore) |> ignore
    let! invalid = db.BuildIndexAsync unique
    match invalid with
    | Error (InvalidUsage _) -> ()
    | other -> failwithf "%A" other
    let other, rows = define Durable
    other.DefineUniqueIndex(rows,"id",fst,Codec.int32,1) |> ignore
    let wrong = other.DefineOnlineIndex(rows,"bucket",snd,Codec.int32,2)
    let! foreign = db.BuildIndexAsync wrong
    equal (Error InvalidTable) foreign
    let! built = db.BuildIndexAsync index
    require built
    do! db.DisposeAsync()
    let! _ = Assert.ThrowsAsync<InvalidDataException>(Func<Task>(fun () -> Db.openAsync other dir.Path))
    use! reopened = Db.openAsync schema dir.Path
    equal (Ok [||]) (reopened.Read(fun v -> v.Find(index,1)))
}

[<Fact>]
let ``a failed catch up leaves the original writes committed and no active projection`` () = task {
    let schema, table = define Memory
    use db = Db.openMemory schema
    do! commit db (fun tx -> tx.Put(table,(1,1)))
    use entered = new ManualResetEventSlim()
    use resume = new ManualResetEventSlim()
    let project (_,value) =
        entered.Set()
        Assert.True(resume.Wait timeout)
        if value = -1 then failwith "not indexable"
        value
    let index = schema.DefineOnlineIndex(table,"bucket",project,Codec.int32,1)
    let build = db.BuildIndexAsync index
    Assert.True(entered.Wait timeout)
    try do! commit db (fun tx -> tx.Put(table,(1,-1)))
    finally resume.Set()
    let! result = build
    match result with
    | Error (CodecError _) -> ()
    | other -> failwithf "%A" other
    equal (Ok (Some (1,-1))) (db.Read(fun v -> v.TryGet(table,1)))
    equal (Error missing) (db.Read(fun v -> v.Find(index,1)))
    do! commit db (fun tx -> tx.Put(table,(1,2)))
    let! rebuilt = db.BuildIndexAsync index
    require rebuilt
    equal (Ok [|1,2|]) (db.Read(fun v -> v.Find(index,2)))
}

[<Fact>]
let ``multiple publications and savepoint rollback preserve bag memberships`` () = task {
    use dir = new TempDb()
    let schema = Schema()
    let bag = schema.DefineBag("bag",Durable,1,fst,Codec.int32,Codec.pair Codec.int32 Codec.int32)
    let! db = Db.openAsync schema dir.Path
    do! commit db (fun tx ->
        tx.Add(bag,(1,7)) |> ignore
        tx.Add(bag,(2,7)) |> ignore)
    let byValue = schema.DefineOnlineIndex(bag.Rows,"value",snd,Codec.int32,1)
    let! first = db.BuildIndexAsync byValue
    require first
    let byKey = schema.DefineOnlineIndex(bag.Rows,"key",fst,Codec.int32,2)
    let! second = db.BuildIndexAsync byKey
    require second
    do! commit db (fun tx ->
        let aborted = tx.Savepoint(fun child ->
            child.DeleteAll(bag,1) |> ignore
            Error () : Result<unit,unit>)
        equal (Error ()) aborted
        tx.DeleteObject(bag,(2,7)) |> ignore
        tx.Add(bag,(1,8)) |> ignore)
    do! db.DisposeAsync()
    use! copy = Db.openAsync schema dir.Path
    equal (Ok [|1,7|]) (copy.Read(fun v -> v.Find(byValue,7)))
    equal (Ok [|1,7;1,8|]) (copy.Read(fun v -> v.Find(byKey,1)))
}

let interrupt directory point =
    let schema, table, index = persistent ()
    let observe event = if string event = point then Environment.Exit 42
    let db = (Db.openWith observe 4 schema directory).GetAwaiter().GetResult()
    (commit db (fun tx -> tx.Put(table,(1,3)))).GetAwaiter().GetResult()
    (db.BuildIndexAsync index).GetAwaiter().GetResult() |> ignore
    1

[<Theory>]
[<InlineData("BeforeSwitch")>]
[<InlineData("AfterSwitch")>]
let ``process termination on either side of publication preserves committed rows`` (point: string) = task {
    use dir = new TempDb()
    let info = ProcessStartInfo("dotnet", UseShellExecute = false, CreateNoWindow = true)
    for arg in [ Assembly.GetExecutingAssembly().Location; "--interrupt-index"; dir.Path; point ] do
        info.ArgumentList.Add arg
    use child = Process.Start info
    do! child.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds 30.)
    equal 42 child.ExitCode
    let schema, table, index = persistent ()
    use! db = Db.openAsync schema dir.Path
    equal (Ok [|1,3|]) (db.Read(fun v -> v.Scan table))
    let found = Ok [|1,3|]
    equal (if point = "BeforeSwitch" then Error missing else found) (db.Read(fun v -> v.Find(index,3)))
    let! result = db.BuildIndexAsync index
    require result
    equal found (db.Read(fun v -> v.Find(index,3)))
}
