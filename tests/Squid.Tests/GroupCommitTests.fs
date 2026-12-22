module Squid.Tests.GroupCommitTests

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

let private require = function Ok x -> x | Error e -> failwithf "%A" e
let private timeout = TimeSpan.FromSeconds 10.
let private options = { DatabaseOptions.Default with MaxGroupCommitSize = 8 }

// Hold the writer in an empty transaction until every request is queued.
// No scheduling assumptions or artificial batching delay in the database.
let private together (db: IDatabase) enqueue = task {
    use start = new ManualResetEventSlim()
    let barrier = db.Transact(fun _ ->
        if not (start.Wait timeout) then failwith "Queue setup timed out"
        Ok () : Result<unit,unit>)
    let pending = try enqueue () finally start.Set()
    let! ready = barrier.WaitAsync timeout
    require ready
    return pending
}

let private insert (db: IDatabase) table row =
    db.Transact(fun tx ->
        tx.Put(table,row)
        Ok row : Result<_,unit>)

[<Fact>]
let ``one sync hides staged roots and responses then publishes each change in order`` () = task {
    use dir = new TempDb()
    use backup = new TempDb()
    let schema = Schema()
    let counter = schema.DefineSet("counter",Durable,1,(fun _ -> 0),Codec.int32,Codec.int32)
    let index = schema.DefineIndex(counter,"value",id,Codec.int32)
    use paused = new ManualResetEventSlim()
    use resume = new ManualResetEventSlim()
    let mutable syncs = 0
    let observe = function
        | BeforeFlush ->
            syncs <- syncs + 1
            paused.Set()
            if not (resume.Wait timeout) then failwith "Flush timeout"
        | _ -> ()
    use! db = Db.openConfigured observe options schema dir.Path
    use feed = db.Subscribe(counter) |> require
    let next = feed.ReadAsync()
    let before = db.Status.Durability
    let increment () =
        db.Transact(fun tx ->
            let current = defaultArg (tx.TryGet(counter,0)) 0
            if current > 0 then equal [|current|] (tx.Find(index,current))
            tx.Put(counter,current+1)
            Ok (current+1) : Result<int,unit>)
    let! pending = together db (fun () -> Array.init 4 (fun _ -> increment ()))
    try
        Assert.True(paused.Wait timeout)
        for p in pending do Assert.False p.IsCompleted
        Assert.False next.IsCompleted
        equal before db.Status.Durability
        equal (Ok None) (db.Read(fun v -> v.TryGet(counter,0)))
        let! saved = db.BackupAsync(backup.Path)
        equal 0L (require saved).Info.Position
        equal 0 (require saved).Info.TableRows["counter"]
    finally resume.Set()
    let! results = Task.WhenAll(pending).WaitAsync timeout
    equal [|Ok 1; Ok 2; Ok 3; Ok 4|] results
    equal 1 syncs
    equal 4L db.Status.Durability.Value.Sequence
    for n in 1..4 do
        let! result = (if n = 1 then next else feed.ReadAsync()).WaitAsync timeout
        let batch = require result
        equal (int64 n) batch.Sequence
        equal [|RowChange.Upsert(0,n)|] batch.Changes
    equal (Ok [|4|]) (db.Read(fun v -> v.Find(index,4)))
}

[<Fact>]
let ``size and manual checkpoint split groups and close drains the final partial group`` () = task {
    use dir = new TempDb()
    let schema,numbers,_,_ = tables ()
    let events = ResizeArray<StorageEvent>()
    let! db = Db.openConfigured events.Add { options with MaxGroupCommitSize = 3 } schema dir.Path
    let! first,checkpoint,last = together db (fun () ->
        let first = Array.init 5 (insert db numbers)
        let checkpoint = db.CheckpointAsync()
        first,checkpoint,insert db numbers 5)
    do! db.DisposeAsync()
    let! results = Task.WhenAll first
    equal [|0..4|] (Array.map require results)
    let! saved = checkpoint
    equal (Ok ()) saved
    let! final = last
    equal (Ok 5) final
    equal [BeforeFlush;AfterFlush;BeforeFlush;AfterFlush;BeforeSwitch;AfterSwitch;BeforeFlush;AfterFlush] (List.ofSeq events)
    equal 5L db.Status.Durability.Value.CheckpointSequence
    equal 6L db.Status.Durability.Value.Sequence
    use! recovered = Db.openAsync schema dir.Path
    equal (Ok [|0..5|]) (recovered.Read(fun v -> v.Scan numbers |> Array.sort))
    equal 6L recovered.Status.Durability.Value.Sequence
}

[<Fact>]
let ``aborts mixed storage and memory updates cannot leak changes or create WAL gaps`` () = task {
    use dir = new TempDb()
    let schema,numbers,_,cache = tables ()
    let! db = Db.openAsyncWithOptions options schema dir.Path
    let! first,abort,mixed,memory,last = together db (fun () ->
        let first = insert db numbers 1
        let abort = db.Transact(fun tx ->
            tx.Put(numbers,2)
            Error (tx.TryGet(numbers,1)) : Result<unit,_>)
        let mixed = db.Transact(fun tx ->
            tx.Put(numbers,3)
            tx.Put(cache,3)
            Ok () : Result<unit,unit>)
        let memory = insert db cache 4
        let last = db.Transact(fun tx ->
            tx.Put(numbers,5)
            Ok (tx.TryGet(cache,4)) : Result<_,unit>)
        first,abort,mixed,memory,last)
    let! a = first
    let! b = abort
    let! c = mixed
    let! d = memory
    let! e = last
    equal (Ok 1) a
    equal (Error (Aborted (Some 1))) b
    equal (Error (Failed MixedStorage)) c
    equal (Ok 4) d
    equal (Ok (Some 4)) e
    equal 2L db.Status.Durability.Value.Sequence
    do! db.DisposeAsync()
    use! reopened = Db.openAsync schema dir.Path
    equal (Ok ([|1;5|],[||])) (reopened.Read(fun v -> v.Scan numbers |> Array.sort,v.Scan cache))
}

[<Theory>]
[<InlineData(true)>]
[<InlineData(false)>]
let ``failed sync makes all staged writes uncertain and suppresses dependent observations`` beforeSync = task {
    use dir = new TempDb()
    let schema,numbers,_,_ = tables ()
    let failure = if beforeSync then BeforeFlush else AfterFlush
    let observe point = if point = failure then raise (IOException "sync failure")
    let! db = Db.openConfigured observe options schema dir.Path
    use feed = db.Subscribe(numbers) |> require
    let mutable executed = false
    let! writes,read,queued = together db (fun () ->
        let writes = Array.init 3 (insert db numbers)
        let read = db.Transact(fun tx -> Ok (tx.Scan numbers) : Result<_,unit>)
        let queued = db.Transact(fun _ -> executed <- true; Ok () : Result<unit,unit>)
        writes,read,queued)
    let! results = Task.WhenAll(writes).WaitAsync timeout
    equal (Array.create 3 (Error CommitUnknown)) results
    let! dependent = read
    let! rejected = queued
    let reason = StorageError "sync failure"
    equal (Error (Failed reason)) dependent
    equal (Error (Failed reason)) rejected
    Assert.False executed
    do! db.DisposeAsync()
    let! event = feed.ReadAsync().WaitAsync timeout
    equal (Error Closed) event
    equal (DatabaseState.Faulted reason) db.Status.State
    equal 0L db.Status.Durability.Value.Sequence
    equal 0 db.Status.TableRows["numbers"]
    if not beforeSync then
        use! restarted = Db.openAsync schema dir.Path
        equal (Ok [|0;1;2|]) (restarted.Read(fun v -> v.Scan numbers |> Array.sort))
}

[<Fact>]
let ``a WAL threshold cuts a group before checkpoint rotation`` () = task {
    use dir = new TempDb()
    let schema,numbers,_,_ = tables ()
    let tiny = { options with CheckpointWalBytes = Some 1L }
    let! db = Db.openAsyncWithOptions tiny schema dir.Path
    let! writes = together db (fun () -> Array.init 3 (insert db numbers))
    let! results = Task.WhenAll writes
    equal [|Ok 0;Ok 1;Ok 2|] results
    do! db.DisposeAsync()
    equal 3L db.Status.Durability.Value.AutomaticCheckpoints
    equal 3L db.Status.Durability.Value.CheckpointSequence
    use! recovered = Db.openAsync schema dir.Path
    equal (Ok [|0;1;2|]) (recovered.Read(fun v -> v.Scan numbers |> Array.sort))
}

[<Fact>]
let ``a group keeps separate frames so a torn tail replays only the complete prefix`` () = task {
    use dir = new TempDb()
    let schema,numbers,_,_ = tables ()
    let! db = Db.openAsyncWithOptions options schema dir.Path
    let! writes = together db (fun () -> Array.init 4 (insert db numbers))
    let! results = Task.WhenAll writes
    equal [|0..3|] (Array.map require results)
    do! db.DisposeAsync()
    // Synthesize a log interrupted while writing the fourth checksum.
    do
        use log = File.OpenWrite(dir.File "*.wal")
        log.SetLength(log.Length - 1L)
    use! recovered = Db.openAsync schema dir.Path
    equal 3L recovered.Status.Durability.Value.Sequence
    equal (Ok [|0..2|]) (recovered.Read(fun v -> v.Scan numbers |> Array.sort))
    do! commit recovered (fun tx -> tx.Put(numbers,4))
    equal 4L recovered.Status.Durability.Value.Sequence
}

[<Fact>]
let ``a large frame ends the group even below the count limit`` () = task {
    use dir = new TempDb()
    let schema,numbers,labels,_ = tables ()
    let mutable syncs = 0
    let observe event = if event = AfterFlush then syncs <- syncs + 1
    use! db = Db.openConfigured observe options schema dir.Path
    let large = String('x', 600000)
    let! first,second,last = together db (fun () ->
        let first = insert db numbers 10
        let second = insert db labels large
        first,second,insert db numbers 11)
    let! a = first
    let! b = second
    let! c = last
    equal (Ok 10) a
    equal (Ok large) b
    equal (Ok 11) c
    equal 2 syncs
}

// Called by the child process. Exit without closing the log, either after
// synchronization but before publication, or after every reply was received.
let interrupt directory point =
    let schema,numbers,_,_ = tables ()
    let mutable flushes = 0
    let observe event =
        if event = AfterFlush then
            flushes <- flushes + 1
            if point = "synced" then Environment.Exit 42
    let db = (Db.openConfigured observe options schema directory).GetAwaiter().GetResult()
    let writes = together db (fun () -> Array.init 8 (insert db numbers))
    let results = Task.WhenAll(writes.GetAwaiter().GetResult()).GetAwaiter().GetResult()
    equal [|0..7|] (Array.map require results)
    equal 1 flushes
    if point = "acknowledged" then Environment.Exit 42
    1

[<Theory>]
[<InlineData("synced")>]
[<InlineData("acknowledged")>]
let ``abrupt process exit retains all synchronized frames with default recovery`` (point: string) = task {
    use dir = new TempDb()
    let info = ProcessStartInfo("dotnet", UseShellExecute = false, CreateNoWindow = true)
    for arg in [Assembly.GetExecutingAssembly().Location; "--interrupt-group"; dir.Path; point] do
        info.ArgumentList.Add arg
    use child = Process.Start info
    do! child.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds 30.)
    equal 42 child.ExitCode
    let schema,numbers,_,_ = tables ()
    use! db = Db.openAsync schema dir.Path
    equal 8L db.Status.Durability.Value.Sequence
    equal (Ok [|0..7|]) (db.Read(fun v -> v.Scan numbers |> Array.sort))
}
