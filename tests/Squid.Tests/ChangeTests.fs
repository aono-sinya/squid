module Squid.Tests.ChangeTests

open System
open System.Collections.Generic
open System.IO
open System.Threading
open System.Threading.Tasks
open Squid
open Squid.Cluster
open Squid.Tests.PersistenceTests
open Xunit

let private equal expected actual =
    if expected <> actual then failwithf "Expected %A, got %A" expected actual

let private require = function
    | Ok x -> x
    | Error e -> failwithf "Unexpected error %A" e

let private read (subscription: IChangeSubscription<'K,'R>) = task {
    let! result = subscription.ReadAsync().WaitAsync(TimeSpan.FromSeconds 5.)
    return require result
}

[<Fact>]
let ``only committed final changes to a subscribed table are emitted`` () = task {
    let schema = Schema()
    let rows = schema.DefineSet("rows", Memory, 1, (fun n -> n / 10), Codec.int32, Codec.int32)
    schema.DefineUniqueIndex(rows, "units", (fun n -> n % 10), Codec.int32, 1) |> ignore
    let other = schema.DefineSet("other", Memory, 1, id, Codec.int32, Codec.int32)
    use db = Db.openMemory schema
    do! commit db (fun tx -> tx.Put(rows, 11))
    use sub = db.Subscribe rows |> require
    let! aborted = db.Transact(fun tx ->
        tx.Put(rows,12)
        Error "no" : Result<unit,_>)
    equal (Error (Aborted "no")) aborted
    let! failed = db.Transact(fun tx -> tx.Put(rows,21); Ok () : Result<unit,unit>)
    equal (Error (Failed (UniqueViolation("rows","units")))) failed
    do! commit db (fun tx ->
        tx.Put(rows,12)
        tx.Put(rows,11)
        tx.Put(rows,31)
        tx.Delete(rows,3)
        tx.Put(other,42))
    let waiting = read sub
    do! commit db (fun tx ->
        Assert.False waiting.IsCompleted
        tx.Put(rows,23)
        tx.Put(rows,25)
        tx.Delete(rows,1))
    let! batch = waiting
    equal 1L batch.Sequence
    equal 0L batch.Missed
    Assert.False batch.ResyncRequired
    equal [|RowChange.Delete 1; RowChange.Upsert(2,25)|] batch.Changes
    equal (Ok [|25|]) (db.Read(fun v -> v.Scan rows))
}

[<Fact>]
let ``a stalled consumer neither blocks the writer nor hides gaps from a new reader`` () = task {
    let schema = Schema()
    let rows = schema.DefineSet("rows", Memory, 1, id, Codec.int32, Codec.int32)
    use db = Db.openMemory schema
    use slow = db.Subscribe(rows, capacity = 2) |> require
    use fast = db.Subscribe(rows, capacity = 1) |> require
    for n in 1..50 do
        do! (commit db (fun tx -> tx.Put(rows,n))).WaitAsync(TimeSpan.FromSeconds 3.)
        let! observed = read fast
        equal (int64 n) observed.Sequence
        equal 0L observed.Missed
    let! gap = read slow
    equal 48L gap.Missed
    Assert.True gap.ResyncRequired
    equal [|RowChange.Upsert(49,49)|] gap.Changes
    let! next = read slow
    equal 50L next.Sequence
    equal 0L next.Missed
    Assert.False next.ResyncRequired
    let pending = slow.ReadAsync()
    let! overlap = slow.ReadAsync()
    equal (Error Busy) overlap
    slow.Dispose()
    let! closed = pending.WaitAsync(TimeSpan.FromSeconds 3.)
    equal (Error Closed) closed
    let waiting = fast.ReadAsync()
    do! db.DisposeAsync()
    let! stopped = waiting.WaitAsync(TimeSpan.FromSeconds 3.)
    equal (Error Closed) stopped
    match db.Subscribe rows with
    | Error Closed -> ()
    | r -> failwithf "%A" r
}

[<Fact>]
let ``subscriber decoding is isolated from writer and mutable storage and reports skipped batches`` () = task {
    let schema = Schema()
    let mutable broken = true
    let codec = { Codec.bytes with Decode = fun b -> if broken then Error "bad" else Ok b }
    let rows = schema.DefineSet("rows", Memory, 1, id, Codec.bytes, codec)
    let other = Schema().DefineSet("rows", Memory, 1, id, Codec.bytes, codec)
    use db = Db.openMemory schema
    match db.Subscribe other, db.Subscribe(rows,0) with
    | Error InvalidTable, Error (InvalidUsage _) -> ()
    | r -> failwithf "%A" r
    use a = db.Subscribe rows |> require
    use b = db.Subscribe rows |> require
    use cts = new CancellationTokenSource()
    let pending = a.ReadAsync(cts.Token)
    cts.Cancel()
    let! _ = Assert.ThrowsAnyAsync<OperationCanceledException>(Func<Task>(fun () -> pending))
    do! commit db (fun tx -> tx.Put(rows,[|1uy|]))
    let! error = a.ReadAsync()
    equal (Error (CodecError "bad")) error
    broken <- false
    do! commit db (fun tx -> tx.Put(rows,[|2uy|]))
    let! gap = read a
    equal 1L gap.Missed
    Assert.True gap.ResyncRequired
    match gap.Changes with
    | [| RowChange.Upsert(k,r) |] -> k[0] <- 7uy; r[0] <- 8uy
    | _ -> failwith "Expected an insert"
    let! _ = read b
    let! copy = read b
    equal [|RowChange.Upsert([|2uy|],[|2uy|])|] copy.Changes
    equal (Ok (Some [|2uy|])) (db.Read(fun v -> v.TryGet(rows,[|2uy|])))
}

[<Fact>]
let ``snapshot installation tells live readers to refresh even without a delta`` () = task {
    let schema = Schema()
    let rows = schema.DefineSet("rows", Durable, 1, id, Codec.int32, Codec.int32)
    let owner,_ = schema.Freeze false
    let hub = ChangeHub()
    use sub = hub.Subscribe(owner, rows, Some 1) |> require
    hub.Replace(ignore)
    let! reset = read sub
    Assert.True reset.ResyncRequired
    equal [||] reset.Changes
    hub.Close()
}

[<Fact>]
let ``outbox and business write share the same commit on abort failure and restart`` () = task {
    use dir = new TempDb()
    let schema, rows, _, cache = tables ()
    let events = schema.DefineOutbox("events", 1, Codec.string)
    let! db = Db.openAsync schema dir.Path
    use sub = db.Subscribe rows |> require
    let! aborted = db.Transact(fun tx ->
        tx.Put(rows,1)
        events.Enqueue(tx,"cancelled") |> ignore
        Error "cancel" : Result<unit,_>)
    equal (Error (Aborted "cancel")) aborted
    let! failed = db.Transact(fun tx ->
        tx.Put(rows,2)
        tx.Put(cache,2)
        Ok (events.Enqueue(tx,"mixed")) : Result<Guid,unit>)
    equal (Error (Failed MixedStorage)) failed
    equal (Ok [||]) (db.Read(fun v -> events.Pending(v,10)))
    let! accepted = db.Transact(fun tx ->
        tx.Put(rows,3)
        Ok (events.Enqueue(tx,"created")) : Result<Guid,unit>)
    let! visible = read sub
    equal 1L visible.Sequence
    equal [|RowChange.Upsert(3,3)|] visible.Changes
    equal 1L db.Status.Durability.Value.Sequence
    do! db.DisposeAsync()
    use! recovered = Db.openAsync schema dir.Path
    let expected = { Position = 1L; EventId = require accepted; Payload = "created" }
    equal (Ok ([|3|],[|expected|])) (recovered.Read(fun v -> v.Scan rows, events.Pending(v,10)))
    do! commit recovered (fun tx ->
        Assert.False(events.Acknowledge(tx,1L,Guid.NewGuid()))
        Assert.False(events.Acknowledge(tx,0L,expected.EventId)))
    equal (Ok [|expected|]) (recovered.Read(fun v -> events.Pending(v,10)))
}

[<Fact>]
let ``delivery survives lost acknowledgement with stable IDs and a deduplicating receiver`` () = task {
    use dir = new TempDb()
    let schema = Schema()
    let events = schema.DefineOutbox("events", 1, Codec.int32)
    let! db = Db.openAsync schema dir.Path
    do! commit db (fun tx -> for i in 1..3 do events.Enqueue(tx,i) |> ignore)
    let before = db.Read(fun v -> events.Pending(v,10)) |> require
    let seen = HashSet<Guid>()
    let delivered = ResizeArray<int>()
    let attempts = ResizeArray<Guid>()
    let send (message: OutboxMessage<int>) _ = task {
        attempts.Add message.EventId
        if seen.Add message.EventId then delivered.Add message.Payload
        if attempts.Count = 2 then raise (IOException "response lost")
    }
    let! _ = Assert.ThrowsAsync<IOException>(Func<Task>(fun () -> events.DispatchAsync(db, 3, send)))
    equal (Ok before[1..]) (db.Read(fun v -> events.Pending(v,3)))
    let! saved = db.CheckpointAsync()
    require saved
    do! db.DisposeAsync()
    let! second = Db.openAsync schema dir.Path
    let! one = events.DispatchAsync(second, 1, send)
    equal (Ok 1) one
    let! rest = events.DispatchAsync(second, 10, send)
    equal (Ok 1) rest
    equal [|1;2;3|] (delivered.ToArray())
    equal [|before[0].EventId; before[1].EventId; before[1].EventId; before[2].EventId|] (attempts.ToArray())
    do! second.DisposeAsync()
    use! last = Db.openAsync schema dir.Path
    let! empty = events.DispatchAsync(last, 10, send)
    equal (Ok 0) empty
    do! commit last (fun tx -> events.Enqueue(tx,4) |> ignore)
    equal 4L (last.Read(fun v -> events.Pending(v,1)) |> require |> Array.exactlyOne).Position
}

[<Fact>]
let ``sender runs outside the writer and cancellation leaves the current message pending`` () = task {
    use dir = new TempDb()
    let schema, rows, _, _ = tables ()
    let events = schema.DefineOutbox("events", 1, Codec.int32)
    use! db = Db.openAsync schema dir.Path
    do! commit db (fun tx -> events.Enqueue(tx,1) |> ignore)
    use cts = new CancellationTokenSource()
    let send _ _ = task {
        do! (commit db (fun tx -> tx.Put(rows,42))).WaitAsync(TimeSpan.FromSeconds 3.)
        cts.Cancel()
    }
    let! _ = Assert.ThrowsAnyAsync<OperationCanceledException>(Func<Task>(fun () ->
        events.DispatchAsync(db, 1, send, cts.Token)))
    equal (Ok ([|42|],1)) (db.Read(fun v -> v.Scan rows, (events.Pending(v,3)).Length))
}

[<Fact>]
let ``uncertain flush never emits a speculative batch and recovery retains the outbox`` () = task {
    use dir = new TempDb()
    let schema, rows, _, _ = tables ()
    let events = schema.DefineOutbox("events", 1, Codec.int32)
    let interrupt point = if point = AfterFlush then raise (IOException "lost acknowledgement")
    let! db = Db.openWith interrupt 16 schema dir.Path
    use sub = db.Subscribe rows |> require
    let waiting = sub.ReadAsync()
    let! result = db.Transact(fun tx ->
        tx.Put(rows,123)
        Ok (events.Enqueue(tx,123)) : Result<Guid,unit>)
    equal (Error CommitUnknown) result
    do! db.DisposeAsync()
    let! closed = waiting.WaitAsync(TimeSpan.FromSeconds 3.)
    equal (Error Closed) closed
    use! recovered = Db.openAsync schema dir.Path
    equal (Ok ([|123|],[|123|])) (recovered.Read(fun v -> v.Scan rows, events.Pending(v,3) |> Array.map _.Payload))
}

type private Workspace() =
    let root = Directory.CreateTempSubdirectory("squid-changes-")
    member _.Path name = Path.Combine(root.FullName, name)
    interface IDisposable with
        member _.Dispose() =
            if root.Parent.FullName = DirectoryInfo(Path.GetTempPath()).FullName.TrimEnd(Path.DirectorySeparatorChar)
               && root.Name.StartsWith("squid-changes-") then root.Delete(true)

[<Fact>]
let ``backup and event format migration preserve IDs positions and the next allocation`` () = task {
    use dir = new Workspace()
    let source = Schema()
    let old = source.DefineOutbox("events", 1, Codec.int32)
    use! db = Db.openAsync source (dir.Path "db")
    do! commit db (fun tx -> old.Enqueue(tx,1) |> ignore; old.Enqueue(tx,2) |> ignore)
    let pending = db.Read(fun v -> old.Pending(v,5)) |> require
    do! commit db (fun tx -> Assert.True(old.Acknowledge(tx,1L,pending[0].EventId)))
    let! saved = db.BackupAsync(dir.Path "saved")
    require saved |> ignore
    let target = Schema()
    let updated = target.DefineOutbox("events", 2, Codec.string)
    let plan = MigrationPlan(source, target, "events-v2")
    plan.TransformOutbox(old, updated, string)
    let! converted = plan.MigrateAsync(dir.Path "saved", dir.Path "work", dir.Path "converted")
    require converted |> ignore
    let! _ = Db.restoreAsync target (dir.Path "converted") (dir.Path "copy")
    use! copy = Db.openAsync target (dir.Path "copy")
    let expected = { Position = 2L; EventId = pending[1].EventId; Payload = "2" }
    equal (Ok [|expected|]) (copy.Read(fun v -> updated.Pending(v,5)))
    do! commit copy (fun tx -> updated.Enqueue(tx,"3") |> ignore)
    equal (Ok [|2L;3L|]) (copy.Read(fun v -> updated.Pending(v,5) |> Array.map _.Position))
}

type Action = { Value: int; Ack: Guid; Number: int64 }

[<Fact>]
let ``replicas publish only applied updates and redeliver stable events after restart`` () = task {
    use dir = new Workspace()
    let schema = Schema()
    let rows = schema.DefineSet("items", Durable, 1, id, Codec.int32, Codec.int32)
    let events = schema.DefineOutbox("events", 1, Codec.int32)
    let commands =
        { Command = Codec.json<Action>; Reply = Codec.int32
          Handle = fun tx cmd ->
            if cmd.Ack <> Guid.Empty then
                if events.Acknowledge(tx,cmd.Number,cmd.Ack) then Ok 0 else Error "unknown event"
            else
                tx.Put(rows,cmd.Value)
                events.Enqueue(tx,cmd.Value) |> ignore
                if cmd.Value < 0 then Error "rejected" else Ok cmd.Value }
    let id = Guid.NewGuid()
    let members = ClusterTests.endpoints () |> List.ofArray
    let start i =
        let options = Cluster.options id (dir.Path (string i)) members[i] members
        ClusterTests.startReplica options schema commands
    let run action = ClusterTests.withReplicas start action
    let put n = { Value = n; Ack = Guid.Empty; Number = 0L }
    let ack number eventId = { Value = 0; Ack = eventId; Number = number }
    let sent = ResizeArray<Guid>()
    let! original = run (fun node follower -> task {
        use sub = node.Subscribe rows |> require
        use peer = follower.Subscribe rows |> require
        let! rejected = node.ExecuteAsync(Guid.NewGuid(), put -1)
        equal (Error (Rejected "rejected")) rejected
        let request = Guid.NewGuid()
        let! ok = node.ExecuteAsync(request, put 7)
        equal (Ok 7) ok
        let! replay = node.ExecuteAsync(request, put 7)
        equal ok replay
        let session = { SessionId = Guid.NewGuid(); Sequence = 1L }
        let! opened = node.OpenSessionAsync session.SessionId
        require opened
        let! next = node.ExecuteSessionAsync(session, put 8)
        equal (Ok 8) next
        for feed in [sub;peer] do
            for n in [7;8] do
                let! batch = read feed
                equal [|RowChange.Upsert(n,n)|] batch.Changes
                Assert.False batch.ResyncRequired
        let! captured = node.ReadAsync(fun v -> events.Pending(v,10))
        let current = require captured
        equal [|7;8|] (current |> Array.map _.Payload)
        let fail (message: OutboxMessage<int>) _ = task {
            sent.Add message.EventId
            raise (IOException "disconnected")
        }
        let! _ = Assert.ThrowsAsync<IOException>(Func<Task>(fun () -> node.DispatchOutboxAsync(events,10,fail,ack)))
        return current
    })
    do! run (fun node follower -> task {
        let send (msg: OutboxMessage<int>) _ = task {
            let! result = node.ReadAsync(fun view -> view.TryGet(rows,msg.Payload))
            equal (Ok (Some msg.Payload)) result
            sent.Add msg.EventId
        }
        let! refused = follower.DispatchOutboxAsync(events,10,send,ack)
        match refused with
        | Error (NotLeader _) -> ()
        | r -> failwithf "%A" r
        let! delivered = node.DispatchOutboxAsync(events,10,send,ack)
        equal (Ok 2) delivered
        equal [|original[0].EventId;original[0].EventId;original[1].EventId|] (sent.ToArray())
        let! remaining = node.ReadAsync(fun v -> events.Pending(v,10))
        equal (Ok [||]) remaining
    })
}
