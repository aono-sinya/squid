module Squid.Tests.DiagnosticsTests

open System
open System.Collections.Concurrent
open System.Diagnostics.Metrics
open System.IO
open System.Threading
open System.Threading.Tasks
open Squid
open Squid.Cluster
open Squid.Tests.PersistenceTests
open Xunit

let private equal expected actual =
    if expected <> actual then failwithf "Expected %A, got %A" expected actual

let private require = function Ok x -> x | Error e -> failwithf "%A" e
let private timeout = TimeSpan.FromSeconds 10.

[<Fact>]
let ``system subscriptions cancel and dispose independently and drain on close`` () = task {
    let schema = Schema()
    let db = Db.openMemory schema
    match db.SubscribeSystem(0) with
    | Error (InvalidUsage _) -> ()
    | _ -> failwith "Invalid capacity accepted"
    use first = db.SubscribeSystem() |> require
    use second = db.SubscribeSystem() |> require
    equal (Ok None) (first.TryRead())
    use cancelled = new CancellationTokenSource()
    let waiting = first.ReadAsync cancelled.Token
    equal (Error Busy) (first.TryRead())
    cancelled.Cancel()
    let! _ = Assert.ThrowsAnyAsync<OperationCanceledException>(Func<Task>(fun () -> waiting :> Task))
    let other = second.ReadAsync()
    second.Dispose()
    let! ended = other.WaitAsync timeout
    equal (Error Closed) ended
    do! db.DisposeAsync()
    let! final = first.ReadAsync()
    equal (DatabaseEvent.Stopped None) (require final).Event
    equal (Error Closed) (first.TryRead())
    match db.SubscribeSystem() with Error Closed -> () | _ -> failwith "Subscribed to closed DB"
}

[<Theory>]
[<InlineData(true)>]
[<InlineData(false)>]
let ``checkpoint failure is ordered before fault shutdown and slow subscribers detect gaps`` automatic = task {
    use dir = new TempDb()
    let schema,rows,_,_ = tables ()
    let fail event = if event = BeforeSwitch then raise (IOException "disk full")
    let options = { DatabaseOptions.Default with CheckpointWalBytes = if automatic then Some 1L else None }
    let! db = Db.openConfigured fail options schema dir.Path
    use slow = db.SubscribeSystem(1) |> require
    use observer = db.SubscribeSystem(2) |> require
    do! commit db (fun tx -> tx.Put(rows,1))
    if not automatic then
        let! result = db.CheckpointAsync()
        equal (Error (StorageError "disk full")) result
    let! failed = observer.ReadAsync().WaitAsync timeout
    do! db.DisposeAsync()
    let error = StorageError (if automatic then "Automatic checkpoint: disk full" else "disk full")
    equal (DatabaseEvent.CheckpointFailed(automatic,error)) (require failed).Event
    let! final = observer.ReadAsync()
    equal (DatabaseEvent.Stopped (Some error)) (require final).Event
    equal 0L (require final).Missed
    let! last = slow.ReadAsync()
    let terminal = require last
    equal 2L terminal.Sequence
    equal 1L terminal.Missed
    Assert.True terminal.ResyncRequired
    equal (DatabaseState.Faulted error) db.Status.State
    equal (Error Closed) (slow.TryRead())
}

[<Fact>]
let ``blocked and throwing metric listeners cannot delay or invalidate a commit`` () = task {
    use dir = new TempDb()
    let schema,rows,_,_ = tables ()
    use! db = Db.openAsync schema dir.Path
    use entered = new ManualResetEventSlim()
    use release = new ManualResetEventSlim()
    use listener = new MeterListener()
    let mutable calls = 0
    listener.InstrumentPublished <- fun instrument meter ->
        if instrument.Meter.Name = "Squid" && instrument.Name = "squid.wal.group.size" then
            meter.EnableMeasurementEvents instrument
    listener.SetMeasurementEventCallback<double>(fun _ _ _ _ ->
        Interlocked.Increment(&calls) |> ignore
        entered.Set()
        release.Wait timeout |> ignore
        failwith "listener failure")
    listener.Start()
    try
        let first = commit db (fun tx -> tx.Put(rows,1))
        Assert.True(entered.Wait timeout)
        do! first.WaitAsync(TimeSpan.FromSeconds 3.)
        do! (commit db (fun tx -> tx.Put(rows,2))).WaitAsync(TimeSpan.FromSeconds 3.)
        equal (Ok (Some 2)) (db.Read(fun view -> view.TryGet(rows,2)))
        use cts = new CancellationTokenSource()
        cts.Cancel()
        let! _ = Assert.ThrowsAnyAsync<OperationCanceledException>(Func<Task>(fun () -> MetricDelivery.flushAsync cts.Token :> Task))
        ()
    finally release.Set()
    use deadline = new CancellationTokenSource(timeout)
    do! MetricDelivery.flushAsync deadline.Token
    Assert.True(calls >= 2)
    equal 2L db.Status.Durability.Value.Sequence
}

[<Fact>]
let ``local status stays available without a quorum and stopped nodes report termination`` () = task {
    use group = new ClusterTests.Group(proxy = true)
    do! group.StartAll()
    let! first = group.Leader()
    let leader = group.Node first
    let follower = group.Node ((first+1)%3)
    use sub = leader.SubscribeSystem(32) |> require
    let! ok = leader.CheckReadinessAsync()
    equal (Ok ()) ok
    let! denied = follower.CheckReadinessAsync()
    match denied with Error (NotLeader _) -> () | _ -> failwith "Follower was ready"
    group.Cut()
    let! isolated = leader.CheckReadinessAsync()
    match isolated with
    | Error NoQuorum -> Assert.True(leader.LocalStatus.NoQuorumFailures > 0L)
    | Error (NotLeader _) -> ()
    | _ -> failwith "Readiness ignored partition"
    Assert.True leader.LocalStatus.IsRunning
    Assert.True(leader.LocalStatus.ApplyLag >= 0L)
    let! change = sub.ReadAsync().WaitAsync timeout
    match (require change).Event with
    | ClusterEvent.RoleChanged role -> Assert.NotEqual(NodeRole.Leader,role)
    | _ -> failwith "Role change was not observed"
    group.Heal()
    do! group.Stop first
    let! stopped = leader.CheckReadinessAsync()
    equal (Error (LocalError Closed)) stopped
    Assert.False leader.LocalStatus.IsRunning
    let mutable terminal = None
    let mutable more = true
    while more do
        match sub.TryRead() with
        | Ok (Some item) ->
            match item.Event with
            | ClusterEvent.MemberRemoved _ -> failwith "Local shutdown is not a member removal"
            | event -> terminal <- Some event
        | Error Closed -> more <- false
        | _ -> failwith "Unexpected subscription state"
    equal (Some (ClusterEvent.Stopped None)) terminal
}

[<Fact>]
let ``metrics cover writer and Raft stages including snapshots without data tags`` () = task {
    let seen = ConcurrentDictionary<string,bool>()
    use listener = new MeterListener()
    listener.InstrumentPublished <- fun instrument meter ->
        if instrument.Meter.Name = "Squid" then meter.EnableMeasurementEvents instrument
    listener.SetMeasurementEventCallback<double>(fun instrument value tags _ ->
        seen[instrument.Name] <- tags.IsEmpty && value >= 0.)
    listener.SetMeasurementEventCallback<int64>(fun instrument value tags _ ->
        seen[instrument.Name] <- tags.IsEmpty && value > 0L)
    listener.Start()
    use dir = new TempDb()
    let schema,rows,_,_ = tables ()
    let fail event = if event = AfterFlush then raise (IOException "test")
    let! db = Db.openWith fail 1 schema dir.Path
    let! result = db.Transact(fun tx -> tx.Put(rows,1); Ok () : Result<unit,unit>)
    equal (Error CommitUnknown) result
    do! db.DisposeAsync()
    use group = new ClusterTests.Group(configure = (fun o -> { o with SnapshotEvery = 1 }))
    do! group.StartAll()
    let! first = group.Leader()
    for i in 1..4 do
        let! result = (group.Node first).ExecuteAsync(Guid.NewGuid(),1)
        equal (Ok i) result
    for i in 0..2 do do! group.Stop i
    do! group.StartAll()
    let! _ = group.Leader()
    use deadline = new CancellationTokenSource(timeout)
    do! MetricDelivery.flushAsync deadline.Token
    for name in [ "writer.callback.duration"; "wal.append.duration"; "writer.commit.unknown"
                  "cluster.callback.duration"; "cluster.barrier.wait"; "cluster.apply.wait"
                  "cluster.replication.wait"; "cluster.snapshot.write.duration"; "cluster.snapshot.restore.duration" ] do
        Assert.True(seen.ContainsKey("squid." + name) && seen["squid." + name],name)
}
