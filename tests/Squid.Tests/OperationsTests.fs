module Squid.Tests.OperationsTests

open System
open System.IO
open System.Threading
open System.Threading.Tasks
open Squid
open Squid.Tests.PersistenceTests
open Xunit

let private equal expected actual =
    if expected <> actual then failwithf "Expected %A, got %A" expected actual

let private manual = { DatabaseOptions.Default with CheckpointWalBytes = None; CheckpointInterval = None }
let private tiny = { manual with CheckpointWalBytes = Some 1L; QueueCapacity = 1 }
let private disk (db: IDatabase) = db.Status.Durability.Value

[<Fact>]
let ``status tracks committed rows and durable progress through close and recovery`` () = task {
    use dir = new TempDb()
    let schema, numbers, _, cache = tables ()
    let! db = Db.openAsyncWithOptions manual schema dir.Path
    equal DatabaseState.Running db.Status.State
    equal None (disk db).LastCheckpointUtc
    let header = (disk db).WalBytes
    do! commit db (fun tx -> tx.Put(cache, 1))
    equal header (disk db).WalBytes
    do! commit db (fun tx -> tx.Put(numbers, 1); tx.Put(numbers, 2))
    equal 2 db.Status.TableRows["numbers"]
    let! aborted = db.Transact(fun tx -> tx.Delete(numbers, 1); Error () : Result<unit, unit>)
    equal (Error (Aborted ())) aborted
    do! commit db (fun tx -> tx.Delete(numbers, 2))
    equal 1 db.Status.TableRows["numbers"]
    equal 1 db.Status.TableRows["cache"]
    equal (FileInfo(dir.File "*.wal").Length) (disk db).WalBytes
    Assert.True((disk db).WalBytes > header)
    equal 2L (disk db).Sequence
    let appended = (disk db).WalBytes - header
    equal appended (disk db).AppendedWalBytes
    equal 0L (disk db).CheckpointSequence
    let! saved = db.CheckpointAsync()
    equal (Ok ()) saved
    equal header (disk db).WalBytes
    equal appended (disk db).AppendedWalBytes
    Assert.True((disk db).LastCheckpointDuration.IsSome)
    do! db.DisposeAsync()
    equal DatabaseState.Closed db.Status.State
    equal 1 db.Status.TableRows["numbers"]
    use! reopened = Db.openAsync schema dir.Path
    equal 1 reopened.Status.TableRows["numbers"]
    equal 0 reopened.Status.TableRows["cache"]
    equal 2L (disk reopened).CheckpointSequence
    Assert.True((disk reopened).LastCheckpointUtc.IsSome)
}

[<Fact>]
let ``idle timer checkpoints recovered WAL and ignores memory only writes`` () = task {
    use dir = new TempDb()
    let schema, numbers, _, cache = tables ()
    let! first = Db.openAsyncWithOptions manual schema dir.Path
    do! commit first (fun tx -> tx.Put(numbers, 1))
    do! first.DisposeAsync()
    let options = { manual with CheckpointInterval = Some (TimeSpan.FromMilliseconds 80.) }
    use! db = Db.openAsyncWithOptions options schema dir.Path
    use timeout = new CancellationTokenSource(TimeSpan.FromSeconds 5.)
    while (disk db).AutomaticCheckpoints = 0L do do! Task.Delay(10, timeout.Token)
    equal 1L (disk db).CheckpointSequence
    do! commit db (fun tx -> tx.Put(cache, 42))
    do! Task.Delay 200
    equal 1L (disk db).AutomaticCheckpoints
}

[<Fact>]
let ``manual request waits for automatic rotation and skips clean WAL`` () = task {
    use dir = new TempDb()
    let schema, numbers, _, _ = tables ()
    use entered = new ManualResetEventSlim()
    use resume = new ManualResetEventSlim()
    let observe = function
        | BeforeSwitch ->
            entered.Set()
            resume.Wait(TimeSpan.FromSeconds 10.) |> ignore
        | _ -> ()
    use! db = Db.openConfigured observe tiny schema dir.Path
    do! commit db (fun tx -> tx.Put(numbers, 1))
    Assert.True(entered.Wait(TimeSpan.FromSeconds 5.))
    let waiting = db.CheckpointAsync()
    try
        equal 1 db.Status.PendingWrites
        Assert.False(waiting.IsCompleted)
    finally resume.Set()
    let! saved = waiting
    equal (Ok ()) saved
    for i in 2..20 do
        do! commit db (fun tx -> tx.Put(numbers, i))
        let! barrier = db.CheckpointAsync()
        equal (Ok ()) barrier
        equal (int64 i) (disk db).AutomaticCheckpoints
        equal (int64 i) (disk db).CheckpointSequence
    equal 0 db.Status.PendingWrites
    equal (FileInfo(dir.File "*.wal").Length) (disk db).WalBytes
}

[<Fact>]
let ``slow automatic checkpoint saturates queue and disk full stops writes without losing ack`` () = task {
    use dir = new TempDb()
    let schema, numbers, _, _ = tables ()
    use entered = new ManualResetEventSlim()
    use resume = new ManualResetEventSlim()
    let observe = function
        | BeforeSwitch ->
            entered.Set()
            resume.Wait(TimeSpan.FromSeconds 10.) |> ignore
            raise (IOException "simulated disk full")
        | _ -> ()
    let! db = Db.openConfigured observe tiny schema dir.Path
    do! commit db (fun tx -> tx.Put(numbers, 1))
    Assert.True(entered.Wait(TimeSpan.FromSeconds 5.))
    let mutable executed = false
    let insert () = db.Transact(fun tx ->
        executed <- true
        tx.Put(numbers, 2)
        Ok () : Result<unit, unit>)
    let pending = insert ()
    try
        let! overflow = insert ()
        equal (Error (Failed Busy)) overflow
        equal 1 db.Status.PendingWrites
    finally resume.Set()
    let! result = pending
    let failure = StorageError "Automatic checkpoint: simulated disk full"
    equal (Error (Failed failure)) result
    Assert.False(executed)
    do! db.DisposeAsync()
    equal (DatabaseState.Faulted failure) db.Status.State
    equal 0L (disk db).AutomaticCheckpoints
    use! recovered = Db.openAsync schema dir.Path
    equal (Ok [|1|]) (recovered.Read(fun view -> view.Scan numbers))
}

[<Fact>]
let ``invalid checkpoint policies fail before opening files`` () =
    use dir = new TempDb()
    let schema, _, _, _ = tables ()
    for options in [ { tiny with MaxGroupCommitSize = 0 }
                     { tiny with CheckpointWalBytes = Some 0L }
                     { tiny with CheckpointInterval = Some TimeSpan.Zero }
                     { tiny with CheckpointInterval = Some TimeSpan.MaxValue } ] do
        Assert.Throws<ArgumentException>(fun () -> Db.openAsyncWithOptions options schema dir.Path |> ignore) |> ignore
    Assert.Empty(Directory.GetFiles dir.Path)
