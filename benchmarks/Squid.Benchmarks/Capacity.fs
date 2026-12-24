module Squid.Capacity

open System
open System.Diagnostics
open System.Diagnostics.Metrics
open System.Globalization
open System.IO
open System.Reflection
open System.Threading
open System.Threading.Tasks
open Squid
open Squid.Cluster

type private Profile =
    { Rows: int; Bytes: int; Indexes: int; Workers: int; WriteEvery: int; Length: int }

let private baseline = { Rows = 1000; Bytes = 128; Indexes = 1; Workers = 4; WriteEvery = 1; Length = 1 }

let private profiles =
    [ "base", baseline
      "serial", { baseline with Workers = 1 }
      "parallel", { baseline with Workers = 8 }
      "wide", { baseline with Bytes = 1024 }
      "no-index", { baseline with Indexes = 0 }
      "three-index", { baseline with Indexes = 3 }
      "mixed", { baseline with WriteEvery = 5 }
      "large", { baseline with Rows = 10000 }
      "hot", { baseline with Rows = 1 }
      "history", { baseline with Rows = 1; Length = 4 } ]

let private modes =
    [ "local", (1, false)
      "guid3", (3, false)
      "session3", (3, true)
      "guid5", (5, false)
      "session5", (5, true) ]

let private wait (work: Task<'T>) = work.GetAwaiter().GetResult()
let private require = function Ok value -> value | Error e -> failwithf "Operation failed: %A" e
let private check condition message = if not condition then failwith message
let private warmup = 32
let private ackInterval = 32L

// Each write returns the new count. The primary key and count occupy the first eight bytes.
let private key (row: byte[]) = BitConverter.ToInt32(row, 0)
let private count (row: byte[]) = BitConverter.ToInt32(row, 4)

type private Inventory(p: Profile) =
    let schema = Schema()
    let items = schema.DefineSet("items", Durable, 1, key, Codec.orderedInt32, Codec.bytes)
    let row (id: int) (value: int) =
        let bytes = Array.zeroCreate<byte> p.Bytes
        BitConverter.GetBytes(id).CopyTo(bytes, 0)
        BitConverter.GetBytes(value).CopyTo(bytes, 4)
        bytes
    let bucket n r = (key r * n + count r) % 32
    let indexes =
        [ for n in 1..p.Indexes -> n, schema.DefineIndex(items, $"bucket{n}", bucket n, Codec.int32) ]

    member _.Schema = schema
    member _.Seed(tx: ITransaction) =
        for i in 0..p.Rows-1 do tx.Put(items, row i 0)
        Ok () : Result<unit,unit>
    member _.Read id (view: IReadView) =
        let current = view.TryGet(items, id) |> Option.get
        check (key current = id) "Unexpected primary key"
        count current
    member this.Update (tx: ITransaction) id =
        let value = this.Read id tx + 1
        tx.Put(items, row id value)
        Ok value : Result<int,string>
    member _.Verify (expected: int[]) (view: IReadView) =
        let rows = Array.mapi row expected
        check (view.Scan items = rows) "Committed rows differ from the reference model"
        for n, index in indexes do
            let groups = rows |> Array.groupBy (bucket n) |> Map.ofArray
            for b in 0..31 do
                let matches = Map.tryFind b groups |> Option.defaultValue Array.empty
                check (view.Find(index, b) = matches) $"Index {n}, bucket {b} mismatch"

type private Store =
    { Read: int -> Task<int>
      Write: SessionRequest -> Guid -> int -> Task<int>
      Ack: SessionRequest -> Task<unit>
      Checkpoint: unit -> Task<unit> }

let private localStore (inventory: Inventory) (db: IDatabase) =
    { Read = fun id -> db.Read(inventory.Read id) |> require |> Task.FromResult
      Write = fun _ _ id -> task {
          let! result = db.Transact(fun tx -> inventory.Update tx id)
          return require result }
      Ack = fun _ -> Task.FromResult()
      Checkpoint = fun () -> task {
          let! saved = db.CheckpointAsync()
          require saved |> ignore } }

let private replicaStore (inventory: Inventory) (node: ClusterNode<int,int>) sessions =
    { Read = fun id -> task {
          let! result = node.ReadAsync(inventory.Read id)
          return require result }
      Write = fun request guid id -> task {
          let! result =
              if sessions then node.ExecuteSessionAsync(request, id)
              else node.ExecuteAsync(guid, id)
          return require result }
      Ack = fun request -> task {
          let! result = node.AcknowledgeAsync(request.SessionId, request.Sequence)
          require result }
      Checkpoint = fun () -> Task.FromResult() }

let private drain () =
    use timeout = new CancellationTokenSource(TimeSpan.FromSeconds 10.)
    (MetricDelivery.flushAsync timeout.Token).GetAwaiter().GetResult()

// GetTotalMemory returned negative estimates in multi-node runs on Windows.
// Use the heap and fragmentation figures from the same completed full GC.
let private heapBytes () =
    GC.Collect(GC.MaxGeneration, GCCollectionMode.Forced, true, true)
    let info = GC.GetGCMemoryInfo GCKind.FullBlocking
    let live = info.HeapSizeBytes - info.FragmentedBytes
    check (live > 0L) "Invalid heap measurement"
    live

// The delivery queue has a single reader. Collect sums only, outside the writer thread.
type private Timings() =
    let listener = new MeterListener()
    let totals = Collections.Concurrent.ConcurrentDictionary<string, int * float>()
    do
        listener.InstrumentPublished <- fun instrument meter ->
            if instrument.Meter.Name = "Squid" then meter.EnableMeasurementEvents instrument
        listener.SetMeasurementEventCallback<double>(fun instrument value _ _ ->
            let name = instrument.Name
            let n, ms = match totals.TryGetValue name with true, pair -> pair | _ -> 0, 0.
            totals[name] <- n + 1, ms + value)
        listener.SetMeasurementEventCallback<int64>(fun _ _ _ _ -> ())
        listener.Start()
    member _.Get name =
        match totals.TryGetValue ("squid." + name) with true, pair -> pair | _ -> 0, 0.
    interface IDisposable with member _.Dispose() = listener.Dispose()

let private number (value: float) = value.ToString("0.######", CultureInfo.InvariantCulture)

let private timings (metrics: Timings) local length writes acknowledgments =
    let prefix = if local then "writer" else "cluster"
    let snapshot = if local then "checkpoint.duration" else "cluster.snapshot.write.duration"
    let samples, _ = metrics.Get (prefix + ".callback.duration")
    check (samples = writes) $"Expected {writes} callbacks, got {samples}"
    if local then
        check (fst (metrics.Get "wal.sync") = writes) "Missing WAL sync measurements"
        check (fst (metrics.Get snapshot) = 1) "Missing checkpoint measurement"
    else
        let proposals = writes + acknowledgments
        let calls = length + acknowledgments
        check (fst (metrics.Get "cluster.queue.wait") = calls) "Missing admission measurements"
        check (fst (metrics.Get "cluster.barrier.wait") = calls) "Missing read barrier measurements"
        check (fst (metrics.Get "cluster.replication.wait") = proposals) "Missing replication measurements"
        check (fst (metrics.Get "cluster.apply.wait") = calls + proposals) "Missing apply measurements"
    [ for label, metric in
          [ "queue", prefix + ".queue.wait"
            "callback", prefix + ".callback.duration"
            "sync", "wal.sync"
            "barrier", "cluster.barrier.wait"
            "replication", "cluster.replication.wait"
            "apply", "cluster.apply.wait"
            "snapshot", snapshot ] do
          let n, total = metrics.Get metric
          yield label + "_count", string n
          yield label + "_mean_ms", if n = 0 then "" else number (total / float n) ]

let private latency label (samples: float[]) =
    Array.sortInPlace samples
    [ for p in [50; 95; 99] do
          let rank = int (ceil (float samples.Length * float p / 100.))
          yield $"{label}_p{p}_ms", if rank = 0 then "" else number samples[rank-1] ]

// Use a fixed request stream and a commutative reference model. Arrival order may vary.
type private Workload(p: Profile, operations: int, local: bool, sessions: bool) =
    let length = operations * p.Length
    let isWrite i = i % p.WriteEvery = 0
    let target i = int (int64 i * 7919L % int64 p.Rows)
    let expected = Array.zeroCreate<int> p.Rows
    let ids = Array.init p.Workers (fun _ -> Guid.NewGuid())
    let sequences = Array.zeroCreate<int64> p.Workers
    let lastGuid = Array.zeroCreate<Guid> p.Workers
    let replies = Array.zeroCreate<int> length
    let elapsed = Array.zeroCreate<float> length
    let writes = (length - 1) / p.WriteEvery + 1
    do
        expected[0] <- warmup
        for i in 0..length-1 do
            if isWrite i then expected[target i] <- expected[target i] + 1

    let execute (store: Store) warming =
        let start = TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
        let worker w = task {
            do! start.Task
            let mutable pending = 0L
            let mutable seqNo = sequences[w]
            let request () = { SessionId = ids[w]; Sequence = seqNo }
            let size = if warming then warmup else length
            for i in w..p.Workers..size-1 do
                let id = if warming then 0 else target i
                let stamp = Stopwatch.GetTimestamp()
                let mutable value = 0
                if warming || isWrite i then
                    seqNo <- seqNo + 1L
                    let guid = if sessions || local then Guid.Empty else Guid.NewGuid()
                    let! result = store.Write (request ()) guid id
                    value <- result
                    lastGuid[w] <- guid
                    pending <- pending + 1L
                else
                    let! result = store.Read id
                    value <- result
                if not warming then
                    elapsed[i] <- Stopwatch.GetElapsedTime(stamp).TotalMilliseconds
                    replies[i] <- value
                if sessions && pending = ackInterval then
                    do! store.Ack(request ())
                    pending <- 0L
                if local && not warming && i = length / 2 then
                    do! store.Checkpoint()
            if sessions && pending > 0L then do! store.Ack(request ())
            sequences[w] <- seqNo
        }
        let all = Array.init p.Workers worker |> Task.WhenAll
        start.SetResult()
        wait all |> ignore

    member _.Expected = expected
    member _.Ids = ids

    member _.Measure(store) =
        execute store true
        drain ()
        use metrics = new Timings()
        let drops = MetricDelivery.droppedCount()
        let before = heapBytes ()
        let allocated = GC.GetTotalAllocatedBytes true
        let timer = Stopwatch.StartNew()
        execute store false
        timer.Stop()
        let bytes = GC.GetTotalAllocatedBytes(true) - allocated
        drain ()
        use host = Process.GetCurrentProcess()
        let peak = host.PeakWorkingSet64
        let after = heapBytes ()
        check (MetricDelivery.droppedCount() = drops) "Metrics dropped during measurement"
        let acks =
            if sessions then
                sequences |> Array.sumBy (fun n ->
                    let updates = n - int64 (warmup / p.Workers)
                    int ((updates + ackInterval - 1L) / ackInterval))
            else 0
        let observations = timings metrics local length writes acks
        let seen = expected |> Array.map (fun n -> Array.zeroCreate<bool> (n + 1))
        let reads, updates = ResizeArray<float>(), ResizeArray<float>()
        for i in 0..length-1 do
            let id, value = target i, replies[i]
            let initial = if id = 0 then warmup else 0
            check (initial <= value && value <= expected[id]) "Reply outside expected range"
            if isWrite i then
                check (value > initial && not (seen[id][value])) "Duplicate update reply"
                seen[id][value] <- true
                updates.Add elapsed[i]
            else reads.Add elapsed[i]
        [ "operations", string length; "writes", string writes; "acks", string acks
          "ops_s", number (float length / timer.Elapsed.TotalSeconds)
          "allocated_per_op", number (float bytes / float length)
          "heap_before", string before; "heap_after", string after; "peak_ws", string peak ]
        @ latency "write" (updates.ToArray()) @ latency "read" (reads.ToArray()) @ observations

    member _.CheckHistory(leader: ClusterNode<int,int>, nodes: ClusterNode<int,int> list) =
        let membership = leader.GetMembershipAsync() |> wait |> require
        let retained = if sessions then 0 else warmup + writes
        for node in nodes do
            node.WaitForCatchUpAsync membership |> wait |> require |> ignore
            let status = node.LocalStatus
            check (status.ReceiptCount = retained && status.LegacyReceiptCount = retained &&
                   status.ResponseBytes = int64 retained * 4L && status.TableRows["items"] = p.Rows &&
                   status.SessionCount = (if sessions then p.Workers else 0)) "Replica history mismatch"
        for w in 0..p.Workers-1 do
            if sessions then
                let s = leader.SessionStatusAsync(ids[w]) |> wait |> require
                check (s.LastSequence = sequences[w] && s.AcknowledgedThrough = sequences[w]) "Invalid session watermark"
                let request = { SessionId = ids[w]; Sequence = sequences[w] }
                check (wait (leader.LookupSessionAsync request) = Error AlreadyAcknowledged) "Unexpected retained reply"
            else
                let i = seq { w..p.Workers..length-1 } |> Seq.filter isWrite |> Seq.last
                check (wait (leader.LookupAsync lastGuid[w]) = Ok (Some replies[i])) "GUID lookup mismatch"
        let s = leader.LocalStatus
        [ "receipts", string s.ReceiptCount; "reply_bytes", string s.ResponseBytes ]

let private withDatabase schema path action =
    let db = Db.openAsync schema path |> wait
    try action db
    finally db.DisposeAsync().AsTask().GetAwaiter().GetResult()

let private local path (inventory: Inventory) (work: Workload) =
    let result = withDatabase inventory.Schema path (fun db ->
        db.Transact inventory.Seed |> wait |> require
        db.CheckpointAsync() |> wait |> require |> ignore
        let result = work.Measure(localStore inventory db)
        db.Read(inventory.Verify work.Expected) |> require
        result)
    let timer = Stopwatch.StartNew()
    withDatabase inventory.Schema path (fun db ->
        timer.Stop()
        db.Read(inventory.Verify work.Expected) |> require)
    result @ [ "receipts", ""; "reply_bytes", ""; "restart_ms", number timer.Elapsed.TotalMilliseconds ]

let private replicated root path (inventory: Inventory) (work: Workload) replicas sessions =
    let schema = inventory.Schema
    let commands = { Command = Codec.int32; Reply = Codec.int32; Handle = inventory.Update }
    let id, members = Guid.NewGuid(), Soak.endpoints replicas
    let archive = Path.Combine(root, "archive")
    withDatabase schema (Path.Combine(root, "seed")) (fun db ->
        db.Transact inventory.Seed |> wait |> require
        db.BackupAsync archive |> wait |> require |> ignore)
    Cluster.restoreAsync id members schema commands archive path |> wait |> ignore
    let cycle first =
        let running = ResizeArray<ClusterNode<int,int>>()
        try
            let timer = Stopwatch.StartNew()
            for i, address in List.indexed members do
                let options = Cluster.options id (Path.Combine(path, string i)) address members
                running.Add(Cluster.startAsync options schema commands |> wait)
            let nodes = List.ofSeq running
            let leader = Soak.ready nodes |> wait
            timer.Stop()
            let result =
                if first then
                    if sessions then
                        for session in work.Ids do leader.OpenSessionAsync session |> wait |> require
                    work.Measure(replicaStore inventory leader sessions)
                else [ "restart_ms", number timer.Elapsed.TotalMilliseconds ]
            leader.ReadAsync(inventory.Verify work.Expected) |> wait |> require
            let history = work.CheckHistory(leader, nodes)
            if first then result @ history else result
        finally
            running
            |> Seq.map (fun node -> (node :> IAsyncDisposable).DisposeAsync().AsTask())
            |> Task.WhenAll
            |> fun all -> all.GetAwaiter().GetResult()
    let result = cycle true
    result @ cycle false

let private validate operations =
    if operations < 100 || operations > 1000000 then invalidArg "operations" "Use 100..1000000 operations."

let private select label value choices =
    match List.tryFind (fun (name, _) -> name = value) choices with
    | Some (_, setting) -> setting
    | None ->
        let names = choices |> List.map fst |> String.concat ", "
        invalidArg label $"Choose one of {names}."

let private single profile mode operations =
    validate operations
    let p = select "profile" profile profiles
    let replicas, sessions = select "mode" mode modes
    let inventory = Inventory p
    let work = Workload(p, operations, (replicas = 1), sessions)
    let dir = Directory.CreateTempSubdirectory("squid-capacity-")
    let data = Path.Combine(dir.FullName, "data")
    try
        let results =
            if replicas = 1 then local data inventory work
            else replicated dir.FullName data inventory work replicas sessions
        let disk = DirectoryInfo(data).EnumerateFiles("*", SearchOption.AllDirectories) |> Seq.sumBy _.Length
        let fields =
            [ "profile", profile; "mode", mode; "rows", string p.Rows; "row_bytes", string p.Bytes
              "indexes", string p.Indexes; "workers", string p.Workers; "disk_bytes", string disk ] @ results
        printfn "%s" (fields |> List.map fst |> String.concat ",")
        printfn "%s" (fields |> List.map snd |> String.concat ",")
        0
    finally
        if dir.Parent.FullName = DirectoryInfo(Path.GetTempPath()).FullName.TrimEnd(Path.DirectorySeparatorChar)
           && dir.Name.StartsWith("squid-capacity-") then dir.Delete(true)

// Isolate GC state and process high-water marks. Fail the matrix on any rejected operation.
let private child profile mode operations =
    let start = ProcessStartInfo("dotnet", UseShellExecute = false, CreateNoWindow = true, RedirectStandardOutput = true)
    for arg in [ Assembly.GetExecutingAssembly().Location; "--capacity-case"; profile; mode; string operations ] do
        start.ArgumentList.Add arg
    use proc = Process.Start start
    let output = proc.StandardOutput.ReadToEndAsync()
    proc.WaitForExit()
    let lines = (wait output).Split([| '\r'; '\n' |], StringSplitOptions.RemoveEmptyEntries)
    check (proc.ExitCode = 0 && lines.Length = 2) $"Failed case {profile} {mode} (exit {proc.ExitCode})"
    lines[0], lines[1]

let private run output operations rounds =
    validate operations
    if rounds < 1 then invalidArg "rounds" "Specify at least one round."
    use file = new FileStream(output, FileMode.CreateNew, FileAccess.Write, FileShare.Read)
    use csv = new StreamWriter(file)
    csv.AutoFlush <- true
    let cases = [ for profile, _ in profiles do for mode, _ in modes -> profile, mode ]
    let mutable header = ""
    for round in 1..rounds do
        let offset = ((round - 1) / 2 % cases.Length * 17) % cases.Length
        let rotated = List.skip offset cases @ List.take offset cases
        for profile, mode in (if round % 2 = 0 then List.rev rotated else rotated) do
            eprintfn "Round %d/%d  %s  %s" round rounds profile mode
            let columns, row = child profile mode operations
            if header = "" then
                header <- columns
                csv.WriteLine("round," + columns)
            check (columns = header) "Inconsistent measurement columns"
            csv.WriteLine($"{round},{row}")
    0

let command args =
    let integer label (value: string) =
        match Int32.TryParse value with
        | true, n -> n
        | _ -> invalidArg label "Expected a whole number."
    try
        match args with
        | [| "--capacity"; output |] -> run output 500 3
        | [| "--capacity"; output; operations; rounds |] ->
            run output (integer "operations" operations) (integer "rounds" rounds)
        | [| "--capacity-case"; profile; mode; operations |] ->
            single profile mode (integer "operations" operations)
        | _ ->
            eprintfn "Usage: --capacity NEW.csv [OPERATIONS ROUNDS] | --capacity-case PROFILE MODE OPERATIONS"
            2
    with
    | :? ArgumentException as e ->
        eprintfn "%s" e.Message
        2
    | e ->
        eprintfn "Capacity measurement failed: %s" e.Message
        1
