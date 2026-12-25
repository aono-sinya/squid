module Squid.Benchmarks

open System
open System.Diagnostics
open System.Diagnostics.Metrics
open System.IO
open System.Threading
open System.Threading.Tasks
open Squid

type Item = { Id: int; Group: int; Count: int }

let rows = 10000
let groups = 100
let workers = 8

let require = function
    | Ok value -> value
    | Error error -> failwithf "Operation failed: %A" error

// The delivery queue has a single consumer. Drain it at measurement boundaries.
let waits = ResizeArray<double>()
let syncs = ResizeArray<double>()
let sizes = ResizeArray<double>()

let drain () = task {
    use timeout = new CancellationTokenSource(TimeSpan.FromSeconds 10.)
    do! MetricDelivery.flushAsync timeout.Token
}

let listen () =
    let listener = new MeterListener()
    listener.InstrumentPublished <- fun instrument meter ->
        if instrument.Meter.Name = "Squid" then meter.EnableMeasurementEvents instrument
    listener.SetMeasurementEventCallback<double>(fun instrument value _ _ ->
        match instrument.Name with
        | "squid.writer.queue.wait" -> waits.Add value
        | "squid.wal.sync" -> syncs.Add value
        | "squid.wal.group.size" -> sizes.Add value
        | _ -> ())
    listener.SetMeasurementEventCallback<int64>(fun _ _ _ _ -> ())
    listener.Start()
    listener

let percentile p (sorted: double[]) =
    sorted[int (ceil (p * float sorted.Length)) - 1]

let average (samples: ResizeArray<double>) =
    if samples.Count = 0 then "-" else sprintf "%.4f" (Seq.average samples)

let measure label iterations (operation: double[] -> Task) = task {
    let latencies = Array.zeroCreate<double> iterations
    do! drain ()
    let drops = MetricDelivery.droppedCount ()
    waits.Clear()
    syncs.Clear()
    sizes.Clear()
    let allocated = GC.GetTotalAllocatedBytes(true)
    let start = Stopwatch.GetTimestamp()
    do! operation latencies
    let seconds = Stopwatch.GetElapsedTime(start).TotalSeconds
    do! drain ()
    if MetricDelivery.droppedCount () <> drops then failwith "Incomplete measurement: metrics queue overflow."
    if sizes.Count <> syncs.Count || (sizes.Count > 0 && Seq.sum sizes <> float iterations) then
        failwith "Unexpected group size or WAL sync count."
    let allocatedPerOp = float (GC.GetTotalAllocatedBytes(true) - allocated) / float iterations
    Array.sortInPlace latencies
    let count, share =
        if syncs.Count = 0 then "-", "-"
        else string syncs.Count, sprintf "%.1f" (100. * Seq.sum syncs / (seconds * 1000.))
    printfn "%-21s %7d %11.0f %10.4f %10.4f %10s %10s %12.0f %8s %8s"
        label iterations (float iterations / seconds) (percentile 0.95 latencies) (percentile 0.99 latencies)
        (average waits) (average syncs) allocatedPerOp count share
}

let reads label count lookup =
    for i in 0..9 do lookup i
    measure label count (fun samples ->
        for i in 0..samples.Length-1 do
            let start = Stopwatch.GetTimestamp()
            lookup i
            samples[i] <- Stopwatch.GetElapsedTime(start).TotalMilliseconds
        Task.CompletedTask)

let writes label count (db: IDatabase) (items: Table<int, Item>) key =
    let run (samples: double[]) =
        let worker offset = task {
            for i in offset..workers..samples.Length-1 do
                let id = key i
                let start = Stopwatch.GetTimestamp()
                let! result = db.Transact(fun tx ->
                    let item = tx.TryGet(items, id) |> Option.get
                    tx.Put(items, { item with Count = item.Count + 1 })
                    Ok () : Result<unit, unit>)
                require result
                samples[i] <- Stopwatch.GetElapsedTime(start).TotalMilliseconds
        }
        Array.init workers worker |> Task.WhenAll :> Task
    measure label count run

let run storage directory groupSize updates subscribe = task {
    let schema = Schema()
    let items = schema.DefineSet("items", storage, 1, (fun row -> row.Id), Codec.int32, Codec.json<Item>)
    let index = schema.DefineIndex(items, "group", (fun row -> row.Group), Codec.int32)
    let verify (db: IDatabase) =
        let actual = db.Read(fun v -> v.Scan items) |> require
        if actual.Length <> rows then failwith "Lost rows"
        for item in actual do
            let expected = (if item.Id = 0 then updates else 0) + (if item.Id < updates then 1 else 0)
            if item.Count <> expected then failwithf "Update mismatch for key %d" item.Id
    let! db =
        match storage with
        | Memory -> Task.FromResult(Db.openMemory schema)
        | Durable | Disk ->
            let options = { DatabaseOptions.Default with MaxGroupCommitSize = groupSize }
            Db.openAsyncWithOptions options schema directory
    let populate () = task {
        use owned = db
        use subscription = if subscribe then (db.SubscribeSystem() |> require) :> IDisposable else null
        let! seeded = owned.Transact(fun tx ->
            for i in 0..rows-1 do tx.Put(items, { Id = i; Group = i % groups; Count = 0 })
            Ok () : Result<unit, unit>)
        require seeded

        if storage = Memory then
            do! reads "primary" 20000 (fun i ->
                let row = db.Read(fun v -> v.TryGet(items, i % rows)) |> require |> Option.get
                if row.Id <> i % rows then failwith "Wrong key")
            do! reads "index" 1000 (fun i ->
                let result = db.Read(fun v -> v.Find(index, i % groups)) |> require
                if result.Length <> rows / groups then failwith "Wrong group")
            do! reads "scan + filter" 100 (fun i ->
                let result = db.Read(fun v -> v.Scan items |> Array.filter (fun r -> r.Group = i % groups)) |> require
                if result.Length <> rows / groups then failwith "Wrong group")
        else
            let! saved = db.CheckpointAsync()
            require saved

        // Warm up the writer and reserve capacity in the metrics lists before sampling.
        waits.EnsureCapacity(updates) |> ignore
        syncs.EnsureCapacity(updates) |> ignore
        for _ in 1..10 do
            let! warm = db.Transact(fun tx ->
                tx.Put(items, tx.TryGet(items, 0) |> Option.get)
                Ok () : Result<unit, unit>)
            require warm
        do! writes $"{storage} hot" updates db items (fun _ -> 0)
        do! writes $"{storage} distinct" updates db items id
        verify db
    }
    do! populate ()
    if storage = Durable then
        let times = ResizeArray<double>()
        for _ in 1..5 do
            let start = Stopwatch.GetTimestamp()
            use! recovered = Db.openAsync schema directory
            times.Add(Stopwatch.GetElapsedTime(start).TotalMilliseconds)
            verify recovered
            let group = recovered.Read(fun v -> v.Find(index, 0)) |> require
            if group.Length <> rows / groups then failwith "Index recovery mismatch"
        printfn "Recovery (snapshot + WAL + index rebuild), median of 5 opens: %.2f ms" (times |> Seq.sort |> Seq.item 2)
}

let benchmark metrics compareGroups diagnostics =
    printfn "Rows: %d   Groups: %d   Write workers: %d   Latency/mean wait/mean sync in ms" rows groups workers
    printfn "%-21s %7s %11s %10s %10s %10s %10s %12s %8s %8s" "Workload" "Count" "Ops/s" "p95" "p99" "Queue" "WAL sync" "Bytes/op" "Syncs" "Sync %"
    let trial storage groupSize updates enabled =
        printfn "Diagnostics enabled = %b" enabled
        use listener = if enabled then listen () else null
        let dir = Directory.CreateTempSubdirectory("squid-benchmark-")
        try
            (run storage dir.FullName groupSize updates enabled).GetAwaiter().GetResult()
            (drain ()).GetAwaiter().GetResult()
        finally
            for file in dir.GetFiles() do file.Delete()
            dir.Delete()
    if diagnostics then
        printfn "Warmup"
        trial Durable workers 1000 false
        trial Durable workers 1000 true
        for round in 1..3 do
            printfn "Round %d, MaxGroupCommitSize = %d" round workers
            for enabled in (if round % 2 = 1 then [false;true] else [true;false]) do
                trial Durable workers 4000 enabled
    elif compareGroups then
        for round in 1..3 do
            for size in (if round % 2 = 1 then [1; workers] else [workers; 1]) do
                printfn "Round %d, MaxGroupCommitSize = %d" round size
                trial Durable size 4000 metrics
    else
        trial Memory 1 4000 metrics
        trial Durable 1 200 metrics
    0

[<EntryPoint>]
let main args =
    match args with
    | [||] -> benchmark true false false
    | [| "--no-metrics" |] -> benchmark false false false
    | [| "--group-commit" |] -> benchmark true true false
    | [| "--diagnostics" |] -> benchmark true false true
    | [| "--disk" |] -> DiskBench.run ()
    | _ when args[0] = "--capacity" || args[0] = "--capacity-case" -> Capacity.command args
    | [| "--soak"; seconds |] when (match Int32.TryParse seconds with true, n -> n > 0 | _ -> false) ->
        (Soak.run (TimeSpan.FromSeconds(float seconds))).GetAwaiter().GetResult()
        0
    | _ ->
        eprintfn "Usage: Squid.Benchmarks [--no-metrics | --group-commit | --diagnostics | --disk | --soak SECONDS | --capacity NEW.csv [OPERATIONS ROUNDS] | --capacity-case PROFILE MODE OPERATIONS]"
        2
