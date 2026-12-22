namespace Squid

open System.Diagnostics
open System.Diagnostics.Metrics
open System.Threading
open System.Threading.Channels
open System.Threading.Tasks

module internal Metrics =
    let private meter = new Meter("Squid")
    let queueWait = meter.CreateHistogram<double>("squid.writer.queue.wait", "ms")
    let walSync = meter.CreateHistogram<double>("squid.wal.sync", "ms")
    let checkpoint = meter.CreateHistogram<double>("squid.checkpoint.duration", "ms")
    let clusterWait = meter.CreateHistogram<double>("squid.cluster.queue.wait", "ms")
    let groupSize = meter.CreateHistogram<double>("squid.wal.group.size", "{transaction}")
    let callback = meter.CreateHistogram<double>("squid.writer.callback.duration", "ms")
    let append = meter.CreateHistogram<double>("squid.wal.append.duration", "ms")
    let clusterCallback = meter.CreateHistogram<double>("squid.cluster.callback.duration", "ms")
    let barrier = meter.CreateHistogram<double>("squid.cluster.barrier.wait", "ms")
    let replication = meter.CreateHistogram<double>("squid.cluster.replication.wait", "ms")
    let applyWait = meter.CreateHistogram<double>("squid.cluster.apply.wait", "ms")
    let snapshotWrite = meter.CreateHistogram<double>("squid.cluster.snapshot.write.duration", "ms")
    let snapshotRestore = meter.CreateHistogram<double>("squid.cluster.snapshot.restore.duration", "ms")
    let busy = meter.CreateCounter<int64>("squid.writer.queue.rejected")
    let commitUnknown = meter.CreateCounter<int64>("squid.writer.commit.unknown")
    let checkpointFailed = meter.CreateCounter<int64>("squid.checkpoint.failed")
    let queueFull = meter.CreateCounter<int64>("squid.cluster.queue.rejected")
    let queueTimeout = meter.CreateCounter<int64>("squid.cluster.queue.timeout")
    let noQuorum = meter.CreateCounter<int64>("squid.cluster.no_quorum")
    let outcomeUnknown = meter.CreateCounter<int64>("squid.cluster.outcome.unknown")

    // MeterListener invokes application code synchronously. Keep it away from
    // the writer, admission locks, Raft callbacks and request deadlines.
    type private Sample =
        | Value of Histogram<double> * double
        | Count of Counter<int64> * int64
        | Barrier of TaskCompletionSource

    let private queue =
        Channel.CreateBounded<Sample>(BoundedChannelOptions(8192, SingleReader = true,
                                     AllowSynchronousContinuations = false, FullMode = BoundedChannelFullMode.Wait))
    let mutable private dropped = 0L
    let droppedCount () = Interlocked.Read(&dropped)
    let private enqueue sample =
        if not (queue.Writer.TryWrite sample) then Interlocked.Increment(&dropped) |> ignore

    let private pump = backgroundTask {
        while true do
            let! item = queue.Reader.ReadAsync()
            try
                match item with
                | Value (histogram,value) -> histogram.Record value
                | Count (counter,value) -> counter.Add value
                | Barrier completion -> completion.TrySetResult() |> ignore
            with _ -> () // A listener failure must not kill subsequent measurements.
    }

    let drain (token: CancellationToken) = task {
        let completion = TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
        do! queue.Writer.WriteAsync(Barrier completion,token)
        do! completion.Task.WaitAsync(token)
    }

    let record (histogram: Histogram<double>) value =
        if histogram.Enabled then enqueue (Value(histogram,value))

    let count (counter: Counter<int64>) value =
        if counter.Enabled then enqueue (Count(counter,value))

    let start (histogram: Histogram<double>) =
        if histogram.Enabled then Stopwatch.GetTimestamp() else 0L

    let finish (histogram: Histogram<double>) startTime =
        if startTime <> 0L then
            record histogram (Stopwatch.GetElapsedTime(startTime).TotalMilliseconds)

/// Process-wide, best-effort measurements. Flushing does not synchronize any database.
[<RequireQualifiedAccess>]
module MetricDelivery =
    /// Samples dropped because the listener queue was full since process start.
    let droppedCount () = Metrics.droppedCount ()
    /// For finite measurement intervals, call before disposing the listener.
    let flushAsync cancellationToken = Metrics.drain cancellationToken
