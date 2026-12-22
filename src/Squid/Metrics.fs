namespace Squid

open System.Diagnostics
open System.Diagnostics.Metrics

module internal Metrics =
    let private meter = new Meter("Squid")
    let queueWait = meter.CreateHistogram<double>("squid.writer.queue.wait", "ms")
    let walSync = meter.CreateHistogram<double>("squid.wal.sync", "ms")
    let checkpoint = meter.CreateHistogram<double>("squid.checkpoint.duration", "ms")
    let clusterWait = meter.CreateHistogram<double>("squid.cluster.queue.wait", "ms")

    let record (histogram: Histogram<double>) value =
        // A failing in-process listener must not change the outcome of a commit.
        try histogram.Record(value: double)
        with _ -> ()

    let start (histogram: Histogram<double>) =
        if histogram.Enabled then Stopwatch.GetTimestamp() else 0L

    let finish (histogram: Histogram<double>) startTime =
        if startTime <> 0L then
            record histogram (Stopwatch.GetElapsedTime(startTime).TotalMilliseconds)
