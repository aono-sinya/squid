namespace Squid

open System
open System.Diagnostics
open System.IO

/// Fault-injection points used by the process termination tests.
type internal StorageEvent = BeforeFlush | AfterFlush | BeforeSwitch | AfterSwitch

/// Owned by the single writer for the whole lifetime of an open database.
type internal Store private
    (directory, tables, lease: FileStream, initialGeneration: Checkpoint.Generation, initialLog: FileStream,
     initialSequence, cache: DiskCache, observe: StorageEvent -> unit) =
    let mutable tables = tables
    let mutable sequence = initialSequence
    let mutable generation = initialGeneration
    let mutable log = initialLog
    let mutable status =
        { WalBytes = log.Position
          AppendedWalBytes = 0L
          Sequence = sequence
          CheckpointSequence = generation.Sequence
          LastCheckpointUtc =
              if generation.Sequence = 0L then None
              else Some (DateTimeOffset(File.GetLastWriteTimeUtc(Path.Combine(directory, "squid.manifest"))))
          LastCheckpointDuration = None
          AutomaticCheckpoints = 0L }

    member _.Status = status
    member _.Directory : string = directory

    member _.Cache = cache

    static member Open(directory, tables, cacheBytes, observe) =
        let directory = Directory.CreateDirectory(directory).FullName
        let lease = new FileStream(Path.Combine(directory, "squid.lock"), FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.None)
        try
            let cache = DiskCache cacheBytes
            let generation, log, root, sequence, active = Checkpoint.load directory tables cache
            try Store(directory, active, lease, generation, log, sequence, cache, observe), root, active
            with _ ->
                DiskTables.release root.DiskTables
                log.Dispose()
                reraise ()
        with _ ->
            lease.Dispose()
            reraise ()

    member _.Prepare changes = Wal.prepare (sequence + 1L) changes

    member _.PublishIndex updated =
        Checkpoint.publishIndex directory generation tables updated (fun () -> observe BeforeSwitch)
        tables <- updated
        observe AfterSwitch

    // The writer stages an independent SQW1 frame per transaction. Keep the
    // corresponding status private until Sync succeeds for the whole prefix.
    member _.Stage frame =
        Wal.write log frame
        sequence <- sequence + 1L
        status <- { status with Sequence = sequence; WalBytes = log.Position
                                AppendedWalBytes = status.AppendedWalBytes + (log.Position - status.WalBytes) }
        status

    member _.Sync() =
        observe BeforeFlush
        Wal.sync log
        observe AfterFlush

    member _.Checkpoint root automatic =
        let started = Stopwatch.GetTimestamp()
        let previous, oldLog = generation, log
        // Populate the next projection as the new snapshot is verified.
        // The current files remain pinned by readers of older roots.
        let compacted = DiskTables.create directory cache tables
        try
            let next, newLog = Checkpoint.publishWith directory tables sequence root compacted (fun () -> observe BeforeSwitch)
            generation <- next
            log <- newLog
            oldLog.Dispose()
            observe AfterSwitch
            Checkpoint.retire directory previous
        with _ ->
            DiskTables.release compacted
            reraise ()
        let elapsed = Stopwatch.GetElapsedTime(started)
        status <-
            { WalBytes = log.Position
              AppendedWalBytes = status.AppendedWalBytes
              Sequence = sequence
              CheckpointSequence = generation.Sequence
              LastCheckpointUtc = Some DateTimeOffset.UtcNow
              LastCheckpointDuration = Some elapsed
              AutomaticCheckpoints = status.AutomaticCheckpoints + (if automatic then 1L else 0L) }
        Metrics.record Metrics.checkpoint elapsed.TotalMilliseconds
        { root with DiskTables = compacted }

    member _.Close() =
        cache.Clear()
        try log.Dispose()
        finally lease.Dispose()
