namespace Squid

open System
open System.Threading
open System.Threading.Channels
open System.Threading.Tasks

type private StagedCommit =
    { After: State.Root
      Resolve: bool -> unit }

type internal Database(owner: obj, tables: Map<string, Definition>, options: DatabaseOptions, store: Store option, initialRoot: State.Root) =
    let mutable root = initialRoot
    let cursors = CursorPool(owner, tables, options.Cursors)
    let notifications = ChangeHub()
    let events = SystemHub<DatabaseEvent>()
    let mutable durability = store |> Option.map _.Status
    let mutable finalCounts = None
    let counts (snapshot: State.Root) =
        tables |> Map.map (fun name _ -> (State.rowsFor snapshot.Rows name).Count)
    let gate = obj()
    let mutable closed = false
    let mutable fault = None
    let mutable readers = 0
    let readersDrained = TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
    let queue =
        Channel.CreateBounded<unit -> unit>(
            BoundedChannelOptions(options.QueueCapacity, SingleReader = true, FullMode = BoundedChannelFullMode.Wait))

    let stop () =
        lock gate (fun () ->
            closed <- true
            cursors.Close()
            queue.Writer.TryComplete() |> ignore
            if readers = 0 then readersDrained.TrySetResult() |> ignore)

    let failStorage (ex: exn) =
        let error = StorageError ex.Message
        lock gate (fun () ->
            if fault.IsNone then fault <- Some error
            stop ())
        error

    // Only the writer touches this deadline. It starts on the first dirty frame,
    // so continuous writes cannot indefinitely postpone a time-based checkpoint.
    let mutable deadline : CancellationTokenSource option = None
    let clearDeadline () =
        deadline |> Option.iter (fun timer -> timer.Dispose())
        deadline <- None

    let checkpoint automatic =
        match store with
        | None -> Error (InvalidUsage "Checkpoint requires a directory.")
        | Some disk when disk.Status.Sequence = disk.Status.CheckpointSequence -> Ok ()
        | Some disk ->
            clearDeadline ()
            try
                disk.Checkpoint (Volatile.Read(&root)).Rows automatic
                lock gate (fun () -> durability <- Some disk.Status)
                Ok ()
            with ex ->
                let cause = if automatic then IO.IOException($"Automatic checkpoint: {ex.Message}", ex) :> exn else ex
                let error = failStorage cause
                Metrics.count Metrics.checkpointFailed 1L
                events.Publish(DatabaseEvent.CheckpointFailed(automatic,error))
                Error error

    let checkpointDue (d: DurabilityStatus) =
        Option.exists (fun size -> d.WalBytes >= size) options.CheckpointWalBytes
        || Option.exists (fun (timer: CancellationTokenSource) -> timer.IsCancellationRequested) deadline

    let checkAutomatic () =
        match durability with
        | Some d when fault.IsNone && d.Sequence > d.CheckpointSequence ->
            if checkpointDue d then
                checkpoint true |> ignore
            elif deadline.IsNone then
                deadline <- options.CheckpointInterval |> Option.map (fun interval -> new CancellationTokenSource(interval))
        | _ -> ()

    let closeStore () =
        try store |> Option.iter (fun disk -> disk.Close())
        with ex ->
            failStorage ex |> ignore
            reraise ()

    // Only this writer can see staged roots. Each continuation captures its own
    // result type, notification delta and matching WAL position.
    let staged = ResizeArray<StagedCommit>()

    let resolve synced =
        if synced then Metrics.record Metrics.groupSize (float staged.Count)
        else Metrics.count Metrics.commitUnknown (int64 staged.Count)
        for commit in staged do commit.Resolve synced
        staged.Clear()

    let flush () =
        if staged.Count > 0 then
            try store.Value.Sync()
            with ex -> failStorage ex |> ignore
            resolve fault.IsNone

    let writer = backgroundTask {
        let mutable running = true
        checkAutomatic ()
        while running do
            let token = match deadline with Some timer -> timer.Token | None -> CancellationToken.None
            try
                let! ready = queue.Reader.WaitToReadAsync(token)
                if ready then
                    let mutable run = Unchecked.defaultof<unit -> unit>
                    while queue.Reader.TryRead(&run) do
                        run ()
                        if staged.Count = 0 then checkAutomatic ()
                    // Never wait for another arrival with a response outstanding.
                    if staged.Count > 0 then
                        flush ()
                        checkAutomatic ()
                else
                    running <- false
            with :? OperationCanceledException when token.IsCancellationRequested ->
                checkAutomatic ()
        clearDeadline ()
        // The channel is closed and all accepted writes have completed.
        notifications.Close()
        do! readersDrained.Task
        let last = counts (Volatile.Read(&root))
        try closeStore ()
        finally
            lock gate (fun () ->
                finalCounts <- Some last
                Volatile.Write(&root, State.empty))
            events.Close(DatabaseEvent.Stopped fault)
    }

    let submit reject operation =
        match Session.CheckEntry() with
        | Error error -> Task.FromResult(reject error)
        | Ok () ->
            let completion = TaskCompletionSource<_>(TaskCreationOptions.RunContinuationsAsynchronously)
            let mutable queuedAt = 0L
            let run () =
                Metrics.finish Metrics.queueWait queuedAt
                try
                    match fault with
                    | Some error -> completion.SetResult(reject error)
                    | None -> operation completion.SetResult
                with ex -> completion.SetException ex
            lock gate (fun () ->
                queuedAt <- Metrics.start Metrics.queueWait
                if closed then Task.FromResult(reject Closed)
                elif queue.Writer.TryWrite run then completion.Task
                else
                    Metrics.count Metrics.busy 1L
                    Task.FromResult(reject Busy))

    // A read-only result, abort or memory change can depend on a staged frame.
    // Resolve that prefix first, suppressing dependent results on I/O failure.
    let afterFlush reject operation =
        flush ()
        match fault with
        | Some error -> reject error
        | None -> operation ()

    let stage (disk: Store) before changes after value complete =
        let prepared =
            try Ok (disk.Prepare changes)
            with ex -> Error (StorageError ex.Message)
        match prepared with
        | Error error ->
            // A preparation failure is definite. Earlier writes still need their sync.
            complete (afterFlush (Failed >> Error) (fun () -> Error (Failed error)))
        | Ok frame ->
            let status =
                try
                    let started = Metrics.start Metrics.append
                    try Some (disk.Stage frame)
                    finally Metrics.finish Metrics.append started
                with ex ->
                    failStorage ex |> ignore
                    resolve false
                    Metrics.count Metrics.commitUnknown 1L
                    None
            match status with
            | None -> complete (Error CommitUnknown)
            | Some position ->
                let publish synced =
                    if not synced then complete (Error CommitUnknown)
                    else
                        notifications.Commit(before, changes, fun () ->
                            lock gate (fun () ->
                                durability <- Some position
                                Volatile.Write(&root, after)))
                        complete (Ok value)
                staged.Add { After = after; Resolve = publish }
                // Bound retained deltas even for large transactions.
                if staged.Count >= options.MaxGroupCommitSize ||
                   position.WalBytes - durability.Value.WalBytes >= 1024L * 1024L ||
                   checkpointDue position then flush ()

    let execute (callback: ITransaction -> Result<'T, 'E>) complete =
        let before =
            if staged.Count = 0 then Volatile.Read(&root)
            else staged[staged.Count - 1].After
        let finish result = complete (afterFlush (Failed >> Error) (fun () -> result))
        let session = Session(owner, tables, before)
        let started = Metrics.start Metrics.callback
        let result = session.RunTransaction callback
        Metrics.finish Metrics.callback started
        match result with
        | Error error -> finish (Error (Failed error))
        | Ok (Error reason, _, _) -> finish (Error (Aborted reason))
        | Ok (Ok value, changes, _) when changes.IsEmpty -> finish (Ok value)
        | Ok (Ok value, changes, after) ->
            let writes mode = changes |> Map.exists (fun (name, _) _ -> tables[name].Storage = mode)
            match store with
            | Some disk when writes Durable ->
                if writes Storage.Memory then finish (Error (Failed MixedStorage))
                else stage disk before changes after value complete
            | _ ->
                complete (afterFlush (Failed >> Error) (fun () ->
                    notifications.Commit(before, changes, fun () -> Volatile.Write(&root, after))
                    Ok value))

    interface IDatabase with
        member _.SubscribeSystem(capacity) =
            if lock gate (fun () -> closed) then Error Closed
            else events.Subscribe capacity

        member _.Subscribe(table, capacity) =
            if lock gate (fun () -> closed) then Error Closed
            else notifications.Subscribe(owner, table, capacity)

        member _.BackupAsync(directory, options) =
            let captured =
                lock gate (fun () ->
                    match Session.CheckEntry(), store, durability with
                    | Error error, _, _ -> Error error
                    | _ when closed -> Error Closed
                    | _, Some disk, Some d ->
                        let snapshot : Archive.Snapshot =
                            { Rows = (Volatile.Read(&root)).Rows; Receipts = Map.empty; Sessions = Map.empty; Cluster = None
                              Position = d.Sequence; Utc = DateTimeOffset.UtcNow
                              Started = Diagnostics.Stopwatch.GetTimestamp() }
                        Ok (disk.Directory, snapshot)
                    | _ -> Error (InvalidUsage "Backup requires a persistent database."))
            match captured with
            | Error error -> Task.FromResult(Error error)
            | Ok (source, snapshot) ->
                Archive.export source tables snapshot directory (defaultArg options BackupOptions.Default)

        member _.Status =
            let state, snapshot, last, progress, pending, active =
                lock gate (fun () ->
                    let state =
                        match fault with
                        | Some error -> DatabaseState.Faulted error
                        | None when finalCounts.IsSome -> DatabaseState.Closed
                        | None when closed -> DatabaseState.Closing
                        | None -> DatabaseState.Running
                    state, Volatile.Read(&root), finalCounts, durability, queue.Reader.Count, readers)
            { State = state
              TableRows = last |> Option.defaultWith (fun () -> counts snapshot)
              Durability = progress
              PendingWrites = pending
              QueueCapacity = options.QueueCapacity
              ActiveCursors = cursors.Count
              ActiveReaders = active }

        member _.OpenCursor(table, bounds) =
            cursors.Open(Volatile.Read(&root), table, bounds)

        member _.OpenIndexCursor(index, bounds) =
            cursors.OpenIndex(Volatile.Read(&root), index, bounds)

        member _.Read(callback) =
            match Session.CheckEntry() with
            | Error error -> Error error
            | Ok () ->
                let accepted =
                    lock gate (fun () ->
                        if not closed then readers <- readers + 1
                        not closed)
                if not accepted then Error Closed
                else
                    try
                        let session = Session(owner, tables, Volatile.Read(&root))
                        session.Run(fun () -> callback session.ReadView) |> Result.map (fun (value, _, _) -> value)
                    finally
                        lock gate (fun () ->
                            readers <- readers - 1
                            if closed && readers = 0 then readersDrained.TrySetResult() |> ignore)

        member _.Transact(callback) =
            submit (Failed >> Error) (execute callback)

        member _.CheckpointAsync() =
            submit Error (fun complete -> complete (afterFlush Error (fun () -> checkpoint false)))

        member _.DisposeAsync() =
            match Session.CheckEntry() with
            | Error error -> ValueTask.FromException(InvalidOperationException(string error))
            | Ok () ->
                stop ()
                ValueTask(writer :> Task)

[<RequireQualifiedAccess>]
module Db =
    let private validate (options: DatabaseOptions) =
        if options.QueueCapacity < 1 then invalidArg "options" "Expected a positive queue capacity."
        if options.MaxGroupCommitSize < 1 then invalidArg "options" "Expected a positive group commit size."
        CursorPool.Validate options.Cursors

    /// Restore a standalone backup into an empty directory. Open it normally afterwards.
    let restoreAsync (schema: Schema) source destination =
        let _, tables = schema.Freeze(false)
        Task.Run(fun () ->
            let saved = Archive.read tables source CancellationToken.None
            if saved.Info.SourceClusterId.IsSome then
                Wal.invalid "Use Cluster.restoreAsync to retain committed requests."
            Archive.publish source destination CancellationToken.None (fun stage ->
                let _, log = Checkpoint.publish stage tables saved.Info.Position saved.Root.Rows ignore
                log.Dispose()
                saved.Info))

    let openMemoryWithOptions (options: DatabaseOptions) (schema: Schema) : IDatabase =
        validate options
        let owner, tables = schema.Freeze(true)
        Database(owner, tables, options, None, State.empty)

    /// Open an empty database. Capacity counts pending writes, excluding the running callback.
    let openMemoryWithCapacity capacity schema =
        openMemoryWithOptions { DatabaseOptions.Default with QueueCapacity = capacity } schema

    /// Open an empty database with room for 1024 pending writes.
    let openMemory schema = openMemoryWithCapacity DatabaseOptions.Default.QueueCapacity schema

    let internal openConfigured observe (options: DatabaseOptions) (schema: Schema) directory =
        validate options
        if options.CheckpointWalBytes |> Option.exists (fun size -> size <= 0L) then
            invalidArg "options" "Expected a positive WAL threshold."
        if options.CheckpointInterval |> Option.exists (fun span -> span.TotalMilliseconds < 1. || span.TotalMilliseconds > 4294967294.) then
            invalidArg "options" "Checkpoint interval must be between 1 and 4294967294 milliseconds."
        let owner, tables = schema.Freeze(false)
        Task.Run(fun () ->
            let store, rows = Store.Open(directory, tables, observe)
            try
                let root = State.rebuild tables rows
                Database(owner, tables, options, Some store, root) :> IDatabase
            with _ ->
                store.Close()
                reraise ())

    let internal openWith observe capacity schema directory =
        openConfigured observe { DatabaseOptions.Default with QueueCapacity = capacity } schema directory

    /// Open a persistent database with a bounded queue and automatic checkpoint policy.
    let openAsyncWithOptions options schema directory = openConfigured ignore options schema directory

    /// Open an exclusive directory, verifying the schema and replaying durable changes.
    let openAsyncWithCapacity capacity schema directory = openWith ignore capacity schema directory

    /// Open or initialize a durable database. Memory tables always start empty.
    let openAsync schema directory = openAsyncWithOptions DatabaseOptions.Default schema directory
