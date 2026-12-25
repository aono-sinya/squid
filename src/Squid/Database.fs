namespace Squid

open System
open System.Threading
open System.Threading.Channels
open System.Threading.Tasks

type private StagedCommit =
    { After: State.Root
      Resolve: bool -> unit }

type internal Database(owner: obj, tables: Map<string, Definition>, options: DatabaseOptions, store: Store option, initialRoot: State.Root) =
    let mutable tables = tables
    let mutable root = initialRoot
    let cursors = CursorPool(owner, tables, options.Cursors)
    let notifications = ChangeHub()
    let events = SystemHub<DatabaseEvent>()
    let mutable durability = store |> Option.map _.Status
    let mutable finalCounts = None
    let diskCache =
        if initialRoot.DiskTables.IsEmpty then None else store |> Option.map _.Cache
    let counts (snapshot: State.Root) =
        tables |> Map.map (fun name _ -> State.count snapshot name)
    let gate = obj()
    let mutable closed = false
    let mutable fault = None
    let mutable readers = 0
    let mutable building : IndexBuild option = None
    let shutdown = new CancellationTokenSource()
    let lifetime = shutdown.Token
    let readersDrained = TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
    let queue =
        Channel.CreateBounded<unit -> unit>(
            BoundedChannelOptions(options.QueueCapacity, SingleReader = true, FullMode = BoundedChannelFullMode.Wait))

    let stop () =
        lock gate (fun () ->
            if not closed then shutdown.Cancel()
            closed <- true
            cursors.Close()
            queue.Writer.TryComplete() |> ignore
            if readers = 0 && building.IsNone then readersDrained.TrySetResult() |> ignore)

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
                let previous = Volatile.Read(&root)
                let next = disk.Checkpoint previous automatic
                lock gate (fun () ->
                    durability <- Some disk.Status
                    Volatile.Write(&root,next))
                DiskTables.release previous.DiskTables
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
        shutdown.Dispose()
        let final = Volatile.Read(&root)
        let last = counts final
        DiskTables.release final.DiskTables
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

    // Start-of-scan and committed row publication share this lock. A staged
    // or aborted write must never enter the builder's change set.
    let publish changes after position =
        lock gate (fun () ->
            building |> Option.iter (fun job -> job.Record changes)
            position |> Option.iter (fun d -> durability <- Some d)
            Volatile.Write(&root, after))

    let stage (disk: Store) before changes after value complete =
        let prepared =
            try
                let frame = disk.Prepare changes
                Ok (frame, State.spill after changes)
            with ex -> Error (StorageError ex.Message)
        match prepared with
        | Error error ->
            // A preparation failure is definite. Earlier writes still need their sync.
            complete (afterFlush (Failed >> Error) (fun () -> Error (Failed error)))
        | Ok (frame, after) ->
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
                let resolveCommit synced =
                    if not synced then complete (Error CommitUnknown)
                    else
                        notifications.Commit(before, changes, fun () -> publish changes after (Some position))
                        complete (Ok value)
                staged.Add { After = after; Resolve = resolveCommit }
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
            | Some disk when writes Durable || writes Disk ->
                if writes Storage.Memory then finish (Error (Failed MixedStorage))
                else stage disk before changes after value complete
            | _ ->
                complete (afterFlush (Failed >> Error) (fun () ->
                    notifications.Commit(before, changes, fun () -> publish changes after None)
                    Ok value))

    // Run in the writer after flushing any group. Hand large deltas back to
    // the builder. The final writer turn touches at most 64 distinct keys.
    let advance (job: IndexBuild) (token: CancellationToken) =
        token.ThrowIfCancellationRequested()
        let current = Volatile.Read(&root)
        let delta = job.Detach current
        if delta.Keys.Count > 64 then Ok (Some delta)
        else
            match job.CatchUp delta with
            | Error error -> Error error
            | Ok () ->
                let next, active = job.Publish(current, tables)
                token.ThrowIfCancellationRequested()
                // Once the manifest switch starts, finish the publication
                // even if the caller cancels. An I/O error stops the DB.
                try
                    store |> Option.iter (fun disk -> disk.PublishIndex active)
                    lock gate (fun () ->
                        tables <- active
                        Volatile.Write(&root, next))
                    Ok None
                with ex -> Error (failStorage ex)

    let build (index: SecondaryIndex<'K,'R,'V>) (cancellation: CancellationToken) = task {
        use linked = CancellationTokenSource.CreateLinkedTokenSource(lifetime, cancellation)
        let token = linked.Token
        let start =
            lock gate (fun () ->
                match Session.CheckEntry() with
                | Error e -> Error e
                | Ok () when closed -> Error Closed
                | Ok () when isNull (box index) || not (obj.ReferenceEquals(owner, index.Table.Owner)) -> Error InvalidTable
                | Ok () ->
                    cancellation.ThrowIfCancellationRequested()
                    let table = index.Table.Name
                    match index.Online with
                    | None -> Error (InvalidUsage "Expected an index declared by DefineOnlineIndex.")
                    | Some _ when tables[table].Indexes.ContainsKey index.Name -> Ok None
                    | Some _ when building.IsSome -> Error Busy
                    | Some projection ->
                        let job = IndexBuild(owner, tables, table, index.Name, projection, token)
                        building <- Some job
                        Ok (Some (job, State.rowsFor (Volatile.Read(&root)).Rows table)))
        match start with
        | Error error -> return Error error
        | Ok None -> return Ok ()
        | Ok (Some (job, rows)) ->
            try
                try
                    let! initial = Task.Run(fun () -> job.Scan rows)
                    let mutable result = initial
                    let mutable finished = false
                    while Result.isOk result && not finished do
                        token.ThrowIfCancellationRequested()
                        let! step = submit Error (fun complete -> complete (afterFlush Error (fun () -> advance job token)))
                        match step with
                        | Error Busy -> do! Task.Delay(1,token)
                        | Error e -> result <- Error e
                        | Ok None -> finished <- true
                        | Ok (Some delta) -> result <- job.CatchUp delta
                    return result
                with :? OperationCanceledException when lifetime.IsCancellationRequested -> return Error Closed
            finally
                lock gate (fun () ->
                    building <- None
                    if closed && readers = 0 then readersDrained.TrySetResult() |> ignore)
    }

    interface IDatabase with
        member _.BuildIndexAsync(index, cancellationToken) =
            build index (defaultArg cancellationToken CancellationToken.None)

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
                            { Root = Volatile.Read(&root); Receipts = Map.empty; Sessions = Map.empty; Cluster = None
                              Position = d.Sequence; Utc = DateTimeOffset.UtcNow
                              Started = Diagnostics.Stopwatch.GetTimestamp() }
                        DiskTables.pin snapshot.Root.DiskTables
                        Ok (disk.Directory, tables, snapshot)
                    | _ -> Error (InvalidUsage "Backup requires a persistent database."))
            match captured with
            | Error error -> Task.FromResult(Error error)
            | Ok (source, tables, snapshot) -> task {
                try return! Archive.export source tables snapshot directory (defaultArg options BackupOptions.Default)
                finally DiskTables.release snapshot.Root.DiskTables
              }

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
              DiskCache = diskCache |> Option.map _.Status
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
                        if closed then None
                        else
                            let snapshot = Volatile.Read(&root)
                            DiskTables.pin snapshot.DiskTables
                            readers <- readers + 1
                            Some (tables,snapshot))
                match accepted with
                | None -> Error Closed
                | Some (definitions,snapshot) ->
                    try
                        let session = Session(owner, definitions, snapshot)
                        session.Run(fun () -> callback session.ReadView) |> Result.map (fun (value, _, _) -> value)
                    finally
                        DiskTables.release snapshot.DiskTables
                        lock gate (fun () ->
                            readers <- readers - 1
                            if closed && readers = 0 && building.IsNone then readersDrained.TrySetResult() |> ignore)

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
        if options.DiskCacheBytes < 0L then invalidArg "options" "Disk cache capacity cannot be negative."
        if options.QueueCapacity < 1 then invalidArg "options" "Expected a positive queue capacity."
        if options.MaxGroupCommitSize < 1 then invalidArg "options" "Expected a positive group commit size."
        CursorPool.Validate options.Cursors

    /// Restore a standalone backup into an empty directory. Open it normally afterwards.
    let restoreAsync (schema: Schema) source destination =
        let _, tables = schema.Freeze(false)
        Task.Run(fun () ->
            Archive.withVerified tables source CancellationToken.None (fun saved ->
                if saved.Info.SourceClusterId.IsSome then
                    Wal.invalid "Use Cluster.restoreAsync to retain committed requests."
                Archive.publish source destination CancellationToken.None (fun stage ->
                    let _, log = Checkpoint.publish stage saved.Tables saved.Info.Position saved.Root ignore
                    log.Dispose()
                    saved.Info)))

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
            let store, recovered, tables = Store.Open(directory, tables, options.DiskCacheBytes, observe)
            try
                let root = { State.rebuild tables recovered.Rows with DiskTables = recovered.DiskTables }
                Database(owner, tables, options, Some store, root) :> IDatabase
            with _ ->
                DiskTables.release recovered.DiskTables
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
