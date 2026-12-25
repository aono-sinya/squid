namespace Squid.Cluster

open System
open System.Diagnostics
open System.IO
open System.Net
open System.Security.Cryptography
open System.Threading
open System.Threading.Tasks
open DotNext.Net.Cluster.Consensus.Raft
open DotNext.Net.Cluster.Consensus.Raft.StateMachine
open DotNext.Net.Cluster.Consensus.Raft.Membership
open Squid

type NodeOptions =
    { ClusterId: Guid
      Directory: string
      Members: IPEndPoint list
      Transport: RaftCluster.TcpConfiguration
      Timeout: TimeSpan
      QueueCapacity: int
      Cursors: CursorOptions
      SnapshotEvery: int }

[<RequireQualifiedAccess>]
type NodeRole = Leader | Follower | NoKnownLeader | Stopped

[<RequireQualifiedAccess>]
type ClusterEvent =
    | RoleChanged of NodeRole
    | MemberAdded of address: string
    | MemberRemoved of address: string
    | Stopped of reason: string option

/// Local observations only. They may lag the leader and never establish a quorum.
type LocalNodeStatus =
    { Role: NodeRole
      AppliedIndex: int64
      CommittedIndex: int64
      StopReason: string option
      QueueRejections: int64
      QueueTimeouts: int64
      NoQuorumFailures: int64
      UnknownOutcomes: int64
      ReceiptCount: int
      ResponseBytes: int64
      LegacyReceiptCount: int
      LegacyResponseBytes: int64
      SessionCount: int
      PendingRequests: int
      ActiveCursors: int
      QueueCapacity: int
      TableRows: Map<string, int> }
    member this.IsRunning = this.Role <> NodeRole.Stopped
    /// Locally known committed entries only. An isolated voter can have zero lag.
    member this.ApplyLag = max 0L (this.CommittedIndex - this.AppliedIndex)

type Commands<'Command, 'Reply> =
    { Command: Codec<'Command>
      Reply: Codec<'Reply>
      Handle: ITransaction -> 'Command -> Result<'Reply, string> }

[<RequireQualifiedAccess>]
module Commands =
    /// Versions cover the handler's semantics as well as its serialized inputs and outputs.
    let versioned (name: string) commandVersion replyVersion (commands: Commands<'C,'R>) =
        ArgumentException.ThrowIfNullOrWhiteSpace name
        { commands with
            Command = Codec.versioned (name + ".command") commandVersion commands.Command
            Reply = Codec.versioned (name + ".reply") replyVersion commands.Reply }

type ClusterContract =
    { CommandFormat: string
      ReplyFormat: string
      Tables: Map<string, int * string * string>
      BagTables: Set<string>
      Indexes: Map<string, Map<string, int * string>>
      UniqueIndexes: Map<string, Set<string>> }

[<RequireQualifiedAccess>]
type UpgradeCompatibility =
    | Rolling
    | StopAll of changed: string list

type ClusterError =
    | NotLeader of EndPoint option
    | QueueFull
    | QueueTimeout
    | NoQuorum
    | RequestConflict
    | Rejected of string
    | LocalError of DbError
    | OutcomeUnknown
    | CommittedReplyError of string
    | UnknownSession
    | SessionExpired
    | SessionSealed
    | AlreadyAcknowledged
    | InvalidSequence
    | DeadlineExceeded
    | AccessDenied

type SessionRequest = { SessionId: Guid; Sequence: int64 }

type SessionStatus =
    { AcknowledgedThrough: int64
      LastSequence: int64
      IsExpired: bool
      IsSealed: bool }

type internal RequestKey = Legacy of Guid | Sequenced of SessionRequest

module internal Requests =
    let find (state: Applied) = function
        | Legacy id -> Ok(state.Receipts.TryFind id)
        | Sequenced request ->
            let n = request.Sequence
            match state.Sessions.TryFind request.SessionId with
            | None -> Error UnknownSession
            | Some s when s.Expired -> Error SessionExpired
            | Some _ when n <= 0L -> Error InvalidSequence
            | Some s when n <= s.Through -> Error AlreadyAcknowledged
            | Some s when n <= s.Last -> Ok(Some s.Pending[n])
            | Some s when s.Sealed -> Error SessionSealed
            | Some s when n - 1L <> s.Last -> Error InvalidSequence
            | _ -> Ok None

[<RequireQualifiedAccess>]
type BackupRequest = Accepted | Rejected | Conflict | NotRecorded | Acknowledged | Expired

/// Progress is reported for complete replicas in staging, before atomic publication.
type RestoreOptions =
    { CancellationToken: CancellationToken
      ReplicasWritten: IProgress<int> option }
    static member Default = { CancellationToken = CancellationToken.None; ReplicasWritten = None }

type ClusterNode<'Command, 'Reply> internal
    (options: NodeOptions, commands: Commands<'Command, 'Reply>, owner, tables, identity,
     membership: MemberStore, databaseId: string,
     raft: RaftCluster, wal: WriteAheadLog, machine: Machine, lease: FileStream) =
    let gate = new SemaphoreSlim(1, 1)
    let lifetime = new CancellationTokenSource()
    let cursors = CursorPool(owner, tables, options.Cursors)
    let admission = obj()
    let mutable admitted = 0
    let mutable finalIndex = None
    let mutable stopReason = None
    let mutable rejections = 0L
    let mutable timeouts = 0L
    let mutable quorumFailures = 0L
    let mutable unknown = 0L
    let events = SystemHub<ClusterEvent>()
    let sourceDirectory = Path.GetDirectoryName lease.Name
    let clusterId = options.ClusterId
    let local = Membership.endpoint options.Transport.PublicEndPoint

    let leader () = Option.ofObj raft.Leader |> Option.map (fun member' -> member'.EndPoint)

    do
        raft.add_LeaderChanged(Action<_,_>(fun _ elected ->
            if not lifetime.IsCancellationRequested then
                let role =
                    if isNull elected then NodeRole.NoKnownLeader
                    elif elected.IsRemote then NodeRole.Follower
                    else NodeRole.Leader
                events.Publish(ClusterEvent.RoleChanged role)))
        raft.add_MemberAdded(Action<_,_>(fun _ e ->
            if not lifetime.IsCancellationRequested then
                events.Publish(ClusterEvent.MemberAdded(string e.PeerAddress))))
        raft.add_MemberRemoved(Action<_,_>(fun _ e ->
            // Raft also tears down its peer list during local shutdown.
            if not lifetime.IsCancellationRequested then
                events.Publish(ClusterEvent.MemberRemoved(string e.PeerAddress))))

    let barrier ticket token = task {
        let started = Metrics.start Metrics.barrier
        try do! raft.ApplyReadBarrierAsync(ticket, ReadBarrierType.Strong, token)
        finally Metrics.finish Metrics.barrier started
    }

    let waitForApply index token = task {
        let started = Metrics.start Metrics.applyWait
        try do! wal.WaitForApplyAsync(index,token)
        finally Metrics.finish Metrics.applyWait started
    }

    let reply receipt =
        // The receipt already proves commitment, even if the application codec is broken.
        try
            if not receipt.Accepted then Error (Rejected (Wal.utf8.GetString receipt.Response))
            else
                commands.Reply.Decode(Array.copy receipt.Response) |> Result.mapError CommittedReplyError
        with ex -> Error (CommittedReplyError ex.Message)

    let enter () =
        lock admission (fun () ->
            if lifetime.IsCancellationRequested then Error (LocalError Closed)
            elif admitted > options.QueueCapacity then Error QueueFull
            else
                admitted <- admitted + 1
                Ok ())

    let runAdmitted (operation: LeadershipTicket -> CancellationToken -> Task<Result<'T, ClusterError>>) = task {
        let started = Stopwatch.GetTimestamp()
        use timeout = CancellationTokenSource.CreateLinkedTokenSource(lifetime.Token)
        timeout.CancelAfter options.Timeout
        let token = timeout.Token
        let mutable waiting = true
        try
            do! gate.WaitAsync(token)
            try
                waiting <- false
                let elapsed = Stopwatch.GetElapsedTime(started)
                Metrics.record Metrics.clusterWait elapsed.TotalMilliseconds
                if lifetime.IsCancellationRequested then return Error (LocalError Closed)
                elif token.IsCancellationRequested || elapsed >= options.Timeout then return Error QueueTimeout
                else
                    let mutable leadership = CancellationToken.None
                    let ticket = raft.GetLeadershipTicket(&leadership)
                    if not ticket.HasValue then return Error (NotLeader (leader ()))
                    else
                        use linked = CancellationTokenSource.CreateLinkedTokenSource(token, leadership)
                        // Resolve earlier proposals before evaluating a new command.
                        do! barrier ticket.Value linked.Token
                        do! waitForApply wal.LastEntryIndex linked.Token
                        linked.Token.ThrowIfCancellationRequested()
                        return! operation ticket.Value linked.Token
            finally gate.Release() |> ignore
        with
        | :? OperationCanceledException when lifetime.IsCancellationRequested -> return Error (LocalError Closed)
        | :? OperationCanceledException when waiting ->
            Metrics.record Metrics.clusterWait (Stopwatch.GetElapsedTime(started).TotalMilliseconds)
            return Error QueueTimeout
        | :? OperationCanceledException -> return Error NoQuorum
        | :? NotLeaderException -> return Error (NotLeader (leader ()))
        | :? TimeoutException -> return Error NoQuorum
    }

    let run (operation: LeadershipTicket -> CancellationToken -> Task<Result<'T, ClusterError>>) = task {
        match Session.CheckEntry() with
        | Error error -> return Error (LocalError error)
        | Ok () ->
            match enter () with
            | Error error ->
                if error = QueueFull then
                    Interlocked.Increment(&rejections) |> ignore
                    Metrics.count Metrics.queueFull 1L
                return Error error
            | Ok () ->
                try
                    let! result = runAdmitted operation
                    match result with
                    | Error QueueTimeout ->
                        Interlocked.Increment(&timeouts) |> ignore
                        Metrics.count Metrics.queueTimeout 1L
                    | Error NoQuorum ->
                        Interlocked.Increment(&quorumFailures) |> ignore
                        Metrics.count Metrics.noQuorum 1L
                    | Error OutcomeUnknown ->
                        Interlocked.Increment(&unknown) |> ignore
                        Metrics.count Metrics.outcomeUnknown 1L
                    | _ -> ()
                    return result
                finally lock admission (fun () -> admitted <- admitted - 1)
    }

    let replicate (ticket: LeadershipTicket) (token: CancellationToken) (content: byte[]) = task {
        if token.IsCancellationRequested then return Error NoQuorum
        else
            let entry = BinaryLogEntry(Term = ticket.Term, Content = ReadOnlyMemory<byte>(content))
            try
                let started = Metrics.start Metrics.replication
                try do! raft.ReplicateAsync(entry, token)
                finally Metrics.finish Metrics.replication started
                do! waitForApply wal.LastCommittedEntryIndex token
                return Ok ()
            with _ -> return Error OutcomeUnknown
    }

    let progress token = task {
        let! version, members = membership.ReadAsync token
        let config =
            { DatabaseId = databaseId; Version = version; Members = members
              Position = wal.LastAppliedIndex }
        let live = raft.Members |> Seq.map _.EndPoint |> Membership.sorted
        return { Configuration = config; Address = Membership.endpoint local
                 Ready = raft.Readiness.IsCompletedSuccessfully && live = members && List.contains local members }
    }

    let awaitConfig target (token: CancellationToken) = task {
        let mutable result = None
        while result.IsNone do
            token.ThrowIfCancellationRequested()
            let! report = progress token
            if report.Ready && report.Configuration.Members = target then result <- Some report.Configuration
            else do! Task.Delay(20,token)
        return result.Value
    }

    let invalid message = Error (LocalError (InvalidUsage message))

    let changeMembership (expected: ClusterMembership) (endpoint: IPEndPoint) (joining: MemberProgress option)
                         (confirmations: MemberProgress list) =
        run (fun ticket token -> task {
            let! before = progress token
            let current = before.Configuration
            let members = current.Members
            let adding = joining.IsSome
            let survivors = members |> List.filter ((<>) endpoint)
            let confirmed ep =
                ep = local || confirmations |> List.exists (fun p -> p.Address = ep && Membership.caughtUp expected p)
            let ssl = options.Transport.SslOptions
            if not before.Ready then return Error NoQuorum
            elif not (Membership.valid endpoint) || expected.DatabaseId <> databaseId then
                return invalid "Invalid endpoint or database identity."
            elif not (Membership.same expected current) || expected.Position > current.Position then
                return invalid "Stale configuration. Read membership again."
            elif adding = List.contains endpoint members then
                return invalid "The requested change is already reflected in the configuration."
            elif adding && members.Length >= 5 || not adding && members.Length <= 3 then
                return invalid "Membership must stay between three and five voters."
            elif adding && not (IPAddress.IsLoopback endpoint.Address) &&
                 (isNull ssl || isNull ssl.ServerOptions || not ssl.ServerOptions.ClientCertificateRequired ||
                  isNull ssl.ServerOptions.RemoteCertificateValidationCallback) then
                return invalid "Configure mutual peer TLS before admitting non-loopback members."
            elif joining |> Option.exists (fun p -> p.Configuration.DatabaseId <> databaseId ||
                                                    p.Ready || List.contains endpoint p.Configuration.Members) then
                return invalid "Expected an unadmitted receiver for this database."
            elif not adding && (endpoint = local || not (List.forall confirmed survivors)) then
                return invalid "Keep the leader and confirm catch-up of every remaining voter."
            else
                // The operation may commit even if the reply or leadership is lost.
                let target = if adding then endpoint :: members |> List.sortBy string else survivors
                try
                    let! accepted =
                        if adding then raft.AddMemberAsync(endpoint, token)
                        else raft.RemoveMemberAsync(endpoint, token)
                    if not accepted then return Error OutcomeUnknown
                    else
                        do! waitForApply wal.LastEntryIndex token
                        let! _ = awaitConfig target token
                        do! barrier ticket token
                        do! waitForApply wal.LastEntryIndex token
                        let! confirmed = awaitConfig target token
                        return Ok confirmed
                with _ -> return Error OutcomeUnknown
        })

    let modify id change =
        run (fun ticket token -> task {
            let current = machine.Current.Sessions.TryFind id
            let satisfied (s: RequestSession) =
                match change with
                | Open -> true
                | Expire -> s.Expired
                | Acknowledge n -> n <= s.Through
                | Complete _ -> false
            match change, current with
            | _, _ when id = Guid.Empty -> return Error UnknownSession
            | Expire, Some s when s.Expired -> return Ok ()
            | _, Some s when s.Expired -> return Error SessionExpired
            | Open, Some s when s.Sealed -> return Error SessionSealed
            | Acknowledge n, Some s when n < 0L || n > s.Last -> return Error InvalidSequence
            | _, Some s when satisfied s -> return Ok ()
            | Open, None | _, Some _ ->
                let! result = replicate ticket token (LogFormat.sessionEntry identity id change)
                match result with
                | Error error -> return Error error
                | Ok () when machine.Current.Sessions.TryFind id |> Option.exists satisfied -> return Ok ()
                | _ -> return Error OutcomeUnknown
            | _ -> return Error UnknownSession
        })

    let lookup key =
        run (fun _ _ ->
            match Requests.find machine.Current key with
            | Error error -> Error error
            | Ok None -> Ok None
            | Ok (Some receipt) -> reply receipt |> Result.map Some
            |> Task.FromResult)

    let stopNode () = task {
        lifetime.Cancel()
        cursors.Close()
        do! gate.WaitAsync()
        try
            let mutable failure = None
            try do! raft.StopAsync(CancellationToken.None)
            with ex -> failure <- Some ex
            lock admission (fun () -> finalIndex <- Some (wal.LastAppliedIndex,wal.LastCommittedEntryIndex))
            // Close every owner in dependency order before releasing the membership file.
            for resource in [raft :> IAsyncDisposable; wal; machine] do
                try do! resource.DisposeAsync()
                with ex -> if failure.IsNone then failure <- Some ex
            match failure with
            | Some ex ->
                lock admission (fun () -> stopReason <- Some ex.Message)
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(ex).Throw()
            | None -> ()
        finally
            events.Publish(ClusterEvent.RoleChanged NodeRole.Stopped)
            events.Close(ClusterEvent.Stopped stopReason)
            machine.Notifications.Close()
            membership.Dispose()
            lease.Dispose()
            gate.Release() |> ignore
    }

    let close = lazy (stopNode ())

    /// Number of locally retained responses, including business rejections.
    member _.AppliedRequestCount = machine.Current.ReceiptCount

    /// Routing hint only. Use ReadAsync for a quorum-confirmed read.
    member _.Leader = if lifetime.IsCancellationRequested then None else leader ()
    member _.IsLeader =
        let mutable token = CancellationToken.None
        not lifetime.IsCancellationRequested && raft.GetLeadershipTicket(&token).HasValue

    /// Does not contact peers. Use ReadAsync for business decisions.
    member this.LocalStatus =
        let role, (position, committed), pending, reason =
            lock admission (fun () ->
                let role =
                    if lifetime.IsCancellationRequested then NodeRole.Stopped
                    elif this.IsLeader then NodeRole.Leader
                    elif (leader ()).IsSome then NodeRole.Follower
                    else NodeRole.NoKnownLeader
                let indexes = Option.defaultWith (fun () -> wal.LastAppliedIndex,wal.LastCommittedEntryIndex) finalIndex
                role, indexes, max 0 (admitted - 1), stopReason)
        let applied = machine.Current
        { Role = role; AppliedIndex = position; PendingRequests = pending
          CommittedIndex = committed; StopReason = reason
          QueueRejections = Interlocked.Read(&rejections); QueueTimeouts = Interlocked.Read(&timeouts)
          NoQuorumFailures = Interlocked.Read(&quorumFailures); UnknownOutcomes = Interlocked.Read(&unknown)
          ActiveCursors = cursors.Count
          QueueCapacity = options.QueueCapacity
          ReceiptCount = applied.ReceiptCount; ResponseBytes = applied.ResponseBytes
          LegacyReceiptCount = applied.LegacyCount; LegacyResponseBytes = applied.LegacyBytes
          SessionCount = applied.Sessions.Count
          TableRows = tables |> Map.map (fun name _ -> (State.rowsFor applied.Root.Rows name).Count) }

    /// Local state only, also available on a joining receiver.
    member _.GetMemberProgressAsync() = task {
        match Session.CheckEntry() with
        | Error e -> return Error (LocalError e)
        | Ok () when lifetime.IsCancellationRequested -> return Error (LocalError Closed)
        | Ok () ->
            try
                let! report = progress lifetime.Token
                return Ok report
            with
            | :? OperationCanceledException | :? ObjectDisposedException -> return Error (LocalError Closed)
    }

    /// Only a leader behind a strong majority barrier supplies a change precondition.
    member _.GetMembershipAsync() =
        run (fun _ token -> task {
            let! p = progress token
            return if p.Ready then Ok p.Configuration else Error NoQuorum
        })

    /// Tests current admission and strong quorum readiness, without executing a command.
    member this.CheckReadinessAsync() = task {
        let! result = this.GetMembershipAsync()
        return Result.map ignore result
    }

    /// Local role and membership notifications are hints. Refresh after a gap.
    member _.SubscribeSystem(?capacity: int) =
        if lifetime.IsCancellationRequested then Error Closed
        else events.Subscribe capacity

    member this.WaitForCatchUpAsync(expected: ClusterMembership) = task {
        use timeout = CancellationTokenSource.CreateLinkedTokenSource(lifetime.Token)
        timeout.CancelAfter options.Timeout
        try
            let mutable result = None
            while result.IsNone do
                let! report = this.GetMemberProgressAsync()
                match report with
                | Error e -> result <- Some (Error e)
                | Ok p when expected.DatabaseId <> databaseId || not (List.contains local expected.Members) ||
                            p.Configuration.Version > expected.Version ->
                    result <- Some (invalid "Wrong database, member or configuration version.")
                | Ok p when Membership.caughtUp expected p -> result <- Some (Ok p)
                | _ -> do! Task.Delay(20,timeout.Token)
            return result.Value
        with :? OperationCanceledException ->
            return Error (if lifetime.IsCancellationRequested then LocalError Closed else DeadlineExceeded)
    }

    member _.AddMemberAsync(expected, candidate: MemberProgress) =
        changeMembership expected candidate.Address (Some candidate) []

    member _.RemoveMemberAsync(expected, endpoint, confirmations) =
        changeMembership expected endpoint None confirmations

    /// Local committed changes, on leaders and followers. Refresh via ReadAsync on a gap.
    member _.Subscribe(table: Table<'K,'R>, ?capacity: int) =
        if lifetime.IsCancellationRequested then Error Closed
        else machine.Notifications.Subscribe(owner, table, capacity)

    /// Run a synchronous read only after a majority barrier and local application.
    member _.ReadAsync(callback: IReadView -> 'T) =
        run (fun _ _ ->
            let session = Session(owner, tables, machine.Current.Root)
            session.Run(fun () -> callback session.ReadView)
            |> Result.map (fun (value, _, _) -> value)
            |> Result.mapError LocalError
            |> Task.FromResult)

    /// Only opening the cursor requires a quorum. Pages read the pinned local version.
    member _.OpenCursorAsync(table, bounds) =
        run (fun _ _ ->
            cursors.Open(machine.Current.Root, table, bounds)
            |> Result.mapError LocalError |> Task.FromResult)

    member _.OpenIndexCursorAsync(index, bounds) =
        run (fun _ _ ->
            cursors.OpenIndex(machine.Current.Root, index, bounds)
            |> Result.mapError LocalError |> Task.FromResult)

    /// Capture a quorum-confirmed immutable state. No disk output under the command gate.
    member _.BackupAsync(directory: string, ?options: BackupOptions) = task {
        let settings = defaultArg options BackupOptions.Default
        settings.CancellationToken.ThrowIfCancellationRequested()
        let! captured = run (fun _ token ->
            let current = machine.Current
            let snapshot : Archive.Snapshot =
                { Root = current.Root; Receipts = current.Receipts; Sessions = current.Sessions
                  Cluster = Some(clusterId, commands.Command.FormatId, commands.Reply.FormatId)
                  Position = wal.LastAppliedIndex; Utc = DateTimeOffset.UtcNow
                  Started = Stopwatch.GetTimestamp() }
            token.ThrowIfCancellationRequested()
            Task.FromResult(Ok snapshot))
        match captured with
        | Error error -> return Error error
        | Ok snapshot ->
            let! result = Archive.export sourceDirectory tables snapshot directory settings
            return Result.mapError LocalError result
    }

    member _.OpenSessionAsync(sessionId: Guid) = modify sessionId Open
    member _.AcknowledgeAsync(sessionId: Guid, through: int64) = modify sessionId (Acknowledge through)
    member _.ExpireSessionAsync(sessionId: Guid) = modify sessionId Expire
    member _.LookupAsync(requestId: Guid) = lookup (Legacy requestId)
    member _.LookupSessionAsync(request: SessionRequest) = lookup (Sequenced request)

    member _.SessionStatusAsync(sessionId: Guid) =
        run (fun _ _ ->
            match machine.Current.Sessions.TryFind sessionId with
            | None -> Error UnknownSession
            | Some s -> Ok { AcknowledgedThrough = s.Through; LastSequence = s.Last
                             IsExpired = s.Expired; IsSealed = s.Sealed }
            |> Task.FromResult)

    /// Reuse the same ID and command on retry, including after OutcomeUnknown.
    member this.ExecuteAsync(requestId: Guid, command: 'Command) = this.Execute(Legacy requestId, command)
    member this.ExecuteSessionAsync(request: SessionRequest, command: 'Command) = this.Execute(Sequenced request, command)

    /// Read on the leader, send outside the Raft gate, then replicate the application's
    /// acknowledgement command using the event ID as its retry-safe request ID.
    member this.DispatchOutboxAsync(outbox: Outbox<'T>, limit: int,
                                    send: OutboxMessage<'T> -> CancellationToken -> Task<unit>,
                                    acknowledge: int64 -> Guid -> 'Command,
                                    ?cancellationToken: CancellationToken) =
        let read () = this.ReadAsync(fun view -> outbox.Pending(view, limit))
        let ack (m: OutboxMessage<'T>) = task {
            let! result = this.ExecuteAsync(m.EventId, acknowledge m.Position m.EventId)
            return Result.map ignore result
        }
        OutboxDelivery.dispatch (defaultArg cancellationToken CancellationToken.None) read send ack

    member private _.Execute(key, command: 'Command) =
        run (fun ticket token -> task {
            try
                let payload = commands.Command.Encode command |> Array.copy
                let digest = SHA256.HashData payload
                let current = machine.Current
                match Requests.find current key with
                | Error error -> return Error error
                | Ok (Some receipt) when receipt.Digest <> digest -> return Error RequestConflict
                | Ok (Some receipt) -> return reply receipt
                | Ok None ->
                    match commands.Command.Decode payload with
                    | Error message -> return Error (LocalError (CodecError message))
                    | Ok request ->
                        let session = Session(owner, tables, current.Root)
                        let started = Metrics.start Metrics.clusterCallback
                        let decision = session.RunTransaction(fun tx -> commands.Handle tx request)
                        Metrics.finish Metrics.clusterCallback started
                        match decision with
                        | Error error -> return Error (LocalError error)
                        | Ok (result, changes, _) ->
                            let accepted, response, changes =
                                match result with
                                | Ok value -> true, commands.Reply.Encode value, changes
                                | Error reason -> false, Wal.utf8.GetBytes reason, Map.empty
                            let receipt = { Digest = digest; Accepted = accepted; Response = response }
                            let content =
                                match key with
                                | Legacy id -> LogFormat.entry identity id receipt changes
                                | Sequenced r ->
                                    LogFormat.sessionEntry identity r.SessionId (Complete(r.Sequence, receipt, changes))
                            let! result = replicate ticket token content
                            match result, Requests.find machine.Current key with
                            | Error error, _ -> return Error error
                            | Ok (), Ok (Some stored) when stored.Digest = digest -> return reply stored
                            | _ -> return Error OutcomeUnknown
            with
            | :? OperationCanceledException -> return Error NoQuorum
            | ex -> return Error (LocalError (CodecError ex.Message))
        })

    interface IAsyncDisposable with
        member _.DisposeAsync() =
            match Session.CheckEntry() with
            | Ok () -> ValueTask(close.Value :> Task)
            | Error error -> ValueTask.FromException(InvalidOperationException(string error))

[<RequireQualifiedAccess>]
module Cluster =
    /// Members seed the initial configuration. Each node then uses its own persisted membership.
    let options clusterId directory local members =
        { ClusterId = clusterId; Directory = directory; Members = members
          Transport = RaftCluster.TcpConfiguration(local)
          Timeout = TimeSpan.FromSeconds 4.; QueueCapacity = 1024; SnapshotEvery = 256
          Cursors = CursorOptions.Default }

    let private definitions (schema: Schema) (commands: Commands<'C,'R>) =
        ArgumentException.ThrowIfNullOrWhiteSpace(commands.Command.FormatId)
        ArgumentException.ThrowIfNullOrWhiteSpace(commands.Reply.FormatId)
        let owner, tables = schema.Freeze(false)
        if tables |> Map.exists (fun _ table -> not table.Online.IsEmpty) then
            invalidArg "schema" "Online indexes are supported only by standalone databases."
        if Map.exists (fun _ table -> table.Storage <> Durable) tables then
            invalidArg "schema" "A replicated schema may contain only Durable tables."
        owner, tables

    let contract schema (commands: Commands<'C,'R>) =
        let _, tables = definitions schema commands
        { CommandFormat = commands.Command.FormatId
          ReplyFormat = commands.Reply.FormatId
          Tables = tables |> Map.map (fun _ t -> t.Version, t.KeyFormat, t.RowFormat)
          BagTables = tables |> Map.filter (fun _ t -> t.IsBag) |> Map.keys |> Set.ofSeq
          Indexes = tables |> Map.map (fun _ t -> t.IndexContracts)
          UniqueIndexes = tables |> Map.map (fun _ t -> t.UniqueIndexes) }

    /// Compare the declared application contracts before deploying any member.
    let compareContracts (before: ClusterContract) (after: ClusterContract) =
        let changes =
            [ if before.Tables <> after.Tables || before.BagTables <> after.BagTables then "tables"
              if before.Indexes <> after.Indexes || before.UniqueIndexes <> after.UniqueIndexes then "indexes"
              if before.CommandFormat <> after.CommandFormat then "command"
              if before.ReplyFormat <> after.ReplyFormat then "reply" ]
        if changes.IsEmpty then UpgradeCompatibility.Rolling else UpgradeCompatibility.StopAll changes

    let private plan revision source oldCommands target newCommands convert =
        let before = contract source oldCommands
        let after = contract target newCommands
        let migration : ResponseMigration =
            { Before = before.CommandFormat, before.ReplyFormat
              After = after.CommandFormat, after.ReplyFormat
              Convert = convert }
        MigrationPlan(source, target, revision, Some migration)

    /// Preserve reply bytes only when both declared formats agree and both readers accept them.
    let migrationPlan revision source (oldCommands: Commands<'C,'R>) target (newCommands: Commands<'D,'S>) =
        let validate bytes =
            match oldCommands.Reply.Decode(Array.copy bytes), newCommands.Reply.Decode(Array.copy bytes) with
            | Ok _, Ok _ -> bytes
            | Error reason, _ | _, Error reason -> Wal.invalid reason
        let convert =
            if oldCommands.Reply.FormatId = newCommands.Reply.FormatId then Some validate
            else None
        plan revision source oldCommands target newCommands convert

    /// Success replies can be converted. Rejections, request digests and acknowledgement
    /// positions are preserved. There is no original command payload to re-encode.
    let migrationWithReplies revision source (oldCommands: Commands<'C,'R>) target
                             (newCommands: Commands<'D,'S>) (convert: 'R -> 'S) =
        let migrate bytes =
            match oldCommands.Reply.Decode bytes with
            | Error reason -> Wal.invalid reason
            | Ok value ->
                let encoded = convert value |> newCommands.Reply.Encode |> Array.copy
                match newCommands.Reply.Decode(Array.copy encoded) with
                | Error reason -> Wal.invalid reason
                | Ok _ -> encoded
        plan revision source oldCommands target newCommands (Some migrate)

    let private identify (clusterId: Guid) (legacy: IPEndPoint list) tables (commands: Commands<'C,'R>) =
        if clusterId = Guid.Empty then invalidArg "options" "Expected a cluster ID."
        Wal.bytes (fun w ->
            w.Write(if legacy.IsEmpty then "SQRAFT2"B else "SQRAFT1"B)
            w.Write(clusterId.ToByteArray())
            // Legacy logs retain their founding digest. New identities never include addresses.
            for endpoint in List.sortBy string legacy do w.Write(endpoint.ToString())
            w.Write commands.Command.FormatId
            w.Write commands.Reply.FormatId
            w.Write(Checkpoint.schemaBytes tables))
        |> SHA256.HashData

    let private readBackup tables (commands: Commands<'C,'R>) source token =
        let saved = Archive.read tables source token
        match saved.Formats with
        | Some formats when formats <> (commands.Command.FormatId, commands.Reply.FormatId) ->
            Wal.invalid "Incompatible command or reply format."
        | _ -> ()
        let responses = seq {
            yield! saved.Receipts.Values
            for s in saved.Sessions.Values do yield! s.Pending.Values
        }
        for receipt in responses do
            token.ThrowIfCancellationRequested()
            if receipt.Accepted then
                match commands.Reply.Decode(Array.copy receipt.Response) with
                | Error message -> Wal.invalid $"Cannot decode stored reply: {message}"
                | Ok _ -> ()
        saved

    /// Compare a client journal against a verified backup without invoking the handler.
    let checkRequestsAsync schema commands source (requests: seq<Guid * 'C>) =
        let _, tables = definitions schema commands
        Task.Run(fun () ->
            let saved = readBackup tables commands source CancellationToken.None
            requests |> Seq.fold (fun statuses (id, command) ->
                if Map.containsKey id statuses then invalidArg "requests" "Supply one command per request ID."
                let status =
                    match saved.Receipts.TryFind id with
                    | None -> BackupRequest.NotRecorded
                    | Some receipt when receipt.Digest <> SHA256.HashData(commands.Command.Encode command) ->
                        BackupRequest.Conflict
                    | Some receipt when receipt.Accepted -> BackupRequest.Accepted
                    | Some _ -> BackupRequest.Rejected
                Map.add id status statuses) Map.empty)

    let checkSessionRequestsAsync schema commands source (requests: seq<SessionRequest * 'C>) =
        let _, tables = definitions schema commands
        Task.Run(fun () ->
            let saved = readBackup tables commands source CancellationToken.None
            requests |> Seq.fold (fun statuses (key, command) ->
                if key.Sequence <= 0L || Map.containsKey key statuses then
                    invalidArg "requests" "Supply one command per positive sequence."
                let status =
                    match saved.Sessions.TryFind key.SessionId with
                    | Some s when s.Expired -> BackupRequest.Expired
                    | Some s when key.Sequence <= s.Through -> BackupRequest.Acknowledged
                    | Some s when key.Sequence <= s.Last ->
                        let receipt = s.Pending[key.Sequence]
                        if receipt.Digest <> SHA256.HashData(commands.Command.Encode command) then BackupRequest.Conflict
                        elif receipt.Accepted then BackupRequest.Accepted
                        else BackupRequest.Rejected
                    | _ -> BackupRequest.NotRecorded
                Map.add key status statuses) Map.empty)

    let private seedDigest seed =
        use file = File.OpenRead seed
        SHA256.HashData file

    /// Offline bootstrap. Numbered directories correspond to the caller's endpoint order.
    let restoreWithOptionsAsync clusterId members schema commands source destination (options: RestoreOptions) =
        Membership.validate members
        if List.length members = 4 then invalidArg "members" "Restore to three or five members."
        let _, tables = definitions schema commands
        let identity = identify clusterId [] tables commands
        let token = options.CancellationToken
        Task.Run((fun () ->
            let saved = readBackup tables commands source token
            if saved.Info.SourceClusterId = Some clusterId then
                Wal.invalid "Restore requires a new cluster ID."
            // Requests beyond the cut may have run on the old cluster. Replay
            // retained replies but require reconciliation and a fresh session to write.
            let sessions = saved.Sessions |> Map.map (fun _ s -> { s with Sealed = true })
            let state = LogFormat.create saved.Root saved.Receipts sessions
            Archive.publish source destination token (fun stage ->
                for i, endpoint in List.indexed members do
                    token.ThrowIfCancellationRequested()
                    let dir = Directory.CreateDirectory(Path.Combine(stage, string i))
                    dir.CreateSubdirectory("state") |> ignore
                    dir.CreateSubdirectory("log") |> ignore
                    let seed = Path.Combine(dir.FullName, "cluster.seed")
                    do
                        use file = new FileStream(seed, FileMode.CreateNew, FileAccess.Write)
                        for bytes in LogFormat.blocks identity state do
                            token.ThrowIfCancellationRequested()
                            file.Write bytes
                        file.Flush(true)
                    let digest = Membership.binding identity identity (seedDigest seed)
                    use storage = new MemberStore(Path.Combine(dir.FullName,"cluster.members"), digest)
                    storage.InitializeAsync(members).GetAwaiter().GetResult()
                    use meta = new FileStream(Path.Combine(dir.FullName, "cluster.meta"), FileMode.CreateNew, FileAccess.Write)
                    Wal.writeSynced meta [| Membership.metadata identity digest endpoint |]
                    options.ReplicasWritten |> Option.iter (fun p -> p.Report(i + 1))
                saved.Info)), token)

    let restoreAsync clusterId members schema commands source destination =
        restoreWithOptionsAsync clusterId members schema commands source destination RestoreOptions.Default

    let internal startWithTiming (timing: (ElectionTimeout * TimeSpan) option) (joining: ClusterMembership option)
                                 (options: NodeOptions) (schema: Schema) (commands: Commands<'C, 'R>) = task {
        CursorPool.Validate options.Cursors
        Membership.validate options.Members
        let members = options.Members |> List.sortBy string
        let local = Membership.endpoint options.Transport.PublicEndPoint
        if not (Membership.valid local) then invalidArg "options" "Invalid local endpoint."
        let validateTransport peers =
            if peers |> List.exists (fun (ep: IPEndPoint) -> not (IPAddress.IsLoopback ep.Address)) then
                let ssl = options.Transport.SslOptions
                if isNull ssl || isNull ssl.ServerOptions || not ssl.ServerOptions.ClientCertificateRequired ||
                   isNull ssl.ServerOptions.RemoteCertificateValidationCallback then
                    invalidArg "options" "Configure mutual peer TLS before using non-loopback members."
        validateTransport (local :: members)
        joining |> Option.iter (fun current ->
            Membership.validate current.Members
            validateTransport current.Members
            if List.contains local current.Members then invalidArg "options" "The endpoint is already a member.")
        if options.SnapshotEvery <= 0 then invalidArg "options" "Specify a positive snapshot interval."
        if options.Timeout.TotalMilliseconds < 1. || options.Timeout.TotalMilliseconds > 4294967294. then
            invalidArg "options" "Timeout must be between 1 and 4294967294 milliseconds."
        if options.QueueCapacity < 0 || options.QueueCapacity = Int32.MaxValue then
            invalidArg "options" "Queue capacity must allow room for one active request."
        let owner, tables = definitions schema commands
        let currentId = identify options.ClusterId [] tables commands
        let legacyId = identify options.ClusterId members tables commands
        let directory = Directory.CreateDirectory options.Directory
        let lease = new FileStream(Path.Combine(directory.FullName, "cluster.lock"), FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.None)
        let mutable resources : IAsyncDisposable list = [lease]
        let configPath = Path.Combine(directory.FullName, "cluster.members")
        let mutable openedStore: MemberStore option = None
        try
            let meta = Path.Combine(directory.FullName, "cluster.meta")
            let seed = Path.Combine(directory.FullName, "cluster.seed")
            let seeded = File.Exists seed
            let seedHash = if seeded then seedDigest seed else Array.empty
            let saved = if File.Exists meta then Some (File.ReadAllBytes meta) else None
            let identity, initialized = Membership.logIdentity currentId legacyId local seedHash saved joining
            let digest = Membership.binding currentId identity seedHash
            let databaseId = Membership.databaseId identity digest
            match saved with
            | Some _ ->
                if initialized && not (File.Exists configPath) then Wal.invalid "Missing persistent membership."
                for name in ["state"; "log"] do
                    if not (Directory.Exists(Path.Combine(directory.FullName, name))) then
                        Wal.invalid $"Missing replica directory: {name}"
            | None ->
                if directory.EnumerateFileSystemInfos() |> Seq.exists (fun item ->
                    item.Name <> "cluster.lock" && not (joining.IsSome && item.Name = "cluster.seed")) then
                    Wal.invalid "Use an empty directory for a new member."
            if not initialized && joining.IsNone &&
               (members.Length = 4 || not (List.contains local members)) then
                invalidArg "options" "Bootstrap requires three or five members including this endpoint."
            if saved.IsNone then
                directory.CreateSubdirectory("state") |> ignore
                directory.CreateSubdirectory("log") |> ignore
            let storage = new MemberStore(configPath, digest)
            openedStore <- Some storage
            if not initialized then
                if not (File.Exists configPath) then
                    do! storage.InitializeAsync(if joining.IsSome then [] else members)
                let! version, initial = storage.ReadAsync CancellationToken.None
                if version <> 0L || initial <> (if joining.IsSome then [] else members) then
                    Wal.invalid "Unexpected bootstrap membership."
                let temp = meta + ".next"
                do
                    use file = new FileStream(temp, FileMode.Create, FileAccess.Write, FileShare.None)
                    Wal.writeSynced file [| Membership.metadata identity digest local |]
                File.Move(temp,meta,true)
            let! _, active = storage.ReadAsync CancellationToken.None
            validateTransport active
            let stateDirectory = DirectoryInfo(Path.Combine(directory.FullName, "state"))
            let machine = new Machine(stateDirectory, identity, tables, options.SnapshotEvery)
            resources <- machine :: resources
            do! machine.RestoreAsync(CancellationToken.None)
            if seeded then machine.Initialize(FileInfo seed)
            let settings = WriteAheadLog.Options(Location = Path.Combine(directory.FullName, "log"))
            let wal = new WriteAheadLog(settings, machine)
            resources <- wal :: resources
            wal.ConfigurationStorage <- storage
            let raft =
                match timing with
                | None -> new RaftCluster(options.Transport, ColdStart = false, AuditTrail = wal, ConfigurationStorage = storage)
                | Some (election, requestTimeout) ->
                    new RaftCluster(options.Transport, ColdStart = false, AuditTrail = wal, ConfigurationStorage = storage,
                                    ElectionTimeoutBoundaries = election, RequestTimeout = requestTimeout)
            resources <- raft :: resources
            do! raft.StartAsync(CancellationToken.None)
            return new ClusterNode<_, _>(options, commands, owner, tables, identity, storage, databaseId, raft, wal, machine, lease)
        with ex ->
            for resource in resources do
                try do! resource.DisposeAsync()
                with _ -> ()
            openedStore |> Option.iter _.Dispose()
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(ex).Throw()
            return Unchecked.defaultof<_>
    }

    let startAsync options schema commands = startWithTiming None None options schema commands

    /// Start a non-voting receiver in a fresh directory. It must be admitted by the leader.
    let startJoiningAsync options schema commands current = startWithTiming None (Some current) options schema commands
