namespace Squid.Cluster

open System
open System.IO
open System.Net
open System.Net.Http
open System.Net.Sockets
open System.Threading
open System.Threading.Tasks
open Squid

/// The application supplies the authenticated transport. Only configured endpoints
/// are eligible for routing, including hints from a former leader.
[<RequireQualifiedAccess>]
type ClientRequest<'C> =
    | Probe
    | Execute of Guid * 'C
    | Lookup of Guid
    | Open of Guid
    | ExecuteSession of SessionRequest * 'C
    | LookupSession of SessionRequest
    | Status of Guid
    | Acknowledge of Guid * int64
    | Expire of Guid

[<RequireQualifiedAccess>]
type ClientResponse<'R> =
    | Done
    | Value of 'R
    | Missing
    | Status of SessionStatus

[<AutoOpen>]
module ClientDispatch =
    type ClusterNode<'C,'R> with
        member node.DispatchAsync(request: ClientRequest<'C>) =
            let map f (operation: Task<Result<'a,ClusterError>>) = task {
                let! result = operation
                return Result.map f result
            }
            let done' = map (fun () -> ClientResponse.Done)
            let found = map (function None -> ClientResponse.Missing | Some x -> ClientResponse.Value x)
            match request with
            | ClientRequest.Probe -> node.ReadAsync(ignore) |> done'
            | ClientRequest.Execute(id, command) -> node.ExecuteAsync(id, command) |> map ClientResponse.Value
            | ClientRequest.Lookup id -> node.LookupAsync id |> found
            | ClientRequest.Open id -> node.OpenSessionAsync id |> done'
            | ClientRequest.ExecuteSession(key, command) -> node.ExecuteSessionAsync(key, command) |> map ClientResponse.Value
            | ClientRequest.LookupSession key -> node.LookupSessionAsync key |> found
            | ClientRequest.Status id -> node.SessionStatusAsync id |> map ClientResponse.Status
            | ClientRequest.Acknowledge(id, n) -> node.AcknowledgeAsync(id, n) |> done'
            | ClientRequest.Expire id -> node.ExpireSessionAsync id |> done'

[<RequireQualifiedAccess>]
type private CallKind = Probe | Read | Write

type ClusterClient<'C,'R> private
    (routing: ClientRouting, commandCodec: Codec<'C>,
     send: ClientEndpoint -> ClientRequest<'C> -> CancellationToken -> Task<Result<ClientResponse<'R>, ClusterError>>,
     timeout: TimeSpan option, retryDelay: TimeSpan option) =
    let deadline = defaultArg timeout (TimeSpan.FromSeconds 10.)
    let delay = defaultArg retryDelay (TimeSpan.FromMilliseconds 50.)
    do
        for interval in [deadline; delay] do
            if interval.TotalMilliseconds < 1. || interval.TotalMilliseconds > 4294967294. then
                invalidArg "timeout" "Expected a positive timer interval."

    let unexpected = Error (LocalError (InvalidUsage "Unexpected transport response."))
    let done' = function ClientResponse.Done -> Ok () | _ -> unexpected
    let found = function ClientResponse.Missing -> Ok None | ClientResponse.Value x -> Ok(Some x) | _ -> unexpected
    let value = function ClientResponse.Value x -> Ok x | _ -> unexpected

    let route kind make project = task {
        let write = kind = CallKind.Write
        use timer = new CancellationTokenSource(deadline)
        let token = timer.Token
        let mutable routes = routing.Current
        let mutable cursor = routes.Preferred
        let mutable tried = 0
        let mutable suggested = None
        let mutable result = None
        let mutable unknown = false
        while result.IsNone && not token.IsCancellationRequested do
            let latest = routing.Current
            if not (obj.ReferenceEquals(latest, routes)) then
                routes <- latest
                cursor <- routes.Preferred
                suggested <- None
                tried <- 0
            let generation = routes
            let endpoints = generation.Endpoints
            // A stale hint can add a probe but never starve the regular rotation.
            let followingHint = suggested.IsSome
            let index = defaultArg suggested cursor
            if not followingHint then
                cursor <- (cursor + 1) % endpoints.Length
                tried <- tried + 1
            suggested <- None
            let endpoint = endpoints[index]
            // Reserve time for discovery and a retry even if every old address stalls.
            let slots = if routing.CanRefresh then endpoints.Length + 2 else endpoints.Length
            let budget = TimeSpan.FromMilliseconds(max 1. (deadline.TotalMilliseconds / float slots))
            let! response = task {
                use attempt = CancellationTokenSource.CreateLinkedTokenSource(token)
                attempt.CancelAfter(budget)
                let ct = attempt.Token
                try
                    let request = make ()
                    let pending = Task.Run<Result<ClientResponse<'R>, ClusterError>>((fun () ->
                        if obj.ReferenceEquals(generation, routing.Current) then send (endpoint.Copy()) request ct
                        else Task.FromResult(Error (NotLeader None))), ct)
                    return! pending.WaitAsync(ct)
                with
                | :? HttpRequestException | :? SocketException | :? IOException
                | :? OperationCanceledException | :? TimeoutException ->
                    return Error (if write then OutcomeUnknown else NoQuorum)
                | ex -> return Error (LocalError (CallbackFailed ex))
            }
            match response with
            | Ok _ when kind = CallKind.Probe && not (obj.ReferenceEquals(generation, routing.Current)) ->
                // A leader probe for a retired generation cannot guide the next call.
                ()
            | Ok data ->
                routes.Preferred <- index
                result <- Some (project endpoint.Raft data)
            | Error ((NotLeader _ | NoQuorum | QueueFull | QueueTimeout | OutcomeUnknown | LocalError Closed) as error) ->
                if error = OutcomeUnknown && write then unknown <- true
                suggested <-
                    match error with
                    | NotLeader (Some (:? IPEndPoint as next)) when not followingHint && next <> endpoint.Raft ->
                        endpoints |> Array.tryFindIndex (fun ep -> ep.Raft = next)
                    | _ -> None
                // A failed rotation can discover a replacement. Never pass an
                // unverified hint to the source, and retain the original deadline.
                if routing.CanRefresh && tried >= endpoints.Length && obj.ReferenceEquals(routes, routing.Current) then
                    tried <- 0
                    use refresh = CancellationTokenSource.CreateLinkedTokenSource(token)
                    refresh.CancelAfter(budget)
                    let! _ = routing.Refresh(refresh.Token)
                    ()
                try do! Task.Delay(delay, token)
                with :? OperationCanceledException -> ()
            | Error error ->
                result <- Some (Error (match error with
                                        | LocalError _ | AccessDenied when unknown -> OutcomeUnknown
                                        | _ -> error))
        return defaultArg result (Error (if unknown then OutcomeUnknown else DeadlineExceeded))
    }

    let call write request project =
        route (if write then CallKind.Write else CallKind.Read) (fun () -> request) (fun _ -> project)

    // Capture bytes once. Each attempt receives a fresh decoded value, even if
    // the caller or a transport mutates an array in a command after submission.
    let execute wrap command =
        try
            let payload = commandCodec.Encode command |> Array.copy
            let make () =
                match commandCodec.Decode(Array.copy payload) with
                | Ok copy when commandCodec.Encode copy = payload -> wrap copy
                | _ -> invalidOp "Command codec must round-trip deterministically."
            route CallKind.Write make (fun _ -> value)
        with ex -> Task.FromResult(Error (LocalError (CodecError ex.Message)))

    /// Fixed list. The original constructor and Raft-address transport remain available.
    new (members: IPEndPoint list, commandCodec: Codec<'C>,
         send: IPEndPoint -> ClientRequest<'C> -> CancellationToken -> Task<Result<ClientResponse<'R>, ClusterError>>,
         ?timeout: TimeSpan, ?retryDelay: TimeSpan) =
        ClusterClient(ClientRouting.Fixed members, commandCodec, (fun route -> send route.Raft), timeout, retryDelay)

    /// Both initial membership and the address mapping must come from trusted configuration.
    new (initial: ClusterMembership, allowed: ClientEndpoint list, commandCodec: Codec<'C>,
         send: ClientEndpoint -> ClientRequest<'C> -> CancellationToken -> Task<Result<ClientResponse<'R>, ClusterError>>,
         fetchMembership: MembershipSource, ?timeout: TimeSpan, ?retryDelay: TimeSpan) =
        ClusterClient(ClientRouting.Dynamic(initial, allowed, fetchMembership), commandCodec, send, timeout, retryDelay)

    /// Last installed routing configuration, not a live quorum read. None for fixed clients.
    member _.CurrentMembership = routing.Membership

    /// Install a trusted, leader-confirmed configuration obtained out of band.
    member _.UpdateMembership(configuration) = routing.Update configuration

    member _.RefreshMembershipAsync() = task {
        use timer = new CancellationTokenSource(deadline)
        return! routing.Refresh(timer.Token)
    }

    /// Returns the Raft identity, even when the application API uses a different port.
    member _.FindLeaderAsync() =
        route CallKind.Probe (fun () -> ClientRequest.Probe)
            (fun ep response -> done' response |> Result.map (fun () -> Membership.endpoint ep))
    member _.ExecuteAsync(id, command) = execute (fun c -> ClientRequest.Execute(id, c)) command
    member _.LookupAsync(id) = call false (ClientRequest.Lookup id) found
    member _.OpenSessionAsync(id) = call true (ClientRequest.Open id) done'
    member _.ExecuteSessionAsync(key, command) = execute (fun c -> ClientRequest.ExecuteSession(key, c)) command
    member _.LookupSessionAsync(key) = call false (ClientRequest.LookupSession key) found
    member _.SessionStatusAsync(id) =
        call false (ClientRequest.Status id) (function ClientResponse.Status s -> Ok s | _ -> unexpected)
    member _.AcknowledgeAsync(id, through) = call true (ClientRequest.Acknowledge(id, through)) done'
    member _.ExpireSessionAsync(id) = call true (ClientRequest.Expire id) done'
