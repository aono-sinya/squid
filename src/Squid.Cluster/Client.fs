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

type ClusterClient<'C,'R>
    (members: IPEndPoint list, commandCodec: Codec<'C>,
     send: IPEndPoint -> ClientRequest<'C> -> CancellationToken -> Task<Result<ClientResponse<'R>, ClusterError>>,
     ?timeout: TimeSpan, ?retryDelay: TimeSpan) =
    let endpoints = members |> List.distinct |> List.toArray
    let deadline = defaultArg timeout (TimeSpan.FromSeconds 10.)
    let delay = defaultArg retryDelay (TimeSpan.FromMilliseconds 50.)
    let mutable preferred = 0
    do
        Membership.validate members
        for interval in [deadline; delay] do
            if interval.TotalMilliseconds < 1. || interval.TotalMilliseconds > 4294967294. then
                invalidArg "timeout" "Expected a positive timer interval."

    let unexpected = Error (LocalError (InvalidUsage "Unexpected transport response."))
    let done' = function ClientResponse.Done -> Ok () | _ -> unexpected
    let found = function ClientResponse.Missing -> Ok None | ClientResponse.Value x -> Ok(Some x) | _ -> unexpected
    let value = function ClientResponse.Value x -> Ok x | _ -> unexpected

    let route write make project = task {
        use timer = new CancellationTokenSource(deadline)
        let token = timer.Token
        let mutable cursor = Volatile.Read(&preferred)
        let mutable suggested = None
        let mutable result = None
        let mutable unknown = false
        while result.IsNone && not token.IsCancellationRequested do
            // A stale hint can add a probe but never starve the regular rotation.
            let followingHint = suggested.IsSome
            let index = defaultArg suggested cursor
            if not followingHint then cursor <- (cursor + 1) % endpoints.Length
            suggested <- None
            let endpoint = endpoints[index]
            let! response = task {
                use attempt = CancellationTokenSource.CreateLinkedTokenSource(token)
                attempt.CancelAfter(TimeSpan.FromMilliseconds(max 1. (deadline.TotalMilliseconds / float endpoints.Length)))
                let ct = attempt.Token
                try
                    let request = make ()
                    let pending = Task.Run<Result<ClientResponse<'R>, ClusterError>>((fun () -> send endpoint request ct), ct)
                    return! pending.WaitAsync(ct)
                with
                | :? HttpRequestException | :? SocketException | :? IOException
                | :? OperationCanceledException | :? TimeoutException ->
                    return Error (if write then OutcomeUnknown else NoQuorum)
                | ex -> return Error (LocalError (CallbackFailed ex))
            }
            match response with
            | Ok data ->
                Volatile.Write(&preferred, index)
                result <- Some (project endpoint data)
            | Error ((NotLeader _ | NoQuorum | QueueFull | QueueTimeout | OutcomeUnknown | LocalError Closed) as error) ->
                if error = OutcomeUnknown && write then unknown <- true
                suggested <-
                    match error with
                    | NotLeader (Some next) when not followingHint && not (next.Equals endpoint) ->
                        endpoints |> Array.tryFindIndex (fun ep -> ep.Equals next)
                    | _ -> None
                try do! Task.Delay(delay, token)
                with :? OperationCanceledException -> ()
            | Error error ->
                result <- Some (Error (match error with
                                        | LocalError _ | AccessDenied when unknown -> OutcomeUnknown
                                        | _ -> error))
        return defaultArg result (Error (if unknown then OutcomeUnknown else DeadlineExceeded))
    }

    let call write request project = route write (fun () -> request) (fun _ -> project)

    // Capture bytes once. Each attempt receives a fresh decoded value, even if
    // the caller or a transport mutates an array in a command after submission.
    let execute wrap command =
        try
            let payload = commandCodec.Encode command |> Array.copy
            let make () =
                match commandCodec.Decode(Array.copy payload) with
                | Ok copy when commandCodec.Encode copy = payload -> wrap copy
                | _ -> invalidOp "Command codec must round-trip deterministically."
            route true make (fun _ -> value)
        with ex -> Task.FromResult(Error (LocalError (CodecError ex.Message)))

    member _.FindLeaderAsync() =
        route false (fun () -> ClientRequest.Probe) (fun ep response -> done' response |> Result.map (fun () -> ep))
    member _.ExecuteAsync(id, command) = execute (fun c -> ClientRequest.Execute(id, c)) command
    member _.LookupAsync(id) = call false (ClientRequest.Lookup id) found
    member _.OpenSessionAsync(id) = call true (ClientRequest.Open id) done'
    member _.ExecuteSessionAsync(key, command) = execute (fun c -> ClientRequest.ExecuteSession(key, c)) command
    member _.LookupSessionAsync(key) = call false (ClientRequest.LookupSession key) found
    member _.SessionStatusAsync(id) =
        call false (ClientRequest.Status id) (function ClientResponse.Status s -> Ok s | _ -> unexpected)
    member _.AcknowledgeAsync(id, through) = call true (ClientRequest.Acknowledge(id, through)) done'
    member _.ExpireSessionAsync(id) = call true (ClientRequest.Expire id) done'
