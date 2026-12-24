module Squid.Reservations.Rpc

open System
open System.Net
open System.Net.Http
open System.Net.Http.Json
open System.Net.Http.Headers
open System.Security.Cryptography
open System.Text
open System.Text.Json
open System.Threading
open System.Threading.Tasks
open Microsoft.AspNetCore.Builder
open Microsoft.AspNetCore.Http
open Squid
open Squid.Cluster

type Request = { Operation: string; Id: Guid; Sequence: int64; Payload: byte[] }
type Response = { Code: string; Payload: byte[]; Hint: int; Reason: string }
type MembershipResponse = { DatabaseId: string; Version: int64; Position: int64; Members: string[] }

/// Application credentials are intentionally independent of the Raft peer certificates.
type Access(reader: string, writer: string) =
    let digest (value: string) = value |> Encoding.UTF8.GetBytes |> SHA256.HashData
    do
        if [reader; writer] |> List.exists (fun s -> String.IsNullOrWhiteSpace s || s.Length < 32) ||
           reader = writer then invalidArg "credentials" "Set two distinct random SQUID_READ_TOKEN and SQUID_WRITE_TOKEN values (at least 32 characters)."
    let readKey, writeKey = digest ("Bearer " + reader), digest ("Bearer " + writer)
    member _.Protect(context: HttpContext, operation: string, write: bool, action: unit -> Task<IResult>) = task {
        let incoming = digest (string context.Request.Headers.Authorization)
        let role =
            if CryptographicOperations.FixedTimeEquals(incoming, writeKey) then "writer"
            elif CryptographicOperations.FixedTimeEquals(incoming, readKey) then "reader"
            else "anonymous"
        let decision =
            if role = "anonymous" then 401
            elif role = "reader" && write then 403
            else 200
        // Log only fixed operation names, never credentials, commands or response bodies.
        printfn "audit utc=%O trace=%s role=%s operation=%s access=%d" DateTimeOffset.UtcNow context.TraceIdentifier role operation decision
        if decision <> 200 then return Results.StatusCode decision
        else return! action ()
    }

/// Process liveness, local observations and a strong leader probe are independent.
let mapHealth (app: WebApplication) (access: Access) (node: ClusterNode<'C,'R>) =
    let route path op action =
        app.MapGet(path, Func<HttpContext,Task<IResult>>(fun context ->
            context.Response.Headers.CacheControl <- "no-store"
            access.Protect(context,op,false,action))) |> ignore
    route "/health/live" "live" (fun () -> Task.FromResult(Results.Ok()))
    route "/health/local" "local" (fun () ->
        let s = node.LocalStatus
        Task.FromResult(Results.Ok {| running = s.IsRunning; role = string s.Role
                                      committed = s.CommittedIndex; applied = s.AppliedIndex; lag = s.ApplyLag
                                      pending = s.PendingRequests; rejected = s.QueueRejections
                                      timeouts = s.QueueTimeouts; noQuorum = s.NoQuorumFailures
                                      unknown = s.UnknownOutcomes |}))
    route "/health/ready" "ready" (fun () -> task {
        let! ready = node.CheckReadinessAsync()
        return if Result.isOk ready then Results.Ok() else Results.StatusCode 503
    })

/// Only the leader can return the committed membership. API addresses are never supplied by peers.
let mapMembership (app: WebApplication) (access: Access) (node: ClusterNode<'C,'R>) =
    app.MapGet("/membership", Func<HttpContext,Task<IResult>>(fun context ->
        context.Response.Headers.CacheControl <- "no-store"
        access.Protect(context, "membership", false, fun () -> task {
            let! result = node.GetMembershipAsync()
            match result with
            | Error _ -> return Results.StatusCode 503
            | Ok config ->
                return Results.Json({ DatabaseId = config.DatabaseId; Version = config.Version
                                      Position = config.Position; Members = config.Members |> List.map string |> List.toArray })
        }))) |> ignore

let private status code = { Code = code; Payload = [||]; Hint = -1; Reason = "" }

let private encode (members: IPEndPoint list) (codec: Codec<'R>) = function
    | Ok ClientResponse.Done -> status "done"
    | Ok ClientResponse.Missing -> status "missing"
    | Ok (ClientResponse.Value value) ->
        try { status "value" with Payload = codec.Encode value }
        with _ -> status "committed_reply_error"
    | Ok (ClientResponse.Status s) -> { status "status" with Payload = JsonSerializer.SerializeToUtf8Bytes s }
    | Error (NotLeader hint) ->
        let i = hint |> Option.bind (fun ep -> List.tryFindIndex (fun member' -> ep.Equals member') members)
        { status "not_leader" with Hint = defaultArg i -1 }
    | Error (Rejected reason) -> { status "rejected" with Reason = reason }
    | Error e ->
        match e with
        | QueueFull -> status "full"
        | QueueTimeout -> status "timeout"
        | NoQuorum -> status "no_quorum"
        | RequestConflict -> status "conflict"
        | OutcomeUnknown -> status "unknown"
        | CommittedReplyError _ -> status "committed_reply_error"
        | SessionExpired -> status "expired"
        | SessionSealed -> status "sealed"
        | UnknownSession -> status "unknown_session"
        | AlreadyAcknowledged -> status "acknowledged"
        | InvalidSequence -> status "invalid_sequence"
        | DeadlineExceeded -> status "deadline"
        | AccessDenied -> status "denied"
        | LocalError _ -> status "local_error"
        | NotLeader _ | Rejected _ -> invalidOp "Already encoded."

let handle (access: Access) members (commands: Commands<'C,'R>) (node: ClusterNode<'C,'R>) (ctx: HttpContext) (request: Request) =
    let id, n = request.Id, request.Sequence
    let key = { SessionId = id; Sequence = n }
    let operation, write =
        match request.Operation with
        | "probe" | "lookup" | "lookup_session" | "status" -> request.Operation, false
        | "open" | "execute" | "execute_session" | "ack" | "expire" -> request.Operation, true
        | _ -> "invalid", true
    access.Protect(ctx, operation, write, fun () -> task {
        let call =
            match operation with
            | "probe" -> Some ClientRequest.Probe
            | "lookup" -> Some (ClientRequest.Lookup id)
            | "lookup_session" -> Some (ClientRequest.LookupSession key)
            | "status" -> Some (ClientRequest.Status id)
            | "open" -> Some (ClientRequest.Open id)
            | "ack" -> Some (ClientRequest.Acknowledge(id,n))
            | "expire" -> Some (ClientRequest.Expire id)
            | "execute" | "execute_session" when not (isNull request.Payload) ->
                match commands.Command.Decode request.Payload with
                | Ok c when commands.Command.Encode c = request.Payload ->
                    if operation = "execute" then Some (ClientRequest.Execute(id,c))
                    else Some (ClientRequest.ExecuteSession(key,c))
                | _ -> None
            | _ -> None
        match call with
        | None -> return Results.BadRequest()
        | Some command ->
            let! result = node.DispatchAsync command
            return Results.Json(encode members commands.Reply result)
    })

let private pack (codec: Codec<'C>) call =
    let make op id n bytes = { Operation = op; Id = id; Sequence = n; Payload = bytes }
    match call with
    | ClientRequest.Probe -> make "probe" Guid.Empty 0L [||]
    | ClientRequest.Execute(id,c) -> make "execute" id 0L (codec.Encode c)
    | ClientRequest.Lookup id -> make "lookup" id 0L [||]
    | ClientRequest.Open id -> make "open" id 0L [||]
    | ClientRequest.Status id -> make "status" id 0L [||]
    | ClientRequest.ExecuteSession(key,c) -> make "execute_session" key.SessionId key.Sequence (codec.Encode c)
    | ClientRequest.LookupSession key -> make "lookup_session" key.SessionId key.Sequence [||]
    | ClientRequest.Acknowledge(id,n) -> make "ack" id n [||]
    | ClientRequest.Expire id -> make "expire" id 0L [||]

let private unpack (members: IPEndPoint list) (codec: Codec<'R>) (response: Response) =
    match response.Code with
    | "done" -> Ok ClientResponse.Done
    | "missing" -> Ok ClientResponse.Missing
    | "value" -> codec.Decode response.Payload |> Result.map ClientResponse.Value |> Result.mapError CommittedReplyError
    | "status" -> Ok(ClientResponse.Status(JsonSerializer.Deserialize<SessionStatus>(response.Payload.AsSpan())))
    | "not_leader" ->
        let hint = if response.Hint < 0 then None else List.tryItem response.Hint members |> Option.map (fun ep -> ep :> EndPoint)
        Error (NotLeader hint)
    | "rejected" -> Error (Rejected response.Reason)
    | "full" -> Error QueueFull
    | "timeout" -> Error QueueTimeout
    | "no_quorum" -> Error NoQuorum
    | "conflict" -> Error RequestConflict
    | "committed_reply_error" -> Error (CommittedReplyError "Cannot decode committed reply")
    | "expired" -> Error SessionExpired
    | "sealed" -> Error SessionSealed
    | "unknown_session" -> Error UnknownSession
    | "acknowledged" -> Error AlreadyAcknowledged
    | "invalid_sequence" -> Error InvalidSequence
    | "deadline" -> Error DeadlineExceeded
    | "denied" -> Error AccessDenied
    | "local_error" -> Error (LocalError (InvalidUsage "Server rejected operation"))
    | _ -> Error OutcomeUnknown

let private post (http: HttpClient) token members command reply (target: Uri) call (ct: CancellationToken) = task {
    if target.Scheme <> "https" && not (target.Scheme = "http" && target.IsLoopback) then
        invalidArg "url" "Use HTTPS outside loopback."
    use request = new HttpRequestMessage(HttpMethod.Post, target)
    request.Headers.Authorization <- AuthenticationHeaderValue("Bearer", token)
    request.Content <- JsonContent.Create(pack command call)
    use! response = http.SendAsync(request, ct)
    match int response.StatusCode with
    | 401 | 403 -> return Error AccessDenied
    | 400 -> return Error (LocalError (InvalidUsage "Malformed request"))
    | 200 ->
        try
            let! body = response.Content.ReadFromJsonAsync<Response>(ct)
            return unpack members reply body
        with :? JsonException -> return Error OutcomeUnknown
    | _ -> return Error OutcomeUnknown
}

let client http token members (url: int -> string) command reply =
    let send ep = post http token members command reply (Uri(url (List.findIndex ((=) ep) members) + "/rpc"))
    ClusterClient(members, command, send)

// A redirect would bypass the application's approved address mapping.
let private direct = new HttpClient(new SocketsHttpHandler(AllowAutoRedirect = false, UseCookies = false, UseProxy = false))

let private api (route: ClientEndpoint) path =
    let scheme = if IPAddress.IsLoopback route.Api.Address then "http" else "https"
    UriBuilder(scheme, route.Api.Address.ToString(), route.Api.Port, path).Uri

let private readMembership token route (ct: CancellationToken) = task {
    try
        use request = new HttpRequestMessage(HttpMethod.Get, api route "/membership")
        request.Headers.Authorization <- AuthenticationHeaderValue("Bearer", token)
        use! response = direct.SendAsync(request, ct)
        match int response.StatusCode with
        | 401 | 403 -> return Error AccessDenied
        | 200 ->
            let! dto = response.Content.ReadFromJsonAsync<MembershipResponse>(ct)
            if isNull (box dto) || isNull dto.Members || dto.Members.Length < 3 || dto.Members.Length > 5 then
                return Error (LocalError (InvalidUsage "Malformed membership response."))
            else
                return Ok ({ DatabaseId = dto.DatabaseId; Version = dto.Version; Position = dto.Position
                             Members = dto.Members |> Array.map IPEndPoint.Parse |> Array.toList } : ClusterMembership)
        | _ -> return Error NoQuorum
    with
    | :? HttpRequestException | :? OperationCanceledException -> return Error NoQuorum
    | :? JsonException | :? FormatException | :? ArgumentException ->
        return Error (LocalError (InvalidUsage "Malformed membership response."))
}

let dynamicClient token initial allowed command reply =
    let fetch routes (ct: CancellationToken) = task {
        use probes = CancellationTokenSource.CreateLinkedTokenSource(ct)
        let pending = ResizeArray(routes |> List.map (fun route -> readMembership token route probes.Token))
        let mutable result = Error NoQuorum
        while pending.Count > 0 && result = Error NoQuorum do
            let! completed = Task.WhenAny(pending)
            pending.Remove completed |> ignore
            let! response = completed
            result <- response
        probes.Cancel()
        return result
    }
    // Numeric hints from the fixed protocol depend on the original member order.
    // Ignore them when the cluster can change; rotate over validated routes instead.
    let send route = post direct token [] command reply (api route "/rpc")
    ClusterClient(initial, allowed, command, send, fetch)
