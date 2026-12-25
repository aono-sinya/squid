namespace Squid.Cluster

open System
open System.Collections.Concurrent
open System.Threading.Tasks
open Squid
open PartitionProtocol

/// A trusted transport routes each opaque frame to a leader of the specified
/// group. The application owns authentication, discovery and network timeouts.
type PartitionTransport = Guid -> byte[] -> Task<Result<byte[],ClusterError>>

[<Sealed>]
type PartitionClient<'State,'Command,'Reply> private
    (model: PartitionSchema<'State,'Command,'Reply>,
     resolve: Guid -> (byte[] -> Task<Result<byte[],ClusterError>>) option) =
    let cache = ConcurrentDictionary<string,PartitionPlacement>(StringComparer.Ordinal)
    let invalid reason = Error (PartitionError.InvalidRequest reason)
    let stale = Error PartitionError.StalePlacement

    let bind f (work: Task<Result<'T,PartitionError>>) = task {
        match! work with
        | Ok value -> return! f value
        | Error e -> return Error e
    }

    let send group p op = task {
        try
            match resolve group with
            | None -> return Error (PartitionError.GroupUnavailable group)
            | Some dispatch ->
                let bytes = encode p op |> envelope model.Contract group
                let! result = dispatch bytes
                match result with
                | Error (Rejected "stale") -> return stale
                | Error (Rejected "conflict") | Error RequestConflict -> return Error PartitionError.RequestConflict
                | Error (Rejected "capacity") -> return Error PartitionError.CapacityExceeded
                | Error error -> return Error (PartitionError.GroupError(group,error))
                | Ok output -> return Ok output
        with _ ->
            let error = if query op then DeadlineExceeded else OutcomeUnknown
            return Error (PartitionError.GroupError(group,error))
    }

    let empty tenant = { Tenant = tenant; Owner = Guid.Empty; Version = 0L; Target = Guid.Empty }

    let remember (p: PartitionPlacement) =
        cache.AddOrUpdate(p.Tenant,p,fun _ old ->
            if old.Version > p.Version || (old.Version = p.Version && old.IsMoving) then old
            else p)

    let placement tenant = task {
        if not (validTenant tenant) then return invalid "Specify a tenant of 1..256 UTF-8 bytes."
        else
            let! result = send model.Catalog (empty tenant) Locate
            return result |> Result.bind (fun bytes ->
                if bytes.Length = 0 then Error PartitionError.UnknownTenant
                else
                    match PartitionProtocol.placement.Decode bytes with
                    | Ok p when p.Tenant = tenant -> Ok (remember p)
                    | _ -> Error (PartitionError.CodecError "Invalid placement response."))
    }

    let route tenant execute = task {
        let run (p: PartitionPlacement) =
            if p.IsMoving then Task.FromResult(Error (PartitionError.Moving p))
            else execute p
        let current =
            match cache.TryGetValue tenant with
            | true,p when not p.IsMoving -> Task.FromResult(Ok p)
            | _ -> placement tenant
        let! first = current |> bind run
        match first with
        | Error PartitionError.StalePlacement
        | Error (PartitionError.GroupUnavailable _)
        | Error (PartitionError.GroupError(_, (NotLeader _ | NoQuorum | DeadlineExceeded | LocalError Closed))) ->
            return! placement tenant |> bind run
        | Error (PartitionError.GroupError(_, OutcomeUnknown)) ->
            let! retry = placement tenant |> bind run
            match retry with
            | Ok _ | Error (PartitionError.Rejected _) | Error PartitionError.RequestConflict -> return retry
            | _ -> return first
        | _ -> return first
    }

    let inspect tenant op =
        if not (validTenant tenant) then Task.FromResult(invalid "Invalid tenant.")
        else route tenant (fun p -> send p.Owner p op)

    let freeze (p: PartitionPlacement) =
        if p.Owner = Guid.Empty then Task.FromResult(Ok p)
        else send p.Owner p Freeze |> bind (fun _ -> Task.FromResult(Ok p))

    let beginTransfer (expected: PartitionPlacement) target = task {
        if not (validTenant expected.Tenant) || expected.IsMoving || expected.Owner = target ||
           target = Guid.Empty || expected.Version < 0L || expected.Version = Int64.MaxValue then
            return invalid "Expected a stable placement and a different destination."
        else
            let pending = { expected with Target = target }
            // A typo or an unconfigured destination must not fence a healthy tenant.
            let! ready = send target pending ProbeGroup
            match ready with
            | Error e -> return Error e
            | Ok _ ->
                match! send model.Catalog pending Begin with
                | Ok _ ->
                    remember pending |> ignore
                    return! freeze pending
                | Error PartitionError.StalePlacement ->
                    match! placement expected.Tenant with
                    | Ok p when p = next pending -> return Ok p
                    | _ -> return stale
                | Error e -> return Error e
    }

    // A retired source proves that a quorum already installed the destination.
    // Never construct an empty image for a missing or merely unavailable source.
    let export (p: PartitionPlacement) = task {
        if p.Owner = Guid.Empty then return Ok (Some { Data = None; History = [||] })
        else
            let! result = send p.Owner p Export
            return result |> Result.bind (fun bytes ->
                if bytes.Length = 0 then Ok None
                else
                    try
                        match decode bytes with
                        | expected, Install image when p = expected -> Ok (Some image)
                        | _ -> stale
                    with ex -> Error (PartitionError.CodecError ex.Message))
    }

    let complete (p: PartitionPlacement) =
        if not p.IsMoving then Task.FromResult(Ok p)
        else
            let install image =
                match image with
                | Some snapshot -> send p.Target p (Install snapshot)
                | None -> Task.FromResult(Ok Array.empty)
            let retire _ =
                if p.Owner = Guid.Empty then Task.FromResult(Ok Array.empty)
                else send p.Owner p Retire
            export p
            |> bind install
            |> bind retire
            |> bind (fun _ -> send model.Catalog p Finish)
            |> bind (fun _ -> Task.FromResult(Ok (remember (next p))))

    new (model, localLeader: Guid -> PartitionNode option) =
        PartitionClient(model,fun group ->
            localLeader group |> Option.map (fun node -> node.DispatchAsync))

    static member FromTransport(model, transport: PartitionTransport) =
        PartitionClient<'State,'Command,'Reply>(model,fun group -> Some (transport group))

    member _.GetPlacementAsync(tenant) = placement tenant

    member _.AssignAsync(tenant, group) =
        let initial = { Tenant = tenant; Owner = Guid.Empty; Version = 0L; Target = Guid.Empty }
        beginTransfer initial group |> bind complete

    /// Reserve the next placement and fence the current owner. ResumeAsync
    /// completes the move. Once begun, a move cannot be redirected or undone.
    member _.BeginMoveAsync(expected: PartitionPlacement, target) =
        if expected.Owner = Guid.Empty || expected.Version < 1L then Task.FromResult stale
        else beginTransfer expected target

    member this.MoveAsync(expected, target) =
        this.BeginMoveAsync(expected,target) |> bind complete

    member _.ResumeAsync(tenant) =
        placement tenant |> bind (fun p ->
            if p.IsMoving then freeze p |> bind complete
            else Task.FromResult(Ok p))

    member _.ReadAsync(tenant) = task {
        let! result = inspect tenant ReadState
        return result |> Result.bind (fun bytes ->
            try
                match slot.Decode bytes with
                | Ok s when s.Tenant = tenant -> Ok (Option.map model.DecodeState s.Data)
                | _ -> Error (PartitionError.CodecError "Invalid state response.")
            with ex -> Error (PartitionError.CodecError ex.Message))
    }

    member _.LookupBatchAsync(tenant,id) = task {
        if id = Guid.Empty then return invalid "Empty request ID."
        else
            let! result = inspect tenant (Lookup id)
            return result |> Result.bind (fun bytes ->
                if bytes.Length = 0 then Ok None
                else
                    try model.Decode(readResponse bytes) |> Result.map Some
                    with ex -> Error (PartitionError.CodecError ex.Message))
    }

    member this.LookupAsync(tenant,id) = task {
        match! this.LookupBatchAsync(tenant,id) with
        | Ok (Some [reply]) -> return Ok (Some reply)
        | Ok None -> return Ok None
        | Ok _ -> return invalid "Use LookupBatchAsync for a multi-command request."
        | Error error -> return Error error
    }

    /// An atomic batch cannot cross tenant boundaries, even if two tenants
    /// happen to share a group today. Validate before encoding or routing.
    member _.ExecuteBatchAsync(id: Guid, requests: (string * 'Command) list) = task {
        match requests with
        | [] -> return invalid "Expected a nonempty batch."
        | (tenant,_)::_ when not (validTenant tenant) || id = Guid.Empty ->
            return invalid "Expected a tenant and a nonempty request ID."
        | (tenant,_)::_ when requests |> List.exists (fun (other,_) -> other <> tenant) ->
            return Error PartitionError.CrossPartition
        | (tenant,_)::_ ->
            let encoded =
                try Ok (model.Encode (List.map snd requests))
                with ex -> Error (PartitionError.CodecError ex.Message)
            match encoded with
            | Error e -> return Error e
            | Ok bytes when bytes.LongLength > maxBytes -> return Error PartitionError.CapacityExceeded
            | Ok bytes ->
                let! result = route tenant (fun p -> send p.Owner p (Apply(id,bytes)))
                return result |> Result.bind (fun response ->
                    try
                        match model.Decode(readResponse response) with
                        | Ok replies when replies.Length <> requests.Length ->
                            Error (PartitionError.CodecError "Unexpected reply count.")
                        | decoded -> decoded
                    with ex -> Error (PartitionError.CodecError ex.Message))
    }

    member this.ExecuteAsync(tenant,id,command) = task {
        let! result = this.ExecuteBatchAsync(id,[tenant,command])
        return Result.map List.exactlyOne result
    }
