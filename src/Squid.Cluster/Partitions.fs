namespace Squid.Cluster

open System
open System.Security.Cryptography
open System.Threading.Tasks
open Squid
open PartitionProtocol

/// A replica of one partition group. Only the partition protocol may issue writes.
[<Sealed>]
type PartitionNode internal (groupId: Guid, node: ClusterNode<byte[],byte[]>,
                             dispatch: byte[] -> Task<Result<byte[],ClusterError>>) =
    member _.GroupId = groupId
    member _.IsLeader = node.IsLeader
    member _.LocalStatus = node.LocalStatus
    member _.CheckReadinessAsync() = node.CheckReadinessAsync()
    /// Trusted inter-service traffic only. Frames can contain administrative
    /// placement operations and tenant data. Authenticate callers before dispatch.
    member _.DispatchAsync(frame) = dispatch frame
    interface IAsyncDisposable with
        member _.DisposeAsync() = (node :> IAsyncDisposable).DisposeAsync()

/// One application aggregate per tenant. The pure handler sees only that
/// aggregate. All replicas must use the same catalog and versioned codecs.
[<Sealed>]
type PartitionSchema<'State,'Command,'Reply>
    (catalog: Guid, version: int, state: Codec<'State>, command: Codec<'Command>, reply: Codec<'Reply>,
     handle: string -> 'State option -> 'Command -> Result<'State option * 'Reply,string>) =
    let schema = Schema()
    let directory = schema.DefineSet("placement", Durable, 1, (fun (p: PartitionPlacement) -> p.Tenant), Codec.string, placement)
    let owners = schema.DefineSet("owner", Durable, 1, (fun (s: Slot) -> s.Tenant), Codec.string, slot)
    let receipts = schema.DefineSet("requests", Durable, 1, (fun (t: Ticket) -> t.Tenant,t.Id),
                                    Codec.pair Codec.string Codec.guid, ticket)
    let byTenant = schema.DefineIndex(receipts,"tenant",(fun t -> t.Tenant),Codec.string,1)

    do
        if catalog = Guid.Empty then invalidArg "catalog" "Specify the permanent catalog group ID."
        if version < 1 then invalidArg "version" "Specify a positive handler version."
        for format in [state.FormatId;command.FormatId;reply.FormatId] do
            ArgumentException.ThrowIfNullOrWhiteSpace format

    let format =
        let formats = (Codec.pair state (Codec.pair command reply)).FormatId
        Codec.versioned $"partition-v1/{catalog:N}/{formats}" version Codec.bytes

    let decodeValue (codec: Codec<'T>) (bytes: byte[]) =
        match codec.Decode(Array.copy bytes) with
        | Ok value -> value
        | Error reason -> invalidOp reason

    let ok = Ok Array.empty<byte>
    let stale = Error "stale"

    let manage (tx: ITransaction) (p: PartitionPlacement) operation =
        let current = tx.TryGet(directory,p.Tenant)
        let original = { p with Target = Guid.Empty }
        match operation,current with
        | Begin, Some c when c = p -> ok
        | Begin, None when p.Version = 0L && p.Owner = Guid.Empty ->
            tx.Put(directory,p)
            ok
        | Begin, Some c when c = original && not c.IsMoving ->
            tx.Put(directory,p)
            ok
        | Finish, Some c when c = next p -> ok
        | Finish, Some c when c = p ->
            tx.Put(directory,next p)
            ok
        | _ -> stale

    // The source fence is serialized in the same Raft log as business writes.
    // Never remove the high-water mark, even after removing the rows.
    let transfer (tx: ITransaction) (p: PartitionPlacement) operation =
        let current = tx.TryGet(owners,p.Tenant)
        match operation,current with
        | Freeze, Some s when active p s ->
            tx.Put(owners,{ s with FrozenFor = p.Target })
            ok
        | Freeze, Some s when s.Epoch = p.Version && s.FrozenFor = p.Target -> ok
        | Install _, Some s when active (next p) s -> ok
        | Install image, existing when
            existing |> Option.forall (fun s -> s.Retired && s.Epoch < p.Version + 1L) ->
            let bytes = image.History |> Array.sumBy charge
            if not (fits bytes image.Data) then Error "capacity"
            else
                for item in image.History do tx.Put(receipts,item)
                tx.Put(owners,{ Tenant = p.Tenant; Epoch = p.Version + 1L; FrozenFor = Guid.Empty
                                Retired = false; Data = image.Data; HistoryBytes = bytes })
                ok
        | Retire, Some s when s.Epoch = p.Version && s.FrozenFor = p.Target ->
            if not s.Retired then
                for item in tx.Find(byTenant,p.Tenant) do tx.Delete(receipts,(p.Tenant,item.Id))
                tx.Put(owners,{ s with Data = None; HistoryBytes = 0L; Retired = true })
            ok
        | _ -> stale

    let decide tenant (before: Slot) digest payload =
        let mutable current = before.Data |> Option.map (decodeValue state)
        let results = ResizeArray<byte[]>()
        let mutable rejection = None
        for input in unpack payload do
            if rejection.IsNone then
                match handle tenant current (decodeValue command input) with
                | Error reason -> rejection <- Some reason
                | Ok (updated,result) ->
                    current <- updated
                    results.Add(reply.Encode result |> Array.copy)
        match rejection with
        | Some reason -> before.Data, { Digest = digest; Accepted = false; Response = Wal.utf8.GetBytes reason }
        | None ->
            let encoded = current |> Option.map (state.Encode >> Array.copy)
            encoded, { Digest = digest; Accepted = true; Response = pack (results.ToArray()) }

    let apply (tx: ITransaction) (p: PartitionPlacement) id (payload: byte[]) =
        match tx.TryGet(owners,p.Tenant) with
        | Some s when active p s ->
            let digest = SHA256.HashData payload
            match tx.TryGet(receipts,(p.Tenant,id)) with
            | Some t when t.Result.Digest = digest -> Ok (response t.Result)
            | Some _ -> Error "conflict"
            | None ->
                let data,result = decide p.Tenant s digest payload
                let receipt = { Tenant = p.Tenant; Id = id; Result = result }
                let retained = s.HistoryBytes + charge receipt
                if not (fits retained data) then Error "capacity"
                else
                    tx.Put(receipts,receipt)
                    tx.Put(owners,{ s with Data = data; HistoryBytes = retained })
                    Ok (response result)
        | _ -> stale

    member _.Catalog = catalog
    member internal _.Contract = format.FormatId
    member internal _.DecodeState bytes = decodeValue state bytes
    member internal _.Encode inputs =
        inputs |> List.map (command.Encode >> Array.copy) |> Array.ofList |> pack
    member internal _.Decode(accepted,bytes: byte[]) =
        try
            if accepted then Ok (unpack bytes |> Array.map (decodeValue reply) |> List.ofArray)
            else Error (PartitionError.Rejected (Wal.utf8.GetString bytes))
        with ex -> Error (PartitionError.CodecError ex.Message)

    member internal _.Commands(group: Guid) : Commands<byte[],byte[]> =
        { Command = format
          Reply = Codec.bytes
          Handle = fun tx bytes ->
              let p,op = decode bytes
              match op with
              | Apply(id,payload) when p.Owner = group && not p.IsMoving -> apply tx p id payload
              | _ when not p.IsMoving || p.Owner = p.Target || p.Version = Int64.MaxValue -> stale
              | Begin | Finish when group = catalog -> manage tx p op
              | Freeze | Retire when group = p.Owner -> transfer tx p op
              | Install _ when group = p.Target -> transfer tx p op
              | _ -> stale }

    member private _.Query group (p: PartitionPlacement) op (view: IReadView) =
        let missing = Ok Array.empty<byte>
        let wrong = Error (Rejected "stale")
        match op with
        | ProbeGroup -> missing
        | Locate when group = catalog ->
            match view.TryGet(directory,p.Tenant) with
            | None -> missing
            | Some current -> Ok (placement.Encode current)
        | _ when p.Owner <> group -> wrong
        | _ ->
            match view.TryGet(owners,p.Tenant) with
            | Some s when op = Export && s.Epoch = p.Version && s.FrozenFor = p.Target && p.IsMoving ->
                if s.Retired then missing
                else
                    let history = view.Find(byTenant,p.Tenant)
                    if Array.sumBy charge history <> s.HistoryBytes then
                        Error (LocalError (StorageError "Incomplete transfer history."))
                    else Ok (encode p (Install { Data = s.Data; History = history }))
            | Some s when active p s && not p.IsMoving ->
                match op with
                | ReadState -> Ok (slot.Encode s)
                | Lookup id ->
                    match view.TryGet(receipts,(p.Tenant,id)) with
                    | None -> missing
                    | Some t -> Ok (response t.Result)
                | _ -> wrong
            | _ -> wrong

    member private this.Dispatch group (node: ClusterNode<byte[],byte[]>) frame = task {
        try
            let bytes = unwrap format.FormatId group frame
            let p,op = decode bytes
            let valid =
                validTenant p.Tenant && p.Version >= 0L &&
                (p.Version = 0L) = (p.Owner = Guid.Empty) &&
                match op with
                | Apply(id,payload) -> id <> Guid.Empty && payload.Length > 0 && payload.LongLength <= maxBytes
                | Lookup id -> id <> Guid.Empty
                | _ -> true
            if not valid then return Error (LocalError (CodecError "Invalid partition request."))
            elif query op then
                let! read = node.ReadAsync(this.Query group p op)
                return Result.bind id read
            else
                let key =
                    match op with
                    | Apply(id,payload) -> requestId p id payload
                    | _ -> Guid.NewGuid()
                return! node.ExecuteAsync(key,bytes)
        with ex -> return Error (LocalError (CodecError ex.Message))
    }

    member internal this.StartWithTiming(options: NodeOptions, timing) = task {
        if options.ClusterId = Guid.Empty then invalidArg "options" "Specify a permanent group ID."
        let! node = Cluster.startWithTiming timing None options schema (this.Commands options.ClusterId)
        return new PartitionNode(options.ClusterId,node,this.Dispatch options.ClusterId node)
    }

    member this.StartAsync(options) = this.StartWithTiming(options,None)
