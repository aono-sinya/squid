namespace Squid.Cluster

open System
open System.IO
open System.Security.Cryptography
open Squid

/// Target is empty for a stable placement. During a move Version and Owner
/// still identify the source. Assignment starts at version zero with no owner.
type PartitionPlacement =
    { Tenant: string
      Version: int64
      Owner: Guid
      Target: Guid }
    member p.IsMoving = p.Target <> Guid.Empty

[<RequireQualifiedAccess>]
type PartitionError =
    | InvalidRequest of string
    | CrossPartition
    | UnknownTenant
    | Moving of PartitionPlacement
    | StalePlacement
    | GroupUnavailable of Guid
    | GroupError of group: Guid * error: ClusterError
    | RequestConflict
    | Rejected of string
    | CapacityExceeded
    | CodecError of string

module internal PartitionProtocol =
    type Slot =
        { Tenant: string
          Epoch: int64
          FrozenFor: Guid
          Retired: bool
          Data: byte[] option
          HistoryBytes: int64 }

    type Ticket = { Tenant: string; Id: Guid; Result: Receipt }
    type Image = { Data: byte[] option; History: Ticket[] }

    type Operation =
        | ProbeGroup
        | Locate
        | ReadState
        | Lookup of Guid
        | Export
        | Begin
        | Freeze
        | Install of Image
        | Retire
        | Finish
        | Apply of Guid * byte[]

    let next (p: PartitionPlacement) =
        { p with Owner = p.Target; Version = p.Version + 1L; Target = Guid.Empty }

    let active (p: PartitionPlacement) (s: Slot) =
        s.Epoch = p.Version && s.FrozenFor = Guid.Empty && not s.Retired

    let private block (w: BinaryWriter) (bytes: byte[]) =
        w.Write bytes.Length
        w.Write bytes

    let private readBlock (r: BinaryReader) =
        let size = r.ReadInt32()
        if size < 0 || int64 size > r.BaseStream.Length - r.BaseStream.Position then
            Wal.invalid "Invalid partition block."
        r.ReadBytes size

    let private data (w: BinaryWriter) = function
        | None -> w.Write false
        | Some bytes -> w.Write true; block w bytes
    let private readData (r: BinaryReader) = if r.ReadBoolean() then Some (readBlock r) else None

    let private read (bytes: byte[]) parse =
        use stream = new MemoryStream(bytes, false)
        use r = new BinaryReader(stream, Wal.utf8)
        let value = parse r
        if stream.Position <> stream.Length then Wal.invalid "Trailing partition data."
        value

    let private codec format write parse =
        { FormatId = format
          Encode = fun value -> Wal.bytes (fun w -> write w value)
          Decode = fun bytes -> try Ok (read bytes parse) with ex -> Error ex.Message }

    let private writePlacement (w: BinaryWriter) (p: PartitionPlacement) =
        w.Write p.Tenant
        w.Write p.Version
        w.Write(p.Owner.ToByteArray())
        w.Write(p.Target.ToByteArray())

    let private readPlacement (r: BinaryReader) =
        { Tenant = r.ReadString(); Version = r.ReadInt64()
          Owner = Guid(r.ReadBytes 16); Target = Guid(r.ReadBytes 16) }

    let placement = codec "partition-placement-v1" writePlacement readPlacement
    let slot =
        codec "partition-slot-v1"
            (fun w (s: Slot) ->
                w.Write s.Tenant
                w.Write s.Epoch
                w.Write(s.FrozenFor.ToByteArray())
                w.Write s.Retired
                data w s.Data
                w.Write s.HistoryBytes)
            (fun r ->
                { Tenant = r.ReadString(); Epoch = r.ReadInt64()
                  FrozenFor = Guid(r.ReadBytes 16); Retired = r.ReadBoolean()
                  Data = readData r; HistoryBytes = r.ReadInt64() })

    let ticket =
        codec "partition-ticket-v1"
            (fun w (t: Ticket) -> w.Write t.Tenant; Receipt.write w t.Id t.Result)
            (fun r ->
                let tenant = r.ReadString()
                let id, result = Receipt.read r
                { Tenant = tenant; Id = id; Result = result })

    let pack (items: byte[][]) = Wal.bytes (fun w -> for item in items do block w item)

    let unpack bytes =
        read bytes (fun r ->
            [| while r.BaseStream.Position < r.BaseStream.Length do yield readBlock r |])

    let encode p operation =
        Wal.bytes (fun w ->
            writePlacement w p
            match operation with
            | ProbeGroup -> w.Write 10uy
            | Locate -> w.Write 11uy
            | ReadState -> w.Write 12uy
            | Lookup id -> w.Write 13uy; w.Write(id.ToByteArray())
            | Export -> w.Write 14uy
            | Begin -> w.Write 1uy
            | Freeze -> w.Write 2uy
            | Install image ->
                w.Write 3uy
                data w image.Data
                for t in image.History do Receipt.write w t.Id t.Result
            | Retire -> w.Write 4uy
            | Finish -> w.Write 5uy
            | Apply(id, payload) ->
                w.Write 6uy
                w.Write(id.ToByteArray())
                block w payload)

    let decode bytes =
        read bytes (fun r ->
            let p = readPlacement r
            let op =
                match r.ReadByte() with
                | 10uy -> ProbeGroup
                | 11uy -> Locate
                | 12uy -> ReadState
                | 13uy -> Lookup (Guid(r.ReadBytes 16))
                | 14uy -> Export
                | 1uy -> Begin
                | 2uy -> Freeze
                | 3uy ->
                    let state = readData r
                    let history =
                        [| while r.BaseStream.Position < r.BaseStream.Length do
                               let id, result = Receipt.read r
                               yield { Tenant = p.Tenant; Id = id; Result = result } |]
                    Install { Data = state; History = history }
                | 4uy -> Retire
                | 5uy -> Finish
                | 6uy -> Apply(Guid(r.ReadBytes 16),readBlock r)
                | _ -> Wal.invalid "Unknown partition operation."
            p, op)

    let envelope (contract: string) (group: Guid) payload =
        Wal.bytes (fun w ->
            w.Write contract
            w.Write(group.ToByteArray())
            block w payload)

    let unwrap contract group bytes =
        read bytes (fun r ->
            if r.ReadString() <> contract || Guid(r.ReadBytes 16) <> group then
                Wal.invalid "Wrong partition contract or group."
            readBlock r)

    let query = function
        | ProbeGroup | Locate | ReadState | Lookup _ | Export -> true
        | _ -> false

    // The Raft request ID is scoped to a placement. The portable business
    // receipt deliberately excludes the epoch so retries survive relocation.
    let requestId p (id: Guid) (payload: byte[]) =
        let bytes = Wal.bytes (fun w -> writePlacement w p; w.Write(id.ToByteArray()); w.Write(SHA256.HashData payload))
        Guid((SHA256.HashData bytes)[..15])

    let response (r: Receipt) = Wal.bytes (fun w -> w.Write r.Accepted; block w r.Response)
    let readResponse bytes = read bytes (fun r -> r.ReadBoolean(), readBlock r)

    // A complete transfer and a source cleanup must each fit one 64 MiB
    // change set. Include both copies of the tenant key and record overhead.
    let maxBytes = 16L * 1024L * 1024L
    let charge (t: Ticket) =
        160L + 3L * int64 (Wal.utf8.GetByteCount t.Tenant) + t.Result.Response.LongLength

    let fits history (state: byte[] option) =
        history + (state |> Option.map _.LongLength |> Option.defaultValue 0L) <= maxBytes

    let validTenant (tenant: string) =
        not (String.IsNullOrWhiteSpace tenant) &&
        (try Wal.utf8.GetByteCount tenant <= 256 with :? Text.EncoderFallbackException -> false)
