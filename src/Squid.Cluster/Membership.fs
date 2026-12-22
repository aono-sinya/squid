namespace Squid.Cluster

open System
open System.IO
open System.Net
open System.Security.Cryptography
open System.Threading
open System.Threading.Tasks
open DotNext.Buffers
open DotNext.Net.Cluster.Consensus.Raft.Membership
open Squid

/// A configuration and a committed log position observed together on the leader.
type ClusterMembership =
    { DatabaseId: string
      Version: int64
      Members: IPEndPoint list
      Position: int64 }

/// Local observations. Position is the last applied entry on this member.
type MemberProgress =
    { Address: IPEndPoint
      Configuration: ClusterMembership
      Ready: bool }

module internal Membership =
    let endpoint (address: EndPoint) =
        match address with
        | :? IPEndPoint as ep -> IPEndPoint.Parse(ep.ToString())
        | _ -> invalidArg "address" "Expected an IP endpoint."

    let valid (ep: IPEndPoint) =
        not (isNull ep) && ep.Port > 0 && ep.Address <> IPAddress.Any && ep.Address <> IPAddress.IPv6Any

    let validate members =
        let size = List.length members
        if size < 3 || size > 5 || List.distinct members |> List.length <> size ||
           not (List.forall valid members) then
            invalidArg "members" "Expected three to five distinct concrete IP endpoints."

    let sorted (members: seq<EndPoint>) = members |> Seq.map endpoint |> Seq.sortBy string |> Seq.toList

    let same (a: ClusterMembership) (b: ClusterMembership) =
        a.DatabaseId = b.DatabaseId && a.Version = b.Version && a.Members = b.Members

    let caughtUp (expected: ClusterMembership) (p: MemberProgress) =
        p.Ready && same expected p.Configuration && expected.Members |> List.contains p.Address &&
        p.Configuration.Position >= expected.Position

    // Old log entries and native snapshots contain the original digest. Keep it
    // as an opaque log prefix, separately bound to the address-independent ID.
    let binding (contract: byte[]) logId seedHash =
        SHA256.HashData(Array.concat [contract; logId; seedHash])

    let databaseId (logId: byte[]) (digest: byte[]) =
        Convert.ToHexString(logId) + Convert.ToHexString(digest)

    let metadata logId digest (address: IPEndPoint) =
        Array.concat ["SQMEM1"B; logId; digest; Wal.utf8.GetBytes(address.ToString())]

    let logIdentity (contract: byte[]) (legacy: byte[]) (local: IPEndPoint) (seedHash: byte[])
                    (saved: byte[] option) (joining: ClusterMembership option) =
        let oldMeta =
            let bytes = Array.append legacy (Wal.utf8.GetBytes(local.ToString()))
            if seedHash.Length = 0 then bytes else Array.concat ["SQSEED1"B; bytes; seedHash]
        match saved, joining with
        | Some _, Some _ -> invalidArg "options" "Join requires a fresh directory. Restart existing nodes with startAsync."
        | Some bytes, None when bytes = oldMeta -> legacy, false
        | Some bytes, None when bytes.Length >= 70 ->
            let logId = bytes[6..37]
            if bytes <> metadata logId (binding contract logId seedHash) local then
                Wal.invalid "Cluster, member, seed or schema mismatch."
            logId, true
        | Some _, None -> Wal.invalid "Invalid cluster metadata or mismatched legacy configuration."
        | None, Some config ->
            if isNull config.DatabaseId || config.DatabaseId.Length <> 128 then Wal.invalid "Invalid database ID."
            let logId = Convert.FromHexString(config.DatabaseId[..63])
            if databaseId logId (binding contract logId seedHash) <> config.DatabaseId then
                Wal.invalid "Joining database, schema or restore seed mismatch."
            logId, false
        | None, None -> contract, false

// DotNext persists the configuration and its Raft version, and sends the same
// representation with log entries and snapshots. Bind each address to this DB.
type internal MemberStore(path: string, identity: byte[]) =
    inherit PersistentClusterConfigurationStorage<EndPoint>(path)

    override _.Encode(address: EndPoint, writer: byref<BufferWriterSlim<byte>>) =
        let bytes = Wal.utf8.GetBytes(address.ToString())
        writer.Write(ReadOnlySpan<byte>(SHA256.HashData(Array.append identity bytes)))
        writer.Add(byte bytes.Length)
        writer.Write(ReadOnlySpan<byte>(bytes))

    override _.Decode(reader: byref<SequenceReader>) =
        let digest = Array.zeroCreate<byte> identity.Length
        reader.Read(digest.AsSpan())
        let bytes = Array.zeroCreate<byte> (int (reader.ReadByte()))
        reader.Read(bytes.AsSpan())
        if digest <> SHA256.HashData(Array.append identity bytes) then Wal.invalid "Corrupt or mismatched membership."
        let ep = IPEndPoint.Parse(Wal.utf8.GetString bytes)
        if not (Membership.valid ep) then Wal.invalid "Invalid member address."
        ep :> EndPoint

    member this.InitializeAsync(members: IPEndPoint list) = task {
        let storage = this :> IClusterConfigurationStorage<EndPoint>
        let! empty = storage.LoadConfigurationAsync(CancellationToken.None)
        let config = members |> List.fold (fun (c: IClusterConfiguration<EndPoint>) ep -> c.Add ep) empty
        let! saved = (this :> IClusterConfigurationStorage).SaveConfigurationAsync(config,0L,CancellationToken.None)
        if not saved then Wal.invalid "Membership was already initialized."
    }

    member this.ReadAsync(token) = task {
        // Read the version and addresses from the same immutable configuration.
        let! struct (data, version) = (this :> IClusterConfigurationStorage).LoadConfigurationAsync(token)
        let config = data :?> IClusterConfiguration<EndPoint>
        let members = Membership.sorted config.Members
        if not members.IsEmpty then Membership.validate members
        elif version <> 0L then Wal.invalid "A committed configuration cannot be empty."
        return version, members
    }
