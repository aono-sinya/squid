namespace Squid

open System
open System.Buffers.Binary
open System.Text
open System.Text.Json
open System.Threading.Tasks

/// Disk is a standalone persistent set with a disk-resident primary index.
type Storage = Memory | Durable | Disk

type internal OnlineProjection =
    { Revision: int
      Format: string
      Project: byte[] -> byte[] }

type internal Definition =
    { Storage: Storage
      IsBag: bool
      Version: int
      KeyFormat: string
      RowFormat: string
      IndexContracts: Map<string, int * string>
      Online: Map<string, OnlineProjection>
      UniqueIndexes: Set<string>
      Validate: byte[] -> byte[] -> unit
      Indexes: Map<string, byte[] -> byte[]> }

    member this.Activate(name, projection: OnlineProjection) =
        { this with
            IndexContracts = this.IndexContracts.Add(name, (projection.Revision, projection.Format))
            Indexes = this.Indexes.Add(name, projection.Project) }

/// Key encoders must be deterministic and injective. Codecs can run on concurrent readers.
type Codec<'T> =
    { FormatId: string
      Encode: 'T -> byte[]
      Decode: byte[] -> Result<'T, string> }

[<RequireQualifiedAccess>]
module Codec =
    let private create id encode decode =
        { FormatId = id
          Encode = encode
          Decode = fun bytes ->
              try Ok (decode bytes)
              with ex -> Error ex.Message }

    let private utf8 = UTF8Encoding(false, true)

    let string : Codec<string> = create "utf8" utf8.GetBytes utf8.GetString

    let int32 : Codec<int> =
        create "int32-le"
            (fun n ->
                let bytes = Array.zeroCreate<byte> 4
                BinaryPrimitives.WriteInt32LittleEndian(bytes.AsSpan(), n)
                bytes)
            (fun bytes ->
                if bytes.Length <> 4 then invalidArg "bytes" "Expected four bytes."
                BinaryPrimitives.ReadInt32LittleEndian bytes)

    /// Flip the sign bit before writing the most significant byte first.
    let orderedInt32 : Codec<int> =
        create "int32-ordered-be-v1"
            (fun n ->
                let bytes = Array.zeroCreate<byte> 4
                BinaryPrimitives.WriteInt32BigEndian(bytes.AsSpan(), n ^^^ Int32.MinValue)
                bytes)
            (fun bytes ->
                if bytes.Length <> 4 then invalidArg "bytes" "Expected four bytes."
                BinaryPrimitives.ReadInt32BigEndian bytes ^^^ Int32.MinValue)

    let orderedInt64 : Codec<int64> =
        create "int64-ordered-be-v1"
            (fun n ->
                let bytes = Array.zeroCreate<byte> 8
                BinaryPrimitives.WriteInt64BigEndian(bytes.AsSpan(), n ^^^ Int64.MinValue)
                bytes)
            (fun bytes ->
                if bytes.Length <> 8 then invalidArg "bytes" "Expected eight bytes."
                BinaryPrimitives.ReadInt64BigEndian bytes ^^^ Int64.MinValue)

    /// A zero in the first component becomes 00 FF. Its terminator 00 00
    /// sorts before every continuation, including another zero.
    let internal pairPrefix (encoded: byte[]) =
        let bytes = ResizeArray<byte>()
        for x in encoded do
            bytes.Add x
            if x = 0uy then bytes.Add 255uy
        bytes.Add 0uy
        bytes.Add 0uy
        bytes

    let internal finishPair (prefix: ResizeArray<byte>) (suffix: byte[]) =
        prefix.AddRange suffix
        prefix.ToArray()

    let pair (first: Codec<'A>) (second: Codec<'B>) : Codec<'A * 'B> =
        ArgumentException.ThrowIfNullOrWhiteSpace first.FormatId
        ArgumentException.ThrowIfNullOrWhiteSpace second.FormatId
        let encode (a,b) =
            finishPair (pairPrefix (first.Encode a)) (second.Encode b)
        let decode (bytes: byte[]) =
            let left = ResizeArray<byte>()
            let mutable i = 0
            let mutable ended = false
            while not ended && i < bytes.Length do
                let x = bytes[i]
                i <- i + 1
                if x <> 0uy then left.Add x
                else
                    if i = bytes.Length then invalidArg "bytes" "Truncated pair."
                    match bytes[i] with
                    | 0uy -> ended <- true
                    | 255uy -> left.Add 0uy
                    | _ -> invalidArg "bytes" "Invalid pair escape."
                    i <- i + 1
            if not ended then invalidArg "bytes" "Missing pair separator."
            let require = function Ok value -> value | Error message -> invalidArg "bytes" message
            require (first.Decode(left.ToArray())), require (second.Decode bytes[i..])
        create $"pair-v1/{first.FormatId.Length}/{first.FormatId}/{second.FormatId}" encode decode

    let guid : Codec<Guid> =
        create "dotnet-guid" (fun g -> g.ToByteArray()) (fun bytes -> Guid(bytes))

    let bytes : Codec<byte[]> = create "bytes" id id

    /// For rows supported by System.Text.Json. Prefer a dedicated codec for keys.
    let json<'T> : Codec<'T> =
        create "json-utf8"
            (fun row -> JsonSerializer.SerializeToUtf8Bytes<'T>(row))
            (fun bytes -> JsonSerializer.Deserialize<'T>(ReadOnlySpan<byte>(bytes)))

    /// Bind the logical contract to a codec without changing the encoded bytes.
    let versioned (name: string) (version: int) (codec: Codec<'T>) =
        ArgumentException.ThrowIfNullOrWhiteSpace(name)
        ArgumentException.ThrowIfNullOrWhiteSpace(codec.FormatId)
        if version < 1 then invalidArg "version" "Expected a positive contract version."
        { codec with FormatId = $"squid/{name.Length}/{name}/{version}/{codec.FormatId}" }

[<Sealed>]
type Table<'Key, 'Row> internal
    (owner: obj, name: string, definition: Definition, keyOf: 'Row -> 'Key,
     keyCodec: Codec<'Key>, rowCodec: Codec<'Row>) =
    member _.Name = name
    member _.Version = definition.Version
    member _.Storage = definition.Storage
    member internal _.Owner = owner
    member internal _.KeyOf = keyOf
    member internal _.KeyCodec = keyCodec
    member internal _.RowCodec = rowCodec

/// Each distinct encoded row has its own physical key (logical key, row).
/// Use Rows for indexing, cursors, migration and change subscriptions.
[<Sealed>]
type BagTable<'Key,'Row> internal (rows: Table<'Key * 'Row,'Row>, keyCodec: Codec<'Key>) =
    member _.Name = rows.Name
    member _.Storage = rows.Storage
    member _.Version = rows.Version
    member _.Rows = rows
    member internal _.KeyCodec = keyCodec
    member internal _.EncodeObject row =
        let prefix = rows.KeyOf row |> fst |> keyCodec.Encode |> Codec.pairPrefix
        let bytes = rows.RowCodec.Encode row |> Array.copy
        Codec.finishPair prefix bytes, bytes

/// Values are compared by their encoded bytes.
[<Sealed>]
type SecondaryIndex<'Key, 'Row, 'Value> internal
    (table: Table<'Key, 'Row>, name: string, codec: Codec<'Value>, unique: bool, version: int, online: OnlineProjection option) =
    member _.Table = table
    member _.Name = name
    member internal _.Codec = codec
    member _.IsUnique = unique
    member _.Version = version
    member _.IsOnline = online.IsSome
    member internal _.Online = online

type ISchema =
    abstract DefineBag<'Key, 'Row> :
        name: string * storage: Storage * version: int *
        keyOf: ('Row -> 'Key) * keyCodec: Codec<'Key> * rowCodec: Codec<'Row>
            -> BagTable<'Key, 'Row>
    abstract DefineSet<'Key, 'Row> :
        name: string * storage: Storage * version: int *
        keyOf: ('Row -> 'Key) * keyCodec: Codec<'Key> * rowCodec: Codec<'Row>
            -> Table<'Key, 'Row>
    abstract DefineIndex<'Key, 'Row, 'Value> :
        table: Table<'Key, 'Row> * name: string * select: ('Row -> 'Value) * codec: Codec<'Value>
            -> SecondaryIndex<'Key, 'Row, 'Value>

    abstract DefineIndex<'Key, 'Row, 'Value> :
        table: Table<'Key, 'Row> * name: string * select: ('Row -> 'Value) * codec: Codec<'Value> * version: int
            -> SecondaryIndex<'Key, 'Row, 'Value>
    abstract DefineUniqueIndex<'Key, 'Row, 'Value> :
        table: Table<'Key, 'Row> * name: string * select: ('Row -> 'Value) * codec: Codec<'Value> * version: int
            -> SecondaryIndex<'Key, 'Row, 'Value>
    abstract DefineOnlineIndex<'Key, 'Row, 'Value> :
        table: Table<'Key, 'Row> * name: string * select: ('Row -> 'Value) * codec: Codec<'Value> * version: int
            -> SecondaryIndex<'Key, 'Row, 'Value>

/// Define all tables before opening the first database with this schema.
[<Sealed>]
type Schema() =
    let owner = obj()
    let mutable tables : Map<string, Definition> = Map.empty
    let mutable frozen = false

    member private _.DefineTable(name, storage, version, keyOf, keyCodec, rowCodec, isBag) =
        lock owner (fun () ->
            if frozen then invalidOp "The schema is frozen."
            if storage = Disk && isBag then invalidArg "storage" "Disk supports only primary-key sets."
            ArgumentException.ThrowIfNullOrWhiteSpace(name)
            ArgumentException.ThrowIfNullOrWhiteSpace(keyCodec.FormatId)
            ArgumentException.ThrowIfNullOrWhiteSpace(rowCodec.FormatId)
            if version < 1 then invalidArg "version" "Expected a positive version."
            if tables.ContainsKey name then invalidArg "name" $"Duplicate table: {name}"
            let validate key row =
                match rowCodec.Decode(Array.copy row) with
                | Ok value when keyCodec.Encode(keyOf value) = key ->
                    if isBag && rowCodec.Encode value <> row then
                        raise (IO.InvalidDataException($"Non-canonical bag row in {name}."))
                | Ok _ -> raise (IO.InvalidDataException($"Row key mismatch in {name}."))
                | Error message -> raise (IO.InvalidDataException($"Cannot decode {name}: {message}"))
            let definition =
                { Storage = storage; IsBag = isBag; Version = version
                  KeyFormat = keyCodec.FormatId; RowFormat = rowCodec.FormatId
                  Validate = validate; IndexContracts = Map.empty; Online = Map.empty
                  UniqueIndexes = Set.empty; Indexes = Map.empty }
            tables <- tables.Add(name, definition)
            Table(owner, name, definition, keyOf, keyCodec, rowCodec))

    member this.DefineSet(name, storage, version, keyOf, keyCodec, rowCodec) =
        this.DefineTable(name, storage, version, keyOf, keyCodec, rowCodec, false)

    /// Both codecs must be deterministic, injective and round-trip to canonical bytes.
    member this.DefineBag(name, storage, version, keyOf, keyCodec, rowCodec) =
        let identity row = keyOf row, row
        let rows = this.DefineTable(name, storage, version, identity, Codec.pair keyCodec rowCodec, rowCodec, true)
        BagTable(rows, keyCodec)

    member private _.RegisterIndex(table: Table<'K, 'R>, name, select: 'R -> 'V, codec: Codec<'V>, version, unique, online) =
        lock owner (fun () ->
            if frozen && not online then invalidOp "The schema is frozen."
            if isNull (box table) || not (obj.ReferenceEquals(owner, table.Owner)) then
                invalidArg "table" "The table belongs to a different schema."
            ArgumentException.ThrowIfNullOrWhiteSpace(name)
            ArgumentException.ThrowIfNullOrWhiteSpace(codec.FormatId)
            let definition = tables[table.Name]
            if definition.Storage = Disk then invalidArg "table" "Disk does not support secondary indexes."
            if definition.Indexes.ContainsKey name || definition.Online.ContainsKey name then
                invalidArg "name" $"Duplicate index: {name}"
            // Use the stored representation for both incremental changes and recovery.
            let project bytes =
                try
                    match table.RowCodec.Decode(Array.copy bytes) with
                    | Ok row -> select row |> codec.Encode |> Array.copy
                    | Error message -> invalidOp message
                with ex ->
                    raise (InvalidOperationException($"Index {table.Name}.{name}: {ex.Message}", ex))
            let projection = { Revision = version; Format = codec.FormatId; Project = project }
            let updated =
                if online then { definition with Online = definition.Online.Add(name, projection) }
                else
                    let active = definition.Activate(name, projection)
                    if unique then { active with UniqueIndexes = active.UniqueIndexes.Add name }
                    else active
            tables <- tables.Add(table.Name, updated)
            SecondaryIndex(table, name, codec, unique, version, if online then Some projection else None))

    /// Legacy projection, rebuilt on open without a persisted version.
    member this.DefineIndex(table, name, select, codec) =
        this.RegisterIndex(table, name, select, codec, 0, false, false)

    /// A versioned projection participates in schema, backup and cluster identity checks.
    member this.DefineIndex(table, name, select, codec, version: int) =
        if version < 1 then invalidArg "version" "Expected a positive index version."
        this.RegisterIndex(table, name, select, codec, version, false, false)

    /// Declare a standalone non-unique index, even after opening the database.
    /// Activation is per database. Register it before reopening a database that published it.
    member this.DefineOnlineIndex(table, name, select, codec, version: int) =
        if version < 1 then invalidArg "version" "Expected a positive index version."
        this.RegisterIndex(table, name, select, codec, version, false, true)

    member this.DefineUniqueIndex(table, name, select, codec, version: int) =
        if version < 1 then invalidArg "version" "Expected a positive index version."
        this.RegisterIndex(table, name, select, codec, version, true, false)

    member internal _.Freeze(memoryOnly) =
        lock owner (fun () ->
            if memoryOnly && Map.exists (fun _ t -> t.Storage <> Memory) tables then
                invalidArg "schema" "Durable and Disk tables require Db.openAsync and a directory."
            frozen <- true
            owner, tables)

    interface ISchema with
        member this.DefineBag(name, storage, version, keyOf, keyCodec, rowCodec) =
            this.DefineBag(name, storage, version, keyOf, keyCodec, rowCodec)
        member this.DefineSet(name, storage, version, keyOf, keyCodec, rowCodec) =
            this.DefineSet(name, storage, version, keyOf, keyCodec, rowCodec)
        member this.DefineIndex(table, name, select, codec) =
            this.DefineIndex(table, name, select, codec)
        member this.DefineIndex(table, name, select, codec, version) =
            this.DefineIndex(table, name, select, codec, version)
        member this.DefineUniqueIndex(table, name, select, codec, version) =
            this.DefineUniqueIndex(table, name, select, codec, version)
        member this.DefineOnlineIndex(table, name, select, codec, version) =
            this.DefineOnlineIndex(table, name, select, codec, version)

[<RequireQualifiedAccess>]
type Bound<'T> = Unbounded | Inclusive of 'T | Exclusive of 'T

type KeyRange<'T> = { Lower: Bound<'T>; Upper: Bound<'T> }

[<RequireQualifiedAccess>]
module KeyRange =
    let all<'T> : KeyRange<'T> = { Lower = Bound.Unbounded; Upper = Bound.Unbounded }
    let closed low high = { Lower = Bound.Inclusive low; Upper = Bound.Inclusive high }
    let halfOpen low high = { Lower = Bound.Inclusive low; Upper = Bound.Exclusive high }

type IReadView =
    abstract GetAll<'K,'R> : BagTable<'K,'R> * key: 'K -> 'R[]
    abstract TryGet<'Key, 'Row> : Table<'Key, 'Row> * 'Key -> 'Row option
    /// Materialize all matching rows in encoded primary-key order.
    abstract Find<'Key, 'Row, 'Value> : SecondaryIndex<'Key, 'Row, 'Value> * 'Value -> 'Row[]
    /// Materialize the entire table in encoded primary-key order.
    abstract Scan<'Key, 'Row> : Table<'Key, 'Row> -> 'Row[]
    abstract Scan<'K,'R> : Table<'K,'R> * limit: int -> 'R[]
    abstract Fold<'K,'R,'S> : Table<'K,'R> * seed: 'S * folder: ('S -> 'R -> 'S) -> 'S
    abstract Choose<'K,'R,'T> : Table<'K,'R> * limit: int * chooser: ('R -> 'T option) -> 'T[]
    abstract Range<'K,'R> : Table<'K,'R> * KeyRange<'K> * limit: int -> 'R[]
    abstract FindRange<'K,'R,'V> : SecondaryIndex<'K,'R,'V> * KeyRange<'V> * limit: int -> 'R[]

type ITransaction =
    inherit IReadView
    abstract Put<'Key, 'Row> : Table<'Key, 'Row> * 'Row -> unit
    abstract Delete<'Key, 'Row> : Table<'Key, 'Row> * 'Key -> unit
    /// False if the same encoded row already exists.
    abstract Add<'K,'R> : BagTable<'K,'R> * row: 'R -> bool
    abstract DeleteObject<'K,'R> : BagTable<'K,'R> * row: 'R -> bool
    abstract DeleteAll<'K,'R> : BagTable<'K,'R> * key: 'K -> int
    /// Apply the change only when the predicate holds. None represents an absent row.
    abstract UpdateIf<'K,'R> :
        Table<'K,'R> * key: 'K * predicate: ('R option -> bool) * update: ('R option -> 'R option) -> bool
    /// Merge on Ok, discard on Error. Database operation failures still abort the outer transaction.
    abstract Savepoint<'T,'E> : (ITransaction -> Result<'T,'E>) -> Result<'T,'E>

[<AutoOpen>]
module CounterOperations =
    type ITransaction with
        /// Checked addition on an existing row. Returns None when the row is missing.
        member inline tx.Increment(table: Table<'K,'R>, key: 'K, delta: ^N,
                                   get: 'R -> ^N, set: 'R -> ^N -> 'R) =
            let mutable result = None
            tx.UpdateIf(table, key, Option.isSome, Option.map (fun row ->
                let value = Checked.(+) (get row) delta
                result <- Some value
                set row value)) |> ignore
            result

type DbError =
    | Closed
    | Busy
    | InvalidTable
    | IndexNotReady of table: string * index: string
    | MixedStorage
    | UniqueViolation of table: string * index: string
    | CursorExpired
    | CursorLimitReached
    | StorageError of string
    | InvalidUsage of string
    | CodecError of string
    | CallbackFailed of exn

type TxError<'E> =
    | Aborted of 'E
    | Failed of DbError
    | CommitUnknown

[<RequireQualifiedAccess>]
type RowChange<'Key,'Row> =
    | Upsert of key: 'Key * row: 'Row
    | Delete of key: 'Key

/// Sequence starts at one for each subscription. Refresh from the DB on any gap or snapshot replacement.
type ChangeBatch<'Key,'Row> =
    { Sequence: int64
      Missed: int64
      ResyncRequired: bool
      Changes: RowChange<'Key,'Row>[] }

type IChangeSubscription<'Key,'Row> =
    inherit IDisposable
    /// One outstanding read per subscription. Cancellation leaves the subscription open.
    abstract ReadAsync: ?cancellationToken: Threading.CancellationToken -> Task<Result<ChangeBatch<'Key,'Row>,DbError>>

type Page<'Row> = { Items: 'Row[]; HasMore: bool }

type IReadCursor<'Row> =
    inherit IDisposable
    abstract ReadPage: count: int -> Result<Page<'Row>, DbError>

type CursorOptions =
    { Capacity: int
      Lifetime: TimeSpan }
    static member Default = { Capacity = 64; Lifetime = TimeSpan.FromMinutes 1. }

/// The first checkpoint threshold reached triggers a checkpoint. None disables that threshold.
type DatabaseOptions =
    { QueueCapacity: int
      Cursors: CursorOptions
      /// Shared budget for cached Disk rows. Zero disables caching.
      DiskCacheBytes: int64
      /// Maximum consecutive durable transactions per WAL sync. One disables grouping.
      MaxGroupCommitSize: int
      CheckpointWalBytes: int64 option
      CheckpointInterval: TimeSpan option }
    static member Default =
        { QueueCapacity = 1024
          Cursors = CursorOptions.Default
          DiskCacheBytes = 8L * 1024L * 1024L
          MaxGroupCommitSize = 1
          CheckpointWalBytes = Some (64L * 1024L * 1024L)
          CheckpointInterval = Some (TimeSpan.FromMinutes 5.) }

[<RequireQualifiedAccess>]
type DatabaseState = Running | Closing | Closed | Faulted of DbError

[<RequireQualifiedAccess>]
type DatabaseEvent =
    | CheckpointFailed of automatic: bool * error: DbError
    | Stopped of reason: DbError option

/// Sequence starts at one per subscription. Refresh local state if events were dropped.
type SystemEvent<'T> =
    { Sequence: int64
      OccurredAtUtc: DateTimeOffset
      Missed: int64
      Event: 'T }
    member this.ResyncRequired = this.Missed > 0L

type ISystemSubscription<'T> =
    inherit IDisposable
    /// One reader at a time. A stopped producer can be drained before Closed.
    abstract ReadAsync: ?cancellationToken: Threading.CancellationToken -> Task<Result<SystemEvent<'T>,DbError>>
    abstract TryRead: unit -> Result<SystemEvent<'T> option,DbError>

type DurabilityStatus =
    { WalBytes: int64
      AppendedWalBytes: int64
      Sequence: int64
      CheckpointSequence: int64
      LastCheckpointUtc: DateTimeOffset option
      LastCheckpointDuration: TimeSpan option
      AutomaticCheckpoints: int64 }

type DiskCacheStatus =
    { CapacityBytes: int64
      UsedBytes: int64
      Entries: int
      Hits: int64
      Misses: int64 }

type DatabaseStatus =
    { State: DatabaseState
      TableRows: Map<string, int>
      PendingWrites: int
      QueueCapacity: int
      ActiveReaders: int
      ActiveCursors: int
      DiskCache: DiskCacheStatus option
      Durability: DurabilityStatus option }

/// A part ends at a record boundary. A single large record may exceed PartBytes.
type BackupOptions =
    { PartBytes: int64
      CancellationToken: Threading.CancellationToken
      PartsWritten: IProgress<int> option }
    static member Default =
        { PartBytes = 4L * 1024L * 1024L
          CancellationToken = Threading.CancellationToken.None
          PartsWritten = None }

type BackupInfo =
    { SourceClusterId: Guid option
      Position: int64
      CapturedAtUtc: DateTimeOffset
      TableRows: Map<string, int>
      ReceiptCount: int
      SessionCount: int
      PartCount: int }

type BackupReport =
    { Info: BackupInfo
      SnapshotDuration: TimeSpan
      AllocatedBytes: int64
      PeakManagedBytes: int64 }

type IDatabase =
    inherit IAsyncDisposable
    /// Live checkpoint failures and shutdown. Capacity defaults to 64.
    abstract SubscribeSystem: ?capacity: int -> Result<ISystemSubscription<DatabaseEvent>,DbError>
    /// Live notifications only. Capacity counts commits, with the oldest dropped first.
    abstract Subscribe<'K,'R> : Table<'K,'R> * ?capacity: int -> Result<IChangeSubscription<'K,'R>,DbError>
    /// Local diagnostics, including the last published state after shutdown.
    abstract Status: DatabaseStatus
    /// Capture the durable rows and sequence together, then export outside the writer.
    abstract BackupAsync : directory: string * ?options: BackupOptions -> Task<Result<BackupReport, DbError>>
    /// Snapshot durable tables and rotate the WAL in the writer queue.
    abstract CheckpointAsync : unit -> Task<Result<unit, DbError>>
    /// Scan a snapshot, catch up with committed writes and publish a complete index.
    abstract BuildIndexAsync<'K,'R,'V> :
        index: SecondaryIndex<'K,'R,'V> * ?cancellationToken: Threading.CancellationToken -> Task<Result<unit,DbError>>
    /// All lookups in this synchronous callback see the same committed snapshot.
    abstract Read<'T> : (IReadView -> 'T) -> Result<'T, DbError>
    abstract OpenCursor<'K,'R> : Table<'K,'R> * KeyRange<'K> -> Result<IReadCursor<'R>, DbError>
    abstract OpenIndexCursor<'K,'R,'V> : SecondaryIndex<'K,'R,'V> * KeyRange<'V> -> Result<IReadCursor<'R>, DbError>
    /// Run a short synchronous callback on the writer. Only Ok commits its changes.
    abstract Transact<'T, 'E> :
        (ITransaction -> Result<'T, 'E>) -> Task<Result<'T, TxError<'E>>>
