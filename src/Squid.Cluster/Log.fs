namespace Squid.Cluster

open System
open System.IO
open System.Threading
open System.Threading.Tasks
open DotNext.Net.Cluster.Consensus.Raft.StateMachine
open Squid

type internal Applied =
    { Root: State.Root
      Receipts: Map<Guid, Receipt>
      Sessions: Map<Guid, RequestSession>
      LegacyCount: int
      LegacyBytes: int64
      ReceiptCount: int
      ResponseBytes: int64 }

type internal SessionChange =
    | Open
    | Acknowledge of int64
    | Expire
    | Complete of int64 * Receipt * State.ChangeSet

module internal LogFormat =
    let create root (receipts: Map<Guid, Receipt>) (sessions: Map<Guid, RequestSession>) =
        let legacyBytes = receipts.Values |> Seq.sumBy _.Response.LongLength
        { Root = root; Receipts = receipts; Sessions = sessions
          LegacyCount = receipts.Count; LegacyBytes = legacyBytes
          ReceiptCount = receipts.Count + History.count sessions
          ResponseBytes = legacyBytes + (sessions.Values |> Seq.sumBy _.Bytes) }

    let private verify (reader: BinaryReader) (identity: byte[]) =
        if reader.ReadBytes identity.Length <> identity then
            Wal.invalid "Incompatible cluster or schema."

    let entry (identity: byte[]) id receipt changes =
        Wal.bytes (fun writer ->
            writer.Write identity
            Receipt.write writer id receipt
            writer.Write(Wal.payload changes))

    // Legacy entries always begin with the exact identity. Use a distinct
    // prefix followed by the full identity so old readers fail closed.
    let private prefix (identity: byte[]) = identity[0] ^^^ 0xffuy

    let sessionEntry (identity: byte[]) (id: Guid) change =
        Wal.bytes (fun writer ->
            writer.Write(prefix identity)
            writer.Write("SQS1"B)
            writer.Write identity
            writer.Write(id.ToByteArray())
            match change with
            | Open -> writer.Write 1uy
            | Acknowledge through -> writer.Write 2uy; writer.Write through
            | Expire -> writer.Write 3uy
            | Complete(number, receipt, changes) ->
                writer.Write 4uy
                writer.Write number
                Receipt.write writer id receipt
                writer.Write(Wal.payload changes))

    let private readRoot (tables: Map<string, Definition>) root (reader: BinaryReader) =
        let stream = reader.BaseStream
        let changes = Wal.decode tables (reader.ReadBytes(int (stream.Length - stream.Position)))
        let next =
            changes |> Map.fold (fun acc (name, key) row -> State.update acc tables[name] name key row) root
            |> State.validate
        next, changes

    let private applySession tables state (reader: BinaryReader) =
        let id = Guid(reader.ReadBytes 16)
        let previous = state.Sessions.TryFind id
        let before = defaultArg previous History.empty
        let after, root, changes =
            match reader.ReadByte(), previous with
            | 1uy, None when id <> Guid.Empty -> History.empty, state.Root, Map.empty
            | 2uy, Some s when not s.Expired ->
                let through = reader.ReadInt64()
                if through < s.Through || through > s.Last then Wal.invalid "Invalid acknowledgement."
                let mutable pending, bytes = s.Pending, s.Bytes
                let mutable n = s.Through
                while n < through do
                    n <- n + 1L
                    bytes <- bytes - pending[n].Response.LongLength
                    pending <- pending.Remove n
                { s with Through = through; Pending = pending; Bytes = bytes }, state.Root, Map.empty
            | 3uy, Some s ->
                { History.empty with Expired = true; Last = s.Last; Through = s.Last }, state.Root, Map.empty
            | 4uy, Some s when not s.Sealed ->
                let number = reader.ReadInt64()
                let owner, receipt = Receipt.read reader
                if owner <> id then Wal.invalid "Wrong session."
                let next, changes = readRoot tables state.Root reader
                History.append number receipt s, next, changes
            | _ -> Wal.invalid "Invalid session transition."
        if reader.BaseStream.Position <> reader.BaseStream.Length then Wal.invalid "Unexpected session data."
        let delta = (after.Last - after.Through) - (before.Last - before.Through)
        { state with Root = root; Sessions = state.Sessions.Add(id, after)
                     ReceiptCount = state.ReceiptCount + int delta
                     ResponseBytes = state.ResponseBytes + (after.Bytes - before.Bytes) }, changes

    let private applyLegacy tables state reader =
        let id, receipt = Receipt.read reader
        match state.Receipts.TryFind id with
        | Some previous when previous = receipt -> state, Map.empty
        | Some _ -> Wal.invalid "Conflicting request ID in committed log."
        | None ->
            let root, changes = readRoot tables state.Root reader
            { state with
                Root = root
                Receipts = state.Receipts.Add(id, receipt)
                LegacyCount = state.LegacyCount + 1
                LegacyBytes = state.LegacyBytes + receipt.Response.LongLength
                ReceiptCount = state.ReceiptCount + 1
                ResponseBytes = state.ResponseBytes + receipt.Response.LongLength }, changes

    let apply identity tables state (bytes: byte[]) =
        use reader = new BinaryReader(new MemoryStream(bytes, false), Wal.utf8)
        if bytes[0] = prefix identity then
            reader.ReadByte() |> ignore
            verify reader "SQS1"B
            verify reader identity
            applySession tables state reader
        else
            verify reader identity
            applyLegacy tables state reader

    // Responses and primary rows have one snapshot boundary. Indexes are derived.
    // Keep the original wire format, without allocating one array for the entire snapshot.
    let blocks (identity: byte[]) (state: Applied) = seq {
        use buffer = new MemoryStream()
        use writer = new BinaryWriter(buffer, Wal.utf8, true)
        let take () =
            let bytes = buffer.ToArray()
            buffer.SetLength(0L)
            bytes
        writer.Write identity
        if not state.Sessions.IsEmpty then
            writer.Write(-1)
            for write in History.records state.Sessions do
                write writer
                if buffer.Length >= 65536L then yield take ()
            writer.Write 0uy
        writer.Write state.LegacyCount
        for KeyValue(id, receipt) in state.Receipts do
            Receipt.write writer id receipt
            if buffer.Length >= 65536L then yield take ()
        for KeyValue(name, rows) in state.Root.Rows do
            for KeyValue(key, value) in rows do
                Wal.writeChange writer name key (Some value)
                if buffer.Length >= 65536L then yield take ()
        if buffer.Length > 0L then yield take ()
    }

    let restore identity tables (file: FileInfo) =
        use reader = new BinaryReader(file.OpenRead(), Wal.utf8)
        verify reader identity
        let mutable count = reader.ReadInt32()
        let mutable sessions = Map.empty
        if count = -1 then
            let mutable tag = reader.ReadByte()
            while tag <> 0uy do
                sessions <- History.read tag reader sessions
                tag <- reader.ReadByte()
            count <- reader.ReadInt32()
        if count < 0 then Wal.invalid "Invalid receipt count."
        let mutable receipts = Map.empty
        for _ in 1..count do
            let id, receipt = Receipt.read reader
            if receipts.ContainsKey id then Wal.invalid "Duplicate request ID in snapshot."
            receipts <- receipts.Add(id, receipt)
        let mutable rows : State.Rows = Map.empty
        while reader.BaseStream.Position < reader.BaseStream.Length do
            let (table, key), value = Wal.readChange reader tables
            let current = State.rowsFor rows table
            match value with
            | Some row when not (current.ContainsKey key) -> rows <- rows.Add(table, current.Add(key, row))
            | _ -> Wal.invalid "Invalid snapshot row."
        create (State.rebuild tables rows) receipts sessions

/// The Raft applier is the only writer. A speculative leader session never publishes its own root.
type internal Machine(directory, identity, tables, snapshotEvery: int) =
    inherit SimpleStateMachine(directory)
    let mutable applied = LogFormat.create State.empty Map.empty Map.empty
    let mutable sinceSnapshot = 0
    let mutable restored = false
    let notifications = ChangeHub()
    member _.Notifications = notifications
    member _.Current = Volatile.Read(&applied)

    // Only called before starting Raft. A later native snapshot supersedes the seed.
    member _.Initialize(seed) =
        if not restored then applied <- LogFormat.restore identity tables seed

    override _.ApplyAsync(entry, _) =
        if not entry.IsConfiguration && entry.Length.GetValueOrDefault() > 0L then
            use buffer = new MemoryStream()
            for segment in entry.GetPayload() do buffer.Write(segment.Span)
            let next, changes = LogFormat.apply identity tables applied (buffer.ToArray())
            notifications.Commit(applied.Root, changes, fun () -> Volatile.Write(&applied, next))
            sinceSnapshot <- sinceSnapshot + 1
        let due = sinceSnapshot >= snapshotEvery
        if due then sinceSnapshot <- 0
        ValueTask<bool>(due)

    override _.PersistAsync(writer, token) =
        let state = Volatile.Read(&applied)
        ValueTask(task {
            let started = Metrics.start Metrics.snapshotWrite
            try
                for bytes in LogFormat.blocks identity state do
                    do! writer.WriteAsync(ReadOnlyMemory<byte>(bytes), Nullable(), token)
            finally Metrics.finish Metrics.snapshotWrite started
        })

    override _.RestoreAsync(file, _) =
        let started = Metrics.start Metrics.snapshotRestore
        try
            let next = LogFormat.restore identity tables file
            notifications.Replace(fun () -> Volatile.Write(&applied, next))
            restored <- true
            sinceSnapshot <- 0
            ValueTask()
        finally Metrics.finish Metrics.snapshotRestore started
