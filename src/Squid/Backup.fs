namespace Squid

open System
open System.Diagnostics
open System.IO
open System.Security.Cryptography
open System.Threading
open System.Threading.Tasks

// The same encoding is used by the Raft log, Raft snapshots and logical backups.
type internal Receipt =
    { Digest: byte[]
      Accepted: bool
      Response: byte[] }

module internal Receipt =
    let write (writer: BinaryWriter) (id: Guid) receipt =
        writer.Write(id.ToByteArray())
        writer.Write(receipt.Digest: byte[])
        writer.Write receipt.Accepted
        writer.Write receipt.Response.Length
        writer.Write receipt.Response

    let read (reader: BinaryReader) =
        let id = Guid(reader.ReadBytes 16)
        let digest = reader.ReadBytes 32
        let flag = reader.ReadByte()
        let length = reader.ReadInt32()
        if flag > 1uy || length < 0 || int64 length > reader.BaseStream.Length - reader.BaseStream.Position then
            Wal.invalid "Invalid receipt."
        let response = reader.ReadBytes length
        if flag = 0uy then Wal.utf8.GetString(response) |> ignore
        id, { Digest = digest; Accepted = flag = 1uy; Response = response }

type internal RequestSession =
    { Through: int64
      Last: int64
      Expired: bool
      Sealed: bool
      Pending: Map<int64, Receipt>
      Bytes: int64 }

module internal History =
    let empty =
        { Through = 0L; Last = 0L; Expired = false; Sealed = false; Pending = Map.empty; Bytes = 0L }

    let append number receipt session =
        if number <= 0L || number - 1L <> session.Last || session.Expired then
            Wal.invalid "Invalid sequence in session history."
        { session with Last = number; Pending = session.Pending.Add(number, receipt)
                       Bytes = session.Bytes + receipt.Response.LongLength }

    // A header is retained even after every response has been acknowledged.
    let records (sessions: Map<Guid, RequestSession>) = seq {
        for KeyValue(id, session) in sessions do
            yield fun (w: BinaryWriter) ->
                w.Write 3uy
                w.Write(id.ToByteArray())
                w.Write session.Through
                w.Write session.Expired
                w.Write session.Sealed
            for KeyValue(number, receipt) in session.Pending do
                yield fun (w: BinaryWriter) ->
                    w.Write 4uy
                    w.Write number
                    Receipt.write w id receipt
    }

    let read tag (reader: BinaryReader) (sessions: Map<Guid, RequestSession>) =
        match tag with
        | 3uy ->
            let id = Guid(reader.ReadBytes 16)
            let through = reader.ReadInt64()
            let expired, sealedSession = reader.ReadByte(), reader.ReadByte()
            if id = Guid.Empty || sessions.ContainsKey id || through < 0L || expired > 1uy || sealedSession > 1uy then
                Wal.invalid "Invalid session header."
            sessions.Add(id, { empty with Through = through; Last = through
                                          Expired = expired = 1uy; Sealed = sealedSession = 1uy })
        | 4uy ->
            let number = reader.ReadInt64()
            let id, receipt = Receipt.read reader
            match sessions.TryFind id with
            | Some session -> sessions.Add(id, append number receipt session)
            | None -> Wal.invalid "Missing session header."
        | _ -> Wal.invalid "Unknown session record."

    let count (sessions: Map<Guid, RequestSession>) =
        sessions.Values |> Seq.sumBy (fun s -> int (s.Last - s.Through))

module internal Archive =
    type Snapshot =
        { Root: State.Root
          Receipts: Map<Guid, Receipt>
          Sessions: Map<Guid, RequestSession>
          Cluster: (Guid * string * string) option
          Position: int64
          Utc: DateTimeOffset
          Started: int64 }

    type Verified =
        { Info: BackupInfo
          Tables: Map<string, Definition>
          ManifestHash: byte[]
          Root: State.Root
          Receipts: Map<Guid, Receipt>
          Sessions: Map<Guid, RequestSession>
          Formats: (string * string) option }

    let private durable (tables: Map<string, Definition>) =
        tables |> Map.filter (fun _ t -> t.Storage <> Storage.Memory)

    let private counts tables root =
        durable tables |> Map.map (fun name _ -> State.count root name)

    let private part directory (index: int) = Path.Combine(directory, $"part-{index:D8}.bin")
    let private manifest directory = Path.Combine(directory, "backup.manifest")

    // Build the complete output beside its destination. Never merge trees or
    // replace a populated directory. Only our private staging tree is recursive.
    let publish source target (token: CancellationToken) build =
        token.ThrowIfCancellationRequested()
        ArgumentException.ThrowIfNullOrWhiteSpace target
        let destination = DirectoryInfo(Path.TrimEndingDirectorySeparator(Path.GetFullPath target))
        let relative = Path.GetRelativePath(source, destination.FullName)
        if isNull destination.Parent ||
           (not (Path.IsPathRooted relative) && relative <> ".." &&
            not (relative.StartsWith(".." + string Path.DirectorySeparatorChar, StringComparison.Ordinal))) then
            invalidArg "target" "Choose a separate directory outside the source."
        let checkEmpty () =
            destination.Refresh()
            if File.Exists destination.FullName ||
               (destination.Exists && (destination.Attributes.HasFlag FileAttributes.ReparsePoint ||
                                       not (Seq.isEmpty (destination.EnumerateFileSystemInfos())))) then
                raise (IOException "Destination must be absent or empty.")
        checkEmpty ()
        let staging = destination.Parent.CreateSubdirectory(".squid-staging-" + Guid.NewGuid().ToString("N"))
        try
            let value = build staging.FullName
            token.ThrowIfCancellationRequested()
            checkEmpty ()
            if destination.Exists then destination.Delete(false)
            Directory.Move(staging.FullName, destination.FullName)
            value
        finally
            if Directory.Exists staging.FullName then staging.Delete(true)

    let write (tables: Map<string, Definition>) (snapshot: Snapshot) (options: BackupOptions) directory =
        let token = options.CancellationToken
        let mutable peak = GC.GetTotalMemory(false)
        let hashes = ResizeArray<byte[]>()
        let records = seq {
            for KeyValue(name, definition) in tables do
                if definition.Storage <> Storage.Memory then
                    for key, row in State.entries snapshot.Root name do
                        yield fun (w: BinaryWriter) ->
                            w.Write 1uy
                            Wal.writeChange w name key (Some row)
            for KeyValue(id, receipt) in snapshot.Receipts do
                yield fun (w: BinaryWriter) ->
                    w.Write 2uy
                    Receipt.write w id receipt
            yield! History.records snapshot.Sessions
        }
        use iterator = records.GetEnumerator()
        let mutable more = iterator.MoveNext()
        while more do
            token.ThrowIfCancellationRequested()
            do
                use file = new FileStream(part directory hashes.Count, FileMode.CreateNew, FileAccess.ReadWrite)
                use writer = new BinaryWriter(file, Wal.utf8, true)
                while more && file.Position < options.PartBytes do
                    token.ThrowIfCancellationRequested()
                    iterator.Current writer
                    more <- iterator.MoveNext()
                file.Flush(true)
                file.Position <- 0L
                hashes.Add(SHA256.HashData file)
            peak <- max peak (GC.GetTotalMemory(false))
            options.PartsWritten |> Option.iter (fun progress -> progress.Report hashes.Count)
        token.ThrowIfCancellationRequested()
        let schema = Checkpoint.schemaBytes (durable tables)
        let body = Wal.bytes (fun w ->
            w.Write(if snapshot.Sessions.IsEmpty then "SQB1"B else "SQB2"B)
            w.Write snapshot.Position
            w.Write snapshot.Utc.UtcTicks
            w.Write schema.Length
            w.Write schema
            match snapshot.Cluster with
            | None -> w.Write(Guid.Empty.ToByteArray())
            | Some (id, command, reply) ->
                w.Write(id.ToByteArray())
                w.Write command
                w.Write reply
            w.Write hashes.Count
            for hash in hashes do w.Write hash)
        if body.Length > 64 * 1024 * 1024 then Wal.invalid "Backup manifest too large. Increase PartBytes."
        use file = new FileStream(manifest directory, FileMode.CreateNew, FileAccess.Write)
        Wal.writeSynced file [| body; SHA256.HashData body |]
        let info =
            { SourceClusterId = snapshot.Cluster |> Option.map (fun (id, _, _) -> id)
              Position = snapshot.Position; CapturedAtUtc = snapshot.Utc
              TableRows = counts tables snapshot.Root
              SessionCount = snapshot.Sessions.Count
              ReceiptCount = snapshot.Receipts.Count + History.count snapshot.Sessions; PartCount = hashes.Count }
        info, max peak (GC.GetTotalMemory(false))

    let export source tables snapshot target (options: BackupOptions) =
        Task.Run((fun () ->
            try
                if options.PartBytes < 1L then invalidArg "options" "PartBytes must be positive."
                let initial = GC.GetAllocatedBytesForCurrentThread()
                let info, peak = publish source target options.CancellationToken (write tables snapshot options)
                Ok { Info = info
                     SnapshotDuration = Stopwatch.GetElapsedTime(snapshot.Started)
                     AllocatedBytes = GC.GetAllocatedBytesForCurrentThread() - initial
                     PeakManagedBytes = peak }
            with
            | :? OperationCanceledException as ex -> raise ex
            | :? ArgumentException as ex -> Error (InvalidUsage ex.Message)
            | ex -> Error (StorageError ex.Message)), options.CancellationToken)

    let private readManifest tables directory =
        use file = File.OpenRead(manifest directory)
        if file.Length < 32L || file.Length > 64L * 1024L * 1024L + 32L then Wal.invalid "Invalid manifest length."
        use reader = new BinaryReader(file, Wal.utf8)
        let body = reader.ReadBytes(int file.Length - 32)
        let digest = SHA256.HashData body
        if reader.ReadBytes(32) <> digest then Wal.invalid "Backup manifest checksum mismatch."
        use fields = new BinaryReader(new MemoryStream(body, false), Wal.utf8)
        let version = fields.ReadBytes 4
        if version <> "SQB1"B && version <> "SQB2"B then Wal.invalid "Unsupported backup format."
        let position = fields.ReadInt64()
        let utc = DateTimeOffset(fields.ReadInt64(), TimeSpan.Zero)
        let size = fields.ReadInt32()
        if position < 0L || size < 0 || int64 size > fields.BaseStream.Length - fields.BaseStream.Position then
            Wal.invalid "Incompatible durable schema or invalid position."
        let resolved = Checkpoint.resolveSchema (durable tables) (fields.ReadBytes size)
        let active = tables |> Map.map (fun name table -> defaultArg (resolved.TryFind name) table)
        let id = Guid(fields.ReadBytes 16)
        let source, formats =
            if id = Guid.Empty then None, None
            else Some id, Some (fields.ReadString(), fields.ReadString())
        let count = fields.ReadInt32()
        if count < 0 || fields.BaseStream.Length - fields.BaseStream.Position <> int64 count * 32L then
            Wal.invalid "Invalid backup part count."
        let info =
            { SourceClusterId = source; Position = position; CapturedAtUtc = utc
              TableRows = Map.empty; ReceiptCount = 0; SessionCount = 0; PartCount = count }
        info, digest, formats, version = "SQB2"B, Array.init count (fun _ -> fields.ReadBytes 32), active

    // Verify and reconstruct from the same open files. Restore never reopens
    // previously checked parts to copy unchecked bytes into a new database.
    let private readCore validate (disks: Map<string,DiskTable>) tables directory (token: CancellationToken) =
        token.ThrowIfCancellationRequested()
        let info, digest, formats, hasSessions, hashes, tables = readManifest tables directory
        if Directory.EnumerateFiles(directory, "part-*.bin") |> Seq.length <> hashes.Length then
            Wal.invalid "Missing or unexpected backup part."
        let mutable rows : State.Rows = Map.empty
        let mutable receipts = Map.empty
        let mutable sessions = Map.empty
        for i in 0..hashes.Length-1 do
            token.ThrowIfCancellationRequested()
            use file = File.OpenRead(part directory i)
            if file.Length = 0L || SHA256.HashData file <> hashes[i] then Wal.invalid $"Corrupt backup part {i}."
            file.Position <- 0L
            use reader = new BinaryReader(file, Wal.utf8)
            while file.Position < file.Length do
                token.ThrowIfCancellationRequested()
                match reader.ReadByte() with
                | 1uy ->
                    let (name, key), value = Wal.readChange reader tables
                    match value with
                    | Some row ->
                        if validate then tables[name].Validate key row
                        match disks.TryFind name with
                        | Some disk -> disk.File.AddBase(key,row)
                        | None ->
                            let current = State.rowsFor rows name
                            if current.ContainsKey key then Wal.invalid "Duplicate key or deletion in backup."
                            rows <- rows.Add(name, current.Add(key, row))
                    | _ -> Wal.invalid "Duplicate key or deletion in backup."
                | 2uy when formats.IsSome ->
                    let id, receipt = Receipt.read reader
                    if receipts.ContainsKey id then Wal.invalid "Duplicate request in backup."
                    receipts <- receipts.Add(id, receipt)
                | (3uy | 4uy) as tag when hasSessions && formats.IsSome ->
                    sessions <- History.read tag reader sessions
                | _ -> Wal.invalid "Unexpected backup record."
        if hasSessions && sessions.IsEmpty then Wal.invalid "Missing session history."
        let root = if validate then State.rebuild tables rows else { State.empty with Rows = rows }
        let root = { root with DiskTables = disks }
        { Info = { info with TableRows = counts tables root; SessionCount = sessions.Count
                             ReceiptCount = receipts.Count + History.count sessions }
          ManifestHash = digest; Tables = tables
          Root = root
          Receipts = receipts; Sessions = sessions; Formats = formats }

    let read tables directory token = readCore true Map.empty tables directory token

    // Keep the projection alive through verification and restore without
    // requiring write access to the original backup directory.
    let withVerified tables directory token action =
        let disks = DiskTables.create (Path.GetTempPath()) (DiskCache 0L) tables
        try action (readCore true disks tables directory token)
        finally DiskTables.release disks

    // Migration validates each source row separately to report multiple errors.
    let readForMigration tables directory token = readCore false Map.empty tables directory token

[<RequireQualifiedAccess>]
module Backup =
    /// Verify checksums, durable definitions, row keys and index projections.
    let verifyAsync (schema: Schema) directory =
        let _, tables = schema.Freeze(false)
        Task.Run(fun () -> Archive.withVerified tables directory CancellationToken.None _.Info)
