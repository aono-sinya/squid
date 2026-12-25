namespace Squid

open System
open System.IO
open System.Security.Cryptography

module internal Checkpoint =
    type Generation =
        { Id: Guid
          Sequence: int64 }

    let private path directory (generation: Generation) extension =
        Path.Combine(directory, generation.Id.ToString("N") + extension)

    let private manifest directory = Path.Combine(directory, "squid.manifest")

    let schemaBytes (tables: Map<string, Definition>) =
        Wal.bytes (fun writer ->
            for KeyValue(name, table) in tables do
                writer.Write name
                writer.Write(if table.IsBag then "bag" else "set")
                // Durable and Disk differ only in the runtime representation.
                writer.Write (table.Storage <> Storage.Memory)
                writer.Write table.Version
                writer.Write table.KeyFormat
                writer.Write table.RowFormat
            // Keep the exact old identity until the first explicitly versioned index.
            let contracts =
                [ for KeyValue(table, definition) in tables do
                      for KeyValue(name, (version, format)) in definition.IndexContracts do
                          if version > 0 then yield table, name, version, format ]
            if not contracts.IsEmpty then
                writer.Write 0uy // An empty table name cannot start another definition.
                let unique = tables |> Map.exists (fun _ t -> not t.UniqueIndexes.IsEmpty)
                writer.Write(if unique then "SQI2"B else "SQI1"B)
                writer.Write contracts.Length
                for table, name, version, format in contracts do
                    writer.Write table
                    writer.Write name
                    writer.Write version
                    writer.Write format
                    if unique then writer.Write(tables[table].UniqueIndexes.Contains name))

    // Online declarations are optional until published. Only the names in the
    // saved contract select projections. Re-encode and compare every byte so
    // required indexes, versions, codecs and uniqueness remain strict.
    let private maximumSchemaLength (tables: Map<string, Definition>) =
        tables
        |> Map.map (fun _ t -> Map.fold (fun (d: Definition) name p -> d.Activate(name,p)) t t.Online)
        |> schemaBytes |> Array.length

    let resolveSchema (tables: Map<string, Definition>) (saved: byte[]) =
        let incompatible () = Wal.invalid "Incompatible schema."
        if saved = schemaBytes tables then tables
        elif not (tables |> Map.exists (fun _ d -> not d.Online.IsEmpty)) ||
             saved.Length > maximumSchemaLength tables then incompatible ()
        else
            let prefix = schemaBytes (tables |> Map.map (fun _ d -> { d with IndexContracts = Map.empty }))
            if saved.Length <= prefix.Length || not (saved.AsSpan().StartsWith(prefix)) then incompatible ()
            use fields = new BinaryReader(new MemoryStream(saved, false), Wal.utf8)
            fields.BaseStream.Position <- int64 prefix.Length
            try
                if fields.ReadByte() <> 0uy then incompatible ()
                let format = fields.ReadBytes 4
                if format <> "SQI1"B && format <> "SQI2"B then incompatible ()
                let mutable active = tables
                for _ in 1..fields.ReadInt32() do
                    let table, name = fields.ReadString(), fields.ReadString()
                    fields.ReadInt32() |> ignore
                    fields.ReadString() |> ignore
                    if format = "SQI2"B then fields.ReadBoolean() |> ignore
                    match active.TryFind table with
                    | None -> incompatible ()
                    | Some definition ->
                        match definition.Online.TryFind name with
                        | Some projection -> active <- active.Add(table, definition.Activate(name, projection))
                        | None -> ()
                if schemaBytes active <> saved then incompatible ()
                active
            with
            | :? EndOfStreamException | :? FormatException | :? Text.DecoderFallbackException -> incompatible ()

    let private identity generation =
        Wal.bytes (fun writer ->
            writer.Write("SQD1"B)
            writer.Write(generation.Id.ToByteArray())
            writer.Write generation.Sequence)

    let private durableRows (tables: Map<string, Definition>) root = seq {
        for KeyValue(name, definition) in tables do
            if definition.Storage <> Storage.Memory then
                for key, row in State.entries root name do
                    yield name, key, row
    }

    let private writeSnapshot directory generation tables root =
        use file = new FileStream(path directory generation ".snapshot", FileMode.CreateNew, FileAccess.ReadWrite, FileShare.None)
        use writer = new BinaryWriter(file, Wal.utf8, true)
        writer.Write(identity generation)
        for name, key, row in durableRows tables root do
            Wal.writeChange writer name key (Some row)
        file.Flush(true)
        file.Position <- 0L
        SHA256.HashData file

    let private verifyIdentity (reader: BinaryReader) generation =
        let expected = identity generation
        if reader.ReadBytes expected.Length <> expected then Wal.invalid "Wrong file generation."

    let private snapshotRows directory generation tables (checksum: byte[]) = seq {
        use file = File.OpenRead(path directory generation ".snapshot")
        if SHA256.HashData file <> checksum then Wal.invalid "Snapshot checksum mismatch."
        file.Position <- 0L
        use reader = new BinaryReader(file, Wal.utf8)
        verifyIdentity reader generation
        while file.Position < file.Length do
            let (name, key), value = Wal.readChange reader tables
            match value with
            | Some row -> yield name, key, row
            | None -> Wal.invalid "Invalid snapshot deletion."
    }

    let private readSnapshot directory generation tables checksum (disks: Map<string,DiskTable>) =
        let mutable root : State.Rows = Map.empty
        for name, key, row in snapshotRows directory generation tables checksum do
            match disks.TryFind name with
            | Some disk -> disk.File.AddBase(key,row)
            | None ->
                let rows = State.rowsFor root name
                if rows.ContainsKey key then Wal.invalid "Duplicate snapshot key."
                root <- root.Add(name, rows.Add(key, row))
        { State.empty with Rows = root; DiskTables = disks }

    let private readManifest fileName tables =
        use file = File.OpenRead fileName
        // SQD1, generation ID, durable sequence, snapshot digest, schema, manifest digest.
        let size = file.Length - 92L
        if size < 0L || size > int64 (maximumSchemaLength tables) then
            Wal.invalid "Invalid manifest length or incompatible schema."
        use reader = new BinaryReader(file, Wal.utf8)
        let body = reader.ReadBytes(int file.Length - 32)
        if reader.ReadBytes(32) <> SHA256.HashData body then Wal.invalid "Manifest checksum mismatch."
        use fields = new BinaryReader(new MemoryStream(body, false), Wal.utf8)
        if fields.ReadBytes 4 <> "SQD1"B then Wal.invalid "Unsupported storage format."
        let generation = { Id = Guid(fields.ReadBytes 16); Sequence = fields.ReadInt64() }
        if generation.Sequence < 0L then Wal.invalid "Invalid checkpoint sequence."
        let checksum = fields.ReadBytes 32
        let active = resolveSchema tables (fields.ReadBytes(int size))
        generation, checksum, active

    let private writeManifest temp generation checksum tables =
        let body = Array.concat [identity generation; checksum; schemaBytes tables]
        use file = new FileStream(temp, FileMode.CreateNew, FileAccess.Write, FileShare.None)
        Wal.writeSynced file [| body; SHA256.HashData body |]

    // Secondary indexes are derived entirely from rows. Keep the current
    // snapshot and WAL, replacing just the contract in the atomic manifest.
    let publishIndex directory generation before after beforeSwitch =
        let current, checksum, _ = readManifest (manifest directory) before
        if current <> generation then Wal.invalid "Unexpected database generation."
        let temp = Path.Combine(directory, Guid.NewGuid().ToString("N") + ".pending")
        writeManifest temp generation checksum after
        beforeSwitch ()
        File.Move(temp, manifest directory, true)

    // Prepare a complete new pair before changing the single authoritative pointer.
    let publishWith directory tables sequence root (compacted: Map<string,DiskTable>) beforeSwitch =
        let generation = { Id = Guid.NewGuid(); Sequence = sequence }
        let checksum = writeSnapshot directory generation tables root
        let temp = path directory generation ".pending"
        writeManifest temp generation checksum tables

        let log = new FileStream(path directory generation ".wal", FileMode.CreateNew, FileAccess.ReadWrite, FileShare.None)
        try
            Wal.writeSynced log [| identity generation |]
            log.Position <- 0L
            do
                use reader = new BinaryReader(log, Wal.utf8, true)
                verifyIdentity reader generation
            let actual, digest, _ = readManifest temp tables
            if actual <> generation || digest <> checksum then Wal.invalid "Manifest verification failed."
            let saved = snapshotRows directory generation tables checksum
            let verify (name,key,row) expected =
                if (name,key,row) <> expected then false
                else
                    match compacted.TryFind name with
                    | Some disk -> disk.File.AddBase(key,row)
                    | None -> ()
                    true
            if not (Seq.forall2 verify saved (durableRows tables root)) then Wal.invalid "Snapshot verification failed."
            beforeSwitch ()
            File.Move(temp, manifest directory, true)
            generation, log
        with _ ->
            log.Dispose()
            reraise ()

    let publish directory tables sequence root beforeSwitch =
        publishWith directory tables sequence root Map.empty beforeSwitch

    let load directory tables cache =
        if File.Exists(manifest directory) then
            let generation, checksum, tables = readManifest (manifest directory) tables
            let disks = DiskTables.create directory cache tables
            try
                let snapshot = readSnapshot directory generation tables checksum disks
                let log = new FileStream(path directory generation ".wal", FileMode.Open, FileAccess.ReadWrite, FileShare.None)
                try
                    use reader = new BinaryReader(log, Wal.utf8, true)
                    verifyIdentity reader generation
                    let root, sequence = Wal.replay log tables generation.Sequence snapshot
                    generation, log, root, sequence, tables
                with _ ->
                    log.Dispose()
                    reraise ()
            with _ ->
                DiskTables.release disks
                reraise ()
        else
            if Directory.EnumerateFileSystemEntries(directory)
               |> Seq.exists (fun file -> Path.GetFileName(file) <> "squid.lock") then
                Wal.invalid "Missing manifest. Use an empty directory for a new database."
            let generation, log = publish directory tables 0L State.empty ignore
            try
                let disks = DiskTables.create directory cache tables
                generation, log, { State.empty with DiskTables = disks }, 0L, tables
            with _ ->
                log.Dispose()
                reraise ()

    // Only remove files from the generation we actually opened, never unrelated files.
    let retire directory generation =
        for extension in [".wal"; ".snapshot"] do
            try File.Delete(path directory generation extension)
            with
            | :? IOException
            | :? UnauthorizedAccessException -> ()
