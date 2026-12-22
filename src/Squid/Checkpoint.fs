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
                writer.Write (table.Storage = Durable)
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

    let private identity generation =
        Wal.bytes (fun writer ->
            writer.Write("SQD1"B)
            writer.Write(generation.Id.ToByteArray())
            writer.Write generation.Sequence)

    let private durableRows (tables: Map<string, Definition>) (root: State.Rows) = seq {
        for KeyValue(name, rows) in root do
            if tables[name].Storage = Durable then
                for KeyValue(key, row) in rows do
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

    let private readSnapshot directory generation tables checksum =
        let mutable root : State.Rows = Map.empty
        for name, key, row in snapshotRows directory generation tables checksum do
            let rows = Map.tryFind name root |> Option.defaultValue Map.empty
            if rows.ContainsKey key then Wal.invalid "Duplicate snapshot key."
            root <- root.Add(name, rows.Add(key, row))
        root

    let private readManifest fileName tables =
        let schema = schemaBytes tables
        use file = File.OpenRead fileName
        // SQD1, generation ID, durable sequence, snapshot digest, schema, manifest digest.
        if file.Length <> 28L + 32L + schema.LongLength + 32L then
            Wal.invalid "Invalid manifest length or incompatible schema."
        use reader = new BinaryReader(file, Wal.utf8)
        let body = reader.ReadBytes(int file.Length - 32)
        if reader.ReadBytes(32) <> SHA256.HashData body then Wal.invalid "Manifest checksum mismatch."
        use fields = new BinaryReader(new MemoryStream(body, false), Wal.utf8)
        if fields.ReadBytes 4 <> "SQD1"B then Wal.invalid "Unsupported storage format."
        let generation = { Id = Guid(fields.ReadBytes 16); Sequence = fields.ReadInt64() }
        if generation.Sequence < 0L then Wal.invalid "Invalid checkpoint sequence."
        let checksum = fields.ReadBytes 32
        if fields.ReadBytes schema.Length <> schema then Wal.invalid "Incompatible schema."
        generation, checksum

    // Prepare a complete new pair before changing the single authoritative pointer.
    let publish directory tables sequence root beforeSwitch =
        let generation = { Id = Guid.NewGuid(); Sequence = sequence }
        let checksum = writeSnapshot directory generation tables root
        let temp = path directory generation ".pending"
        let body = Array.concat [identity generation; checksum; schemaBytes tables]
        do
            use file = new FileStream(temp, FileMode.CreateNew, FileAccess.Write, FileShare.None)
            Wal.writeSynced file [| body; SHA256.HashData body |]

        let log = new FileStream(path directory generation ".wal", FileMode.CreateNew, FileAccess.ReadWrite, FileShare.None)
        try
            Wal.writeSynced log [| identity generation |]
            log.Position <- 0L
            do
                use reader = new BinaryReader(log, Wal.utf8, true)
                verifyIdentity reader generation
            if readManifest temp tables <> (generation, checksum) then Wal.invalid "Manifest verification failed."
            let saved = snapshotRows directory generation tables checksum
            if not (Seq.forall2 (=) saved (durableRows tables root)) then Wal.invalid "Snapshot verification failed."
            beforeSwitch ()
            File.Move(temp, manifest directory, true)
            generation, log
        with _ ->
            log.Dispose()
            reraise ()

    let load directory tables =
        if File.Exists(manifest directory) then
            let generation, checksum = readManifest (manifest directory) tables
            let snapshot = readSnapshot directory generation tables checksum
            let log = new FileStream(path directory generation ".wal", FileMode.Open, FileAccess.ReadWrite, FileShare.None)
            try
                use reader = new BinaryReader(log, Wal.utf8, true)
                verifyIdentity reader generation
                let root, sequence = Wal.replay log tables generation.Sequence snapshot
                generation, log, root, sequence
            with _ ->
                log.Dispose()
                reraise ()
        else
            if Directory.EnumerateFileSystemEntries(directory)
               |> Seq.exists (fun file -> Path.GetFileName(file) <> "squid.lock") then
                Wal.invalid "Missing manifest. Use an empty directory for a new database."
            let generation, log = publish directory tables 0L Map.empty ignore
            generation, log, Map.empty, 0L

    // Only remove files from the generation we actually opened, never unrelated files.
    let retire directory generation =
        for extension in [".wal"; ".snapshot"] do
            try File.Delete(path directory generation extension)
            with
            | :? IOException
            | :? UnauthorizedAccessException -> ()
