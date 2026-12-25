namespace Squid

open System
open System.IO
open System.Security.Cryptography
open System.Threading
open System.Threading.Tasks

[<RequireQualifiedAccess>]
type MigrationIssue =
    | InvalidSource of string
    | MissingRule of table: string
    | InvalidRow of table: string * ordinal: int * reason: string
    | DuplicateKey of table: string * ordinal: int
    | UniqueViolation of table: string * index: string * ordinal: int
    | UnsupportedCommand of string
    | UnsupportedReply of string
    | InvalidReply of string

type MigrationOptions =
    { RowsPerBatch: int
      CancellationToken: CancellationToken
      BatchesCompleted: IProgress<int> option }
    static member Default =
        { RowsPerBatch = 1024; CancellationToken = CancellationToken.None; BatchesCompleted = None }

type MigrationReport =
    { Source: BackupInfo
      TargetRows: Map<string,int>
      ResumedBatches: int
      Output: BackupInfo option }

type internal ResponseMigration =
    { Before: string * string
      After: string * string
      Convert: (byte[] -> byte[]) option }

type private Rule =
    | Drop
    | Convert of table: string * convert: (byte[] -> byte[] -> byte[] * byte[])

module private Batches =
    let separate left right =
        let relative = Path.GetRelativePath(left, right)
        if not (Path.IsPathRooted relative || relative = ".." ||
                relative.StartsWith(".." + string Path.DirectorySeparatorChar, StringComparison.Ordinal)) then
            invalidArg "directory" "Source, work and destination directories must be separate."

    let acquire source work destination (fingerprint: byte[]) =
        for a,b in [source,work; work,destination; source,destination] do
            separate a b
            separate b a
        let dir = Directory.CreateDirectory work
        let path = Path.Combine(work, "migration.plan")
        if not (File.Exists path) && not (Seq.isEmpty (dir.EnumerateFileSystemInfos())) then
            raise (IOException "Use an empty migration work directory.")
        let file = new FileStream(path, FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.None)
        try
            if file.Length = 0L then Wal.writeSynced file [| fingerprint |]
            else
                use reader = new BinaryReader(file, Wal.utf8, true)
                if file.Length <> 32L || reader.ReadBytes 32 <> fingerprint then
                    Wal.invalid "Migration input, revision, schema, rules or batch size has changed."
            file
        with _ ->
            file.Dispose()
            reraise ()

    let path work (number: int) = Path.Combine(work, $"batch-{number:D8}.bin")

    // A crash leaves at most an unpublished temporary file. Checkpoints are
    // scoped to the input manifest, the conversion plan and the batch ordinal.
    let save path (fingerprint: byte[]) (number: int) rows =
        let temp = path + "." + Guid.NewGuid().ToString("N") + ".tmp"
        do
            use file = new FileStream(temp, FileMode.CreateNew, FileAccess.ReadWrite)
            use writer = new BinaryWriter(file, Wal.utf8, true)
            file.Position <- 32L
            writer.Write fingerprint
            writer.Write number
            for table, key, row in rows do Wal.writeChange writer table key (Some row)
            file.Position <- 32L
            let hash = SHA256.HashData file
            file.Position <- 0L
            Wal.writeSynced file [| hash |]
        File.Move(temp, path)

    let load path fingerprint number tables = seq {
        use file = File.OpenRead path
        use reader = new BinaryReader(file, Wal.utf8, true)
        let hash = reader.ReadBytes 32
        if hash <> SHA256.HashData file then Wal.invalid "Corrupt migration checkpoint."
        file.Position <- 32L
        if reader.ReadBytes 32 <> fingerprint || reader.ReadInt32() <> number then
            Wal.invalid "Wrong migration checkpoint."
        while file.Position < file.Length do
            match Wal.readChange reader tables with
            | (name,key), Some row -> yield name,key,row
            | _ -> Wal.invalid "Invalid checkpoint record."
    }

/// Convert an immutable logical backup. Change revision whenever a conversion
/// function changes. The plan is frozen on first validation or migration.
type MigrationPlan internal (source: Schema, target: Schema, revision: string, responses: ResponseMigration option) =
    let sourceOwner, before = source.Freeze(false)
    let targetOwner, after = target.Freeze(false)
    let gate = obj()
    let mutable frozen = false
    let mutable rules : Map<string,Rule> = Map.empty
    do ArgumentException.ThrowIfNullOrWhiteSpace revision

    let register owner name rule =
        lock gate (fun () ->
            if frozen then invalidOp "Migration plan is frozen."
            if not (obj.ReferenceEquals(owner,sourceOwner)) || before[name].Storage = Storage.Memory then
                invalidArg "source" "Expected a durable table from the source schema."
            if rules.ContainsKey name then invalidArg "source" "Duplicate migration rule."
            rules <- rules.Add(name, rule))

    let fingerprint (saved: Archive.Verified) (size: int) =
        Wal.bytes (fun w ->
            w.Write("SQM1"B)
            w.Write saved.ManifestHash
            w.Write revision
            w.Write size
            w.Write(SHA256.HashData(Checkpoint.schemaBytes after))
            match responses with
            | Some r -> w.Write(fst r.After); w.Write(snd r.After)
            | None -> ()
            for KeyValue(name,rule) in rules do
                w.Write name
                match rule with
                | Drop -> w.Write 0uy
                | Convert(dest,_) -> w.Write 1uy; w.Write dest)
        |> SHA256.HashData

    let mapping (issues: ResizeArray<MigrationIssue>) =
        let mutable all = rules
        for KeyValue(name, old) in before do
            if old.Storage <> Storage.Memory && not (rules.ContainsKey name) then
                match after.TryFind name with
                | Some dest when dest.Storage <> Storage.Memory && old.IsBag = dest.IsBag && old.Version = dest.Version &&
                                 old.KeyFormat = dest.KeyFormat && old.RowFormat = dest.RowFormat ->
                    all <- all.Add(name, Convert(name, fun key row -> key, row))
                | _ -> issues.Add(MigrationIssue.MissingRule name)
        all

    let migrateResponses (saved: Archive.Verified) (issues: ResizeArray<MigrationIssue>) (token: CancellationToken) =
        let mutable convert = id
        let cluster =
            match saved.Info.SourceClusterId, saved.Formats, responses with
            | None, None, None -> None
            | Some id, Some (command,reply), Some r ->
                if command <> fst r.Before || (command <> fst r.After && saved.Info.ReceiptCount > 0) then
                    issues.Add(MigrationIssue.UnsupportedCommand command)
                if reply <> snd r.Before || r.Convert.IsNone then issues.Add(MigrationIssue.UnsupportedReply reply)
                else convert <- r.Convert.Value
                Some (id, fst r.After, snd r.After)
            | Some _, Some (command,reply), None ->
                issues.Add(MigrationIssue.UnsupportedCommand command)
                issues.Add(MigrationIssue.UnsupportedReply reply)
                None
            | _ -> issues.Add(MigrationIssue.InvalidSource "Expected a cluster backup."); None
        let update _ receipt =
            token.ThrowIfCancellationRequested()
            if not receipt.Accepted then receipt
            else
                try { receipt with Response = convert (Array.copy receipt.Response) |> Array.copy }
                with ex ->
                    issues.Add(MigrationIssue.InvalidReply ex.Message)
                    receipt
        let receipts = saved.Receipts |> Map.map update
        let sessions = saved.Sessions |> Map.map (fun _ s ->
            let pending = s.Pending |> Map.map update
            { s with Pending = pending; Bytes = pending.Values |> Seq.sumBy _.Response.LongLength })
        cluster,receipts,sessions

    let run directory output (options: MigrationOptions) =
        let token = options.CancellationToken
        if options.RowsPerBatch < 1 then invalidArg "options" "RowsPerBatch must be positive."
        lock gate (fun () -> frozen <- true)
        Task.Run((fun () ->
            let original =
                try Ok (Archive.readForMigration before directory token)
                with
                | :? InvalidDataException as ex -> Error [MigrationIssue.InvalidSource ex.Message]
                | :? IOException as ex -> Error [MigrationIssue.InvalidSource ex.Message]
            match original with
            | Error errors -> Error errors
            | Ok saved ->
                let issues = ResizeArray<MigrationIssue>()
                let all = mapping issues
                let cluster,receipts,sessions = migrateResponses saved issues token
                let signature = fingerprint saved options.RowsPerBatch
                use lease =
                    match output with
                    | Some (work,dest) when issues.Count = 0 -> Batches.acquire directory work dest signature
                    | _ -> null
                let mutable candidate = State.empty
                let mutable resumed = 0
                let add name (key: byte[]) (value: byte[]) ordinal =
                    if isNull key || isNull value || key.Length > Wal.limit || value.Length > Wal.limit then
                        Wal.invalid "Key or row exceeds the storage format limits."
                    let existing = State.rowsFor candidate.Rows name
                    if existing.ContainsKey key then issues.Add(MigrationIssue.DuplicateKey(name,ordinal))
                    else
                        after[name].Validate key value
                        let next = State.update candidate after[name] name key (Some value)
                        if next.Conflicts.IsEmpty then candidate <- next
                        else
                            let _, index, _ = Set.minElement next.Conflicts
                            issues.Add(MigrationIssue.UniqueViolation(name,index,ordinal))
                let entries = seq {
                    for KeyValue(name, table) in saved.Root.Rows do
                        for KeyValue(key,row) in table do yield name,key,row
                }
                for number, batch in entries |> Seq.chunkBySize options.RowsPerBatch |> Seq.indexed do
                    token.ThrowIfCancellationRequested()
                    let path = output |> Option.map (fun (work,_) -> Batches.path work number)
                    let offset = number * options.RowsPerBatch
                    match path with
                    | Some file when not (isNull lease) && File.Exists file ->
                        let mutable n = 0
                        for name,key,value in Batches.load file signature number after do
                            token.ThrowIfCancellationRequested()
                            n <- n + 1
                            add name key value (offset+n)
                        resumed <- resumed + 1
                    | _ ->
                        let converted = ResizeArray<_>()
                        for index,(name,key,row) in Array.indexed batch do
                            token.ThrowIfCancellationRequested()
                            let ordinal = offset + index + 1
                            try
                                before[name].Validate key row
                                match all.TryFind name with
                                | Some (Convert(dest,transform)) ->
                                    let newKey, value = transform key row
                                    add dest newKey value ordinal
                                    converted.Add(dest,newKey,value)
                                | _ -> ()
                            with ex -> issues.Add(MigrationIssue.InvalidRow(name,ordinal,ex.Message))
                        match path with
                        | Some file when issues.Count = 0 -> Batches.save file signature number converted
                        | _ -> ()
                    options.BatchesCompleted |> Option.iter (fun p -> p.Report(number+1))
                token.ThrowIfCancellationRequested()
                if issues.Count > 0 then Error (List.ofSeq issues)
                else
                    let rows = candidate.Rows
                    let published =
                        output |> Option.map (fun (_,destination) ->
                            Archive.publish directory destination token (fun stage ->
                                let snapshot : Archive.Snapshot =
                                    { Root = candidate; Cluster = cluster; Receipts = receipts; Sessions = sessions
                                      Position = saved.Info.Position; Utc = saved.Info.CapturedAtUtc
                                      Started = Diagnostics.Stopwatch.GetTimestamp() }
                                let settings = { BackupOptions.Default with CancellationToken = token }
                                let info,_ = Archive.write after snapshot settings stage
                                let check = Archive.read after stage token
                                if check.Info <> info || check.Root.Rows <> rows || check.Receipts <> receipts ||
                                   check.Sessions <> sessions then Wal.invalid "Migration verification failed."
                                info))
                    let counts =
                        after |> Map.filter (fun _ t -> t.Storage <> Storage.Memory)
                              |> Map.map (fun name _ -> (State.rowsFor rows name).Count)
                    Ok { Source = saved.Info; TargetRows = counts; ResumedBatches = resumed; Output = published }),
            token)

    new (source, target, revision) = MigrationPlan(source, target, revision, None)

    member _.Transform(oldTable: Table<'K,'T>, newTable: Table<'L,'U>, transform: 'T -> 'U) =
        if not (obj.ReferenceEquals(targetOwner,newTable.Owner)) || newTable.Storage = Storage.Memory then
            invalidArg "newTable" "Expected a durable table from the target schema."
        let convert _ bytes =
            match oldTable.RowCodec.Decode(Array.copy bytes) with
            | Error reason -> Wal.invalid reason
            | Ok row ->
                let value = transform row
                newTable.KeyCodec.Encode(newTable.KeyOf value) |> Array.copy, newTable.RowCodec.Encode value |> Array.copy
        register oldTable.Owner oldTable.Name (Convert(newTable.Name, convert))

    /// Preserve delivery identity and the position counter while upgrading pending payloads.
    member this.TransformOutbox(source: Outbox<'T>, target: Outbox<'U>, transform: 'T -> 'U) =
        this.Transform(source.Table, target.Table, function
            | Watermark n -> Watermark n
            | Pending m -> Pending { Position = m.Position; EventId = m.EventId; Payload = transform m.Payload })

    member _.Drop(table: Table<'K,'T>) = register table.Owner table.Name Drop

    member _.ValidateAsync(backup, ?options) =
        run backup None (defaultArg options MigrationOptions.Default)

    member _.MigrateAsync(backup, work, destination, ?options) =
        run backup (Some(work,destination)) (defaultArg options MigrationOptions.Default)

type TableDelta = { Added: int; Changed: int; Deleted: int }

type RollbackReport =
    { Baseline: BackupInfo
      Preserved: BackupInfo
      Changes: Map<string, TableDelta> }

[<RequireQualifiedAccess>]
module Migration =
    let private diff (before: Map<byte[],byte[]>) (after: Map<byte[],byte[]>) =
        let mutable added, changed, deleted = 0, 0, 0
        for KeyValue(key, row) in after do
            match before.TryFind key with
            | None -> added <- added + 1
            | Some old when old <> row -> changed <- changed + 1
            | _ -> ()
        for key in before.Keys do
            if not (after.ContainsKey key) then deleted <- deleted + 1
        { Added = added; Changed = changed; Deleted = deleted }

    /// Stop admission at the application first. Keep a verified full image,
    /// including deletes and request history, before routing back to the old DB.
    let prepareRollbackAsync (schema: Schema) baseline destination
                             (capture: string -> Task<Result<BackupReport,'Error>>) = task {
        let _, tables = schema.Freeze(false)
        Batches.separate baseline destination
        Batches.separate destination baseline
        let read path = Task.Run(fun () -> Archive.read tables path CancellationToken.None)
        let! original = read baseline
        let! result = capture destination
        match result with
        | Error error -> return Error error
        | Ok report ->
            let! current = read destination
            if current.Info <> report.Info || current.Formats <> original.Formats then
                Wal.invalid "Preserved backup is inconsistent with the capture or baseline formats."
            if current.Info.SourceClusterId.IsNone && current.Info.Position < original.Info.Position then
                Wal.invalid "Preserved database predates the migration."
            let changes =
                original.Info.TableRows |> Map.map (fun name _ ->
                    diff (State.rowsFor original.Root.Rows name) (State.rowsFor current.Root.Rows name))
            return Ok { Baseline = original.Info; Preserved = current.Info; Changes = changes }
    }
