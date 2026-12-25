namespace Squid

open System
open System.IO
open System.Text
open System.Security.Cryptography

/// All integer fields are little-endian. A record is table, key, value; -1 means deletion.
module internal Wal =
    let utf8 = UTF8Encoding(false, true)
    let limit = 64 * 1024 * 1024
    let invalid message = raise (InvalidDataException message)

    let bytes (write: BinaryWriter -> unit) =
        use stream = new MemoryStream()
        use writer = new BinaryWriter(stream, utf8)
        write writer
        stream.ToArray()

    let private writeBlock (writer: BinaryWriter) (data: byte[]) =
        writer.Write data.Length
        writer.Write data

    let private readBlock (reader: BinaryReader) length =
        let stream = reader.BaseStream
        if length < 0 || length > limit || int64 length > stream.Length - stream.Position then
            invalid "Invalid record length."
        reader.ReadBytes length

    let writeChange (writer: BinaryWriter) (name: string) key value =
        writeBlock writer (utf8.GetBytes name)
        writeBlock writer key
        match value with
        | Some data -> writeBlock writer data
        | None -> writer.Write(-1)

    let readChange (reader: BinaryReader) (tables: Map<string, Definition>) =
        let name = utf8.GetString(readBlock reader (reader.ReadInt32()))
        match tables.TryFind name with
        | Some definition when definition.Storage <> Storage.Memory -> ()
        | _ -> invalid $"Unknown durable table: {name}"
        let key = readBlock reader (reader.ReadInt32())
        let length = reader.ReadInt32()
        let value = if length = -1 then None else Some (readBlock reader length)
        (name, key), value

    let payload (changes: State.ChangeSet) =
        bytes (fun writer ->
            for KeyValue((table, key), value) in changes do
                let size = 12L + int64 (utf8.GetByteCount table) + key.LongLength
                           + (match value with Some row -> row.LongLength | None -> 0L)
                if writer.BaseStream.Position + size > int64 limit then
                    invalid "Encoded transaction exceeds the 64 MiB WAL limit."
                writeChange writer table key value)

    let private prefix (sequence: int64) =
        bytes (fun writer ->
            writer.Write("SQW1"B)
            writer.Write sequence)

    // Prepare and validate before touching the log. A failure here is a definite abort.
    let prepare sequence changes =
        let body = payload changes
        let header = bytes (fun writer ->
            writer.Write(prefix sequence)
            writer.Write body.Length)
        [| header; SHA256.HashData header; body; SHA256.HashData body |]

    let write (log: FileStream) (frame: byte[][]) =
        for block in frame do log.Write(block, 0, block.Length)

    let writeSynced (log: FileStream) frame =
        write log frame
        log.Flush(true)

    let sync (log: FileStream) =
        let started = Metrics.start Metrics.walSync
        log.Flush(true)
        Metrics.finish Metrics.walSync started

    let decode tables body =
        use stream = new MemoryStream(body, false)
        use reader = new BinaryReader(stream, utf8)
        let mutable changes = Map.empty
        while stream.Position < stream.Length do
            let key, value = readChange reader tables
            if Map.containsKey key changes then invalid "Duplicate key in WAL frame."
            changes <- Map.add key value changes
        changes

    // A partial tail can be discarded only if its available header matches the expected frame.
    let private tryRead (reader: BinaryReader) sequence =
        let expected = prefix sequence
        let start = reader.ReadBytes expected.Length
        if not (expected.AsSpan(0, start.Length).SequenceEqual(start)) then
            invalid $"Invalid WAL signature or sequence at {sequence}."
        let length = reader.ReadBytes 4
        if length.Length < 4 then None
        else
            let size = System.Buffers.Binary.BinaryPrimitives.ReadInt32LittleEndian(length)
            if size < 12 || size > limit then invalid "Invalid WAL frame length."
            let digest = SHA256.HashData(Array.append start length)
            let check = reader.ReadBytes digest.Length
            if not (digest.AsSpan(0, check.Length).SequenceEqual(check)) then
                invalid "WAL header checksum mismatch."
            let stream = reader.BaseStream
            if check.Length < digest.Length || stream.Length - stream.Position < int64 size then None
            else
                let body = reader.ReadBytes size
                let digest = SHA256.HashData body
                let check = reader.ReadBytes digest.Length
                if not (digest.AsSpan(0, check.Length).SequenceEqual(check)) then
                    invalid "WAL payload checksum mismatch."
                if check.Length < digest.Length then None else Some body

    let replay (log: FileStream) tables sequence snapshot =
        use reader = new BinaryReader(log, utf8, true)
        let mutable root = snapshot
        let mutable last = sequence
        while log.Position < log.Length do
            let offset = log.Position
            match tryRead reader (last + 1L) with
            | None ->
                log.SetLength offset
                log.Position <- offset
                log.Flush(true)
            | Some body ->
                root <- State.apply root (decode tables body)
                last <- last + 1L
        root, last
