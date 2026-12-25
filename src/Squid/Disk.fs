namespace Squid

open System
open System.Collections.Generic
open System.IO
open System.Security.Cryptography
open System.Threading

// Immutable locations avoid invalidation races: neither a replacement nor a
// checkpoint can reuse a cache key still visible to an older snapshot.
type private Address = ValueTuple<Guid,int64,byte[]>
type private Cached = LinkedListNode<Address * byte[]>

type internal DiskCache(capacity: int64) =
    let lru = LinkedList<Address * byte[]>()
    let entries = Dictionary<Address,Cached>(HashIdentity.Structural)
    let mutable used, hits, misses = 0L, 0L, 0L
    // Charge metadata too so empty rows cannot grow the cache without limit.
    let cost (struct (_,_,key): Address) (row: byte[]) = key.LongLength + row.LongLength + 128L

    member _.Status = lock lru (fun () ->
        { CapacityBytes = capacity; UsedBytes = used; Entries = entries.Count
          Hits = hits; Misses = misses })

    member _.Clear() =
        lock lru (fun () ->
            entries.Clear()
            lru.Clear()
            used <- 0L)

    member _.Read(address, load: unit -> byte[] option) =
        let cached = lock lru (fun () ->
            match entries.TryGetValue address with
            | true, node ->
                hits <- hits + 1L
                lru.Remove node
                lru.AddFirst node
                Some (snd node.Value)
            | _ ->
                misses <- misses + 1L
                None)
        match cached with
        | Some _ -> cached
        | None ->
          match load () with
          | None -> None
          | Some row ->
            let size = cost address row
            if size <= capacity then
                lock lru (fun () ->
                    if not (entries.ContainsKey address) then
                        while used > capacity - size do
                            let key, victim = lru.Last.Value
                            entries.Remove key |> ignore
                            lru.RemoveLast()
                            used <- used - cost key victim
                        entries.Add(address, lru.AddFirst((address,row)))
                        used <- used + size)
            Some row

type internal Location = { Offset: int64; Length: int; Digest: byte[] }
type internal DiskValue = Pending of byte[] | Stored of Location

/// A disposable projection of the verified snapshot and WAL. Only the writer
/// appends. Readers use positional I/O and never share a stream position.
type internal DiskFile(directory: string, cache: DiskCache) =
    let id = Guid.NewGuid()
    let create suffix =
        let path = Path.Combine(directory, id.ToString("N") + suffix)
        File.OpenHandle(path, FileMode.CreateNew, FileAccess.ReadWrite, FileShare.None,
                        FileOptions.RandomAccess ||| FileOptions.DeleteOnClose)
    let data = create ".disk-data"
    let index =
        try create ".disk-index"
        with _ -> data.Dispose(); reraise ()
    let mutable owners = 1
    let mutable tail = 0L
    let mutable count = 0
    let mutable lastKey : byte[] option = None

    let read handle offset length =
        let bytes = Array.zeroCreate<byte> length
        let mutable n = 0
        while n < length do
            let copied = RandomAccess.Read(handle, bytes.AsSpan(n), offset + int64 n)
            if copied = 0 then raise (EndOfStreamException "Truncated disk projection.")
            n <- n + copied
        bytes

    let checkedRead location =
        let bytes = read data location.Offset location.Length
        if not (SHA256.HashData(bytes).AsSpan().SequenceEqual(location.Digest)) then
            raise (InvalidDataException "Disk projection checksum mismatch.")
        bytes

    let append (bytes: byte[]) =
        let offset = tail
        RandomAccess.Write(data, bytes, offset)
        tail <- tail + max 1L bytes.LongLength
        { Offset = offset; Length = bytes.Length; Digest = SHA256.HashData bytes }

    // Fixed-size directory: data offset, key/row lengths and their two digests.
    let entry i =
        let bytes = read index (80L * int64 i) 80
        let offset = BitConverter.ToInt64(bytes,0)
        let k, r = BitConverter.ToInt32(bytes,8), BitConverter.ToInt32(bytes,12)
        if offset < 0L || k < 0 || r < 0 || k > 67108864 || r > 67108864 then
            raise (InvalidDataException "Invalid disk projection entry.")
        let key = checkedRead { Offset = offset; Length = k; Digest = bytes[16..47] }
        key, { Offset = offset + max 1L (int64 k); Length = r; Digest = bytes[48..79] }

    member _.Pin() = Interlocked.Increment(&owners) |> ignore
    member _.Release() =
        if Interlocked.Decrement(&owners) = 0 then
            index.Dispose()
            data.Dispose()

    member _.AddBase(key, row) =
        if lastKey |> Option.exists (fun last -> compare last key >= 0) then
            raise (InvalidDataException "Duplicate or unordered primary key in disk snapshot.")
        let k, r = append key, append row
        let record = Array.concat [BitConverter.GetBytes k.Offset; BitConverter.GetBytes k.Length
                                   BitConverter.GetBytes r.Length; k.Digest; r.Digest]
        RandomAccess.Write(index,record,80L * int64 count)
        lastKey <- Some key
        count <- count + 1

    member _.Count = count
    member _.Append row = append row
    member _.Read location =
        cache.Read(struct (id,location.Offset,Array.empty), fun () -> Some (checkedRead location))
    member this.ReadBase key =
        // Base keys are immutable within a generation. A hit skips the
        // binary search too. The caller checks replacements/tombstones first.
        cache.Read(struct (id,-1L,key), fun () -> this.Find key |> Option.map checkedRead)
    member _.ReadUncached location = checkedRead location
    member _.Entries = seq { for i in 0..count-1 -> entry i }

    member _.Find(key: byte[]) =
        let mutable lo, hi = 0, count - 1
        let mutable result = None
        while lo <= hi && result.IsNone do
            let mid = lo + (hi - lo) / 2
            let other, location = entry mid
            let order = compare key other
            if order = 0 then result <- Some location
            elif order < 0 then hi <- mid - 1
            else lo <- mid + 1
        result

// The sorted base lives on disk. Only keys touched since the checkpoint
// have an in-memory overlay. Tombstones shadow any matching base entry.
type internal DiskTable =
    { File: DiskFile
      Delta: Map<byte[],DiskValue option>
      Adjustment: int }
    member this.Count = this.File.Count + this.Adjustment
    member private this.Lookup key =
        match this.Delta.TryFind key with
        | Some value -> value
        | None -> this.File.Find key |> Option.map Stored
    member this.TryGet key =
        match this.Delta.TryFind key with
        | Some (Some (Pending row)) -> Some row
        | Some (Some (Stored loc)) -> this.File.Read loc
        | Some None -> None
        | None -> this.File.ReadBase key
    member this.Change(key, value) =
        let existed = this.Lookup key |> Option.isSome
        let diff = if existed = Option.isSome value then 0 elif existed then -1 else 1
        { this with Delta = this.Delta.Add(key, value); Adjustment = this.Adjustment + diff }

    // Checkpoints and backups stream a sorted merge without polluting the LRU.
    member this.Entries = seq {
        use updates = (Map.toSeq this.Delta).GetEnumerator()
        let mutable more = updates.MoveNext()
        let emit () =
            let key, value = updates.Current
            match value with
            | Some (Stored loc) -> Some (key, this.File.ReadUncached loc)
            | Some (Pending row) -> Some (key, row)
            | None -> None
        for key, loc in this.File.Entries do
            while more && compare (fst updates.Current) key < 0 do
                match emit () with Some pair -> yield pair | None -> ()
                more <- updates.MoveNext()
            if more && fst updates.Current = key then
                match emit () with Some pair -> yield pair | None -> ()
                more <- updates.MoveNext()
            else yield key, this.File.ReadUncached loc
        while more do
            match emit () with Some pair -> yield pair | None -> ()
            more <- updates.MoveNext()
    }

module internal DiskTables =
    let pin (tables: Map<string,DiskTable>) =
        for table in tables.Values do table.File.Pin()
    let release (tables: Map<string,DiskTable>) =
        for table in tables.Values do table.File.Release()

    let create directory cache (tables: Map<string,Definition>) =
        let mutable result = Map.empty
        try
            for KeyValue(name, definition) in tables do
                if definition.Storage = Disk then
                    let file = DiskFile(directory, cache)
                    result <- result.Add(name,{ File = file; Delta = Map.empty; Adjustment = 0 })
            result
        with _ ->
            release result
            reraise ()
