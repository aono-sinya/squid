module Squid.DiskBench

open System
open System.Diagnostics
open System.IO
open Squid

let private rows = 16384
let private rowSize = 2048
let private budget = 1024L * 1024L
let private require = function Ok x -> x | Error e -> failwithf "Database error: %A" e

let private schemaFor storage =
    let schema = Schema()
    let key (row: byte[]) = BitConverter.ToInt32(row,0)
    let table = schema.DefineSet("blobs",storage,1,key,Codec.orderedInt32,Codec.bytes)
    schema,table

let private value (id: int) (revision: int) =
    let row = Array.create rowSize (byte (id % 251))
    BitConverter.GetBytes(id).CopyTo(row,0)
    BitConverter.GetBytes(revision).CopyTo(row,4)
    row

let private populate path = task {
    let schema,table = schemaFor Disk
    use! db = Db.openAsync schema path
    for start in 0..256..rows-1 do
        let! result = db.Transact(fun tx ->
            for i in start..start+255 do tx.Put(table,value i 0)
            Ok () : Result<unit,unit>)
        require result
    let! saved = db.CheckpointAsync()
    require saved
    // Leave one small committed frame for replay on every open.
    let! updated = db.Transact(fun tx ->
        for i in 0..31 do tx.Put(table,value i 1)
        Ok () : Result<unit,unit>)
    require updated
}

let private heap () =
    GC.Collect(GC.MaxGeneration,GCCollectionMode.Forced,true,true)
    let info = GC.GetGCMemoryInfo GCKind.FullBlocking
    info.HeapSizeBytes - info.FragmentedBytes

let private trial path round storage = task {
    let schema,table = schemaFor storage
    let options = { DatabaseOptions.Default with DiskCacheBytes = budget }
    heap () |> ignore
    let start = Stopwatch.GetTimestamp()
    use! db = Db.openAsyncWithOptions options schema path
    let reopen = Stopwatch.GetElapsedTime(start).TotalMilliseconds
    if db.Status.TableRows[table.Name] <> rows then failwith "Unexpected row count"
    let read id =
        let stamp = Stopwatch.GetTimestamp()
        let actual = db.Read(fun view -> view.TryGet(table,id)) |> require |> Option.get
        let elapsed = Stopwatch.GetElapsedTime(stamp).TotalMilliseconds
        let expected = value id (if id < 32 then 1 else 0)
        if not (actual.AsSpan().SequenceEqual(expected)) then failwithf "Mismatch at key %d" id
        elapsed
    let p99 count key =
        let samples = Array.init count (fun i -> read (key i))
        Array.sortInPlace samples
        samples[int (ceil (0.99 * float count)) - 1]
    for id in 0..127 do read id |> ignore
    let spread = p99 rows (fun i -> (i * 7919) % rows)
    for id in 0..127 do read id |> ignore
    let hot = p99 10000 (fun i -> i % 128)
    let live = heap ()
    let cache =
        match db.Status.DiskCache with
        | Some c ->
            if c.UsedBytes > budget || c.Hits < 10000L || c.Misses < 1L then
                failwithf "Unexpected cache behavior: %A" c
            string c.UsedBytes
        | None -> ""
    printfn "%d,%A,%d,%d,%d,%s,%.6f,%.6f,%.3f" round storage rows rowSize live cache spread hot reopen
}

let run () =
    let dir = Directory.CreateTempSubdirectory("squid-disk-bench-")
    try
        (populate dir.FullName).GetAwaiter().GetResult()
        printfn "round,storage,rows,row_bytes,heap_bytes,cache_bytes,spread_p99_ms,hot_p99_ms,restart_ms"
        for round in 1..3 do
            for storage in (if round % 2 = 0 then [Durable;Disk] else [Disk;Durable]) do
                (trial dir.FullName round storage).GetAwaiter().GetResult()
        0
    finally
        for file in dir.GetFiles() do file.Delete()
        dir.Delete()
