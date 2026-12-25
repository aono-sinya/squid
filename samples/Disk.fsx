#r "../src/Squid/bin/Debug/net10.0/Squid.dll"

open System.IO
open Squid

type Stock = { Sku: string; Available: int }

let schema = Schema()
let stocks = schema.DefineSet("stocks", Disk, 1, (fun s -> s.Sku), Codec.string, Codec.json<Stock>)
let settings = { DatabaseOptions.Default with DiskCacheBytes = 1024L * 1024L }
let require = function Ok value -> value | Error error -> failwithf "%A" error

let withDatabase directory action =
    let db = (Db.openAsyncWithOptions settings schema directory).GetAwaiter().GetResult()
    try action db
    finally db.DisposeAsync().AsTask().GetAwaiter().GetResult()

let read (db: IDatabase) =
    db.Read(fun view -> view.TryGet(stocks,"apple")) |> require |> Option.get

let directory = Directory.CreateTempSubdirectory("squid-disk-demo-")
try
    withDatabase directory.FullName (fun db ->
        let write = db.Transact(fun tx ->
            tx.Put(stocks, { Sku = "apple"; Available = 5 })
            Ok () : Result<unit,unit>)
        write.GetAwaiter().GetResult() |> require
        db.CheckpointAsync().GetAwaiter().GetResult() |> require
        printfn "Stock: %A" (read db)
        printfn "Repeated lookup: %A" (read db)
        printfn "Cache: %A" db.Status.DiskCache
        let reserve = db.Transact(fun tx ->
            let row = tx.TryGet(stocks,"apple") |> Option.get
            tx.Put(stocks, { row with Available = row.Available - 1 })
            Ok () : Result<unit,unit>)
        reserve.GetAwaiter().GetResult() |> require
        if (read db).Available <> 4 then failwith "Stale cache entry")
    withDatabase directory.FullName (fun db ->
        let recovered = read db
        if recovered.Available <> 4 then failwith "Recovery mismatch"
        printfn "After WAL replay: %A" recovered)
finally
    for file in directory.GetFiles() do file.Delete()
    directory.Delete()
