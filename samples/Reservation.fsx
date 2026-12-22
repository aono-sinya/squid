#r "../src/Squid/bin/Debug/net10.0/Squid.dll"

open System
open Squid

type Stock = { Sku: string; Available: int }
type Reservation = { Id: Guid; Sku: string }
type ReserveError = UnknownSku | OutOfStock | IdConflict

let schema = Schema()
let stocks =
    schema.DefineSet("stocks", Memory, 1, (fun (s: Stock) -> s.Sku), Codec.string, Codec.json<Stock>)
let reservations =
    schema.DefineSet("reservations", Memory, 1, (fun r -> r.Id), Codec.guid, Codec.json<Reservation>)

let reserve (db: IDatabase) (request: Reservation) =
    db.Transact(fun tx ->
        match tx.TryGet(reservations, request.Id) with
        | Some prior when prior = request -> Ok prior
        | Some _ -> Error IdConflict
        | None ->
            match tx.TryGet(stocks, request.Sku) with
            | None -> Error UnknownSku
            | Some s when s.Available <= 0 -> Error OutOfStock
            | Some s ->
                tx.Put(stocks, { s with Available = s.Available - 1 })
                tx.Put(reservations, request)
                Ok request)

let run (db: IDatabase) = task {
    let stock = { Sku = "apple"; Available = 1 }
    let! initialized = db.Transact(fun tx ->
        tx.Put(stocks, stock)
        Ok () : Result<unit, unit>)
    match initialized with
    | Error error -> failwithf "Initial stock failed: %A" error
    | Ok () -> ()

    let request = { Id = Guid.NewGuid(); Sku = stock.Sku }
    let! first = reserve db request
    let! replay = reserve db request
    let! second = reserve db { request with Id = Guid.NewGuid() }
    let remaining = db.Read(fun view -> view.TryGet(stocks, stock.Sku))
    printfn "First: %A\nReplay: %A\nSecond: %A\nStock: %A" first replay second remaining
}

let db = Db.openMemory schema
try
    run db |> fun work -> work.GetAwaiter().GetResult()
finally
    db.DisposeAsync().AsTask().GetAwaiter().GetResult()
