#r "../src/Squid/bin/Debug/net10.0/Squid.dll"

open Squid

type Product = { Id: int; Department: string; Code: string; Price: int }

let schema = Schema()
let products =
    schema.DefineSet("products", Memory, 1, (fun p -> p.Id), Codec.orderedInt32, Codec.json<Product>)
let prices =
    schema.DefineIndex(products, "department-price", (fun p -> p.Department, p.Price),
                       Codec.pair Codec.string Codec.orderedInt32, 1)
let codes = schema.DefineUniqueIndex(products, "code", (fun p -> p.Code), Codec.string, 1)

let require = function
    | Ok x -> x
    | Error e -> failwithf "%A" e

let run (db: IDatabase) = task {
    let apple = { Id = 1; Department = "fruit"; Code = "A"; Price = 255 }
    let pear = { apple with Id = 2; Code = "B"; Price = 256 }
    let! inserted = db.Transact(fun tx ->
        tx.Put(products, pear)
        tx.Put(products, apple)
        Ok () : Result<unit,unit>)
    require inserted

    let range = KeyRange.halfOpen ("fruit", 200) ("fruit", 300)
    use cursor = db.OpenIndexCursor(prices, range) |> require
    let first = cursor.ReadPage 1 |> require

    let! changed = db.Transact(fun tx ->
        tx.Put(products, { pear with Price = 350 })
        Ok () : Result<unit,unit>)
    require changed

    let last = cursor.ReadPage 1 |> require
    let original = Array.append first.Items last.Items
    if original <> [|apple; pear|] || last.HasMore then failwith "Unexpected page contents"
    printfn "Original prices %A" (original |> Array.map _.Price)

    let! duplicate = db.Transact(fun tx ->
        tx.Put(products, { apple with Id = 3 })
        Ok () : Result<unit,unit>)
    match duplicate with
    | Error (Failed (UniqueViolation(table, index))) -> printfn "Duplicate rejected by %s.%s" table index
    | result -> failwithf "Unexpected result %A" result

    let current, total = db.Read(fun view ->
        view.FindRange(prices, range, 10),
        view.Fold(products, 0, fun sum row -> sum + row.Price)) |> require
    if current <> [|apple|] || total <> 605 then failwith "Unexpected current state"
    printfn "Current prices in range %A, total for all products %d" (current |> Array.map _.Price) total
}

let db = Db.openMemory schema
try (run db).GetAwaiter().GetResult()
finally db.DisposeAsync().AsTask().GetAwaiter().GetResult()
