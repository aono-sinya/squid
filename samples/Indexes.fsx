#r "../src/Squid/bin/Debug/net10.0/Squid.dll"

open Squid

type Product = { Id: int; Name: string; Category: string }

let schema = Schema()
let products =
    schema.DefineSet("products", Memory, 1, (fun p -> p.Id), Codec.int32, Codec.json<Product>)
let byCategory = schema.DefineIndex(products, "category", (fun p -> p.Category), Codec.string)

let apple = { Id = 1; Name = "apple"; Category = "fruit" }
let pear = { Id = 2; Name = "pear"; Category = "fruit" }
let names (view: IReadView) =
    view.Find(byCategory, "fruit") |> Array.map _.Name

let require = function
    | Ok result -> result
    | Error error -> failwithf "%A" error

let run (db: IDatabase) = task {
    let! seeded = db.Transact(fun tx ->
        tx.Put(products, apple)
        tx.Put(products, pear)
        Ok () : Result<unit, unit>)
    require seeded
    printfn "Before: %A" (db.Read names |> require)

    let! changed = db.Transact(fun tx ->
        tx.Put(products, { pear with Category = "sale" })
        Ok (names tx) : Result<_, unit>)
    printfn "Inside transaction: %A" (require changed)

    let found, scanned = db.Read(fun view ->
        let all = view.Scan products
        view.Find(byCategory, "fruit"), (all |> Array.filter (fun p -> p.Category = "fruit"))) |> require
    if found <> scanned then failwith "Index and scan disagree"
    printfn "After commit: %A" (found |> Array.map _.Name)
}

let db = Db.openMemory schema
try (run db).GetAwaiter().GetResult()
finally db.DisposeAsync().AsTask().GetAwaiter().GetResult()
