module Squid.Tests.IndexTests

open System
open System.Threading
open System.Threading.Tasks
open Xunit
open Squid
open Squid.Tests.PersistenceTests

type Product = { Id: int; Category: string; Count: int }

let private equal expected actual =
    if expected <> actual then failwithf "Expected %A, got %A" expected actual

let private define storage =
    let schema = Schema()
    let products = schema.DefineSet("products", storage, 1, (fun p -> p.Id), Codec.int32, Codec.json<Product>)
    schema, products

let private indexed storage =
    let schema, products = define storage
    let category = schema.DefineIndex(products, "category", (fun p -> p.Category), Codec.string)
    let available = schema.DefineIndex(products, "count", (fun p -> p.Count), Codec.int32)
    schema, products, category, available

let private apple = { Id = 1; Category = "果物"; Count = 3 }
let private pear = { apple with Id = 2; Count = 4 }

[<Fact>]
let ``indexes track pending inserts, repeated changes and deletions across duplicate values`` () = task {
    let schema, products, category, count = indexed Memory
    use db = Db.openMemory schema
    let updated = { apple with Category = "sale"; Count = 4 }
    do! commit db (fun tx ->
        equal [||] (tx.Scan products)
        tx.Put(products, pear)
        tx.Put(products, apple)
        tx.Put(products, apple)
        equal [| apple; pear |] (tx.Find(category, "果物"))
        tx.Put(products, updated)
        equal [| pear |] (tx.Find(category, "果物"))
        equal [||] (tx.Find(count, 3))
        equal [| updated; pear |] (tx.Find(count, 4))
        tx.Delete(products, pear.Id)
        tx.Delete(products, pear.Id)
        equal [||] (tx.Find(category, "果物"))
        equal [| updated |] (tx.Scan products))
    equal (Ok [| updated |]) (db.Read(fun v -> v.Find(category, "sale")))
    equal (Ok [| updated |]) (db.Read(fun v -> v.Find(count, 4)))
}

[<Fact>]
let ``aborted or failed updates leave old memberships intact`` () = task {
    let schema, products, category, _ = indexed Memory
    schema.DefineIndex(products, "checked", (fun p ->
        if p.Count < 0 then failwith "negative count"
        p.Count), Codec.int32) |> ignore
    use db = Db.openMemory schema
    do! commit db (fun tx -> tx.Put(products, apple))
    let! aborted = db.Transact(fun tx ->
        tx.Delete(products, apple.Id)
        tx.Put(products, pear)
        Error "cancel" : Result<unit, _>)
    equal (Error (Aborted "cancel")) aborted
    let! failed = db.Transact(fun tx ->
        tx.Put(products, pear)
        try tx.Put(products, { apple with Count = -1; Category = "other" })
        with _ -> ()
        Ok () : Result<unit, unit>)
    match failed with
    | Error (Failed (CodecError message)) -> Assert.Contains("products.checked", message)
    | other -> failwithf "Unexpected result %A" other
    equal (Ok ([| apple |], [||], [| apple |])) (db.Read(fun v ->
        v.Find(category, apple.Category), v.Find(category, "other"), v.Scan products))
}

[<Fact>]
let ``schema boundaries, duplicate names and view lifetime apply to indexed operations`` () = task {
    let schema, products, category, _ = indexed Memory
    let _, other, foreign, _ = indexed Memory
    let add table name =
        schema.DefineIndex(table, name, (fun p -> p.Count), Codec.int32) |> ignore
    Assert.Throws<ArgumentException>(fun () -> add products "category") |> ignore
    Assert.Throws<ArgumentException>(fun () -> add other "new") |> ignore
    let second = schema.DefineSet("second", Memory, 1, (fun p -> p.Id), Codec.int32, Codec.json<Product>)
    add second "category"
    use db = Db.openMemory schema
    Assert.Throws<InvalidOperationException>(fun () -> add products "late") |> ignore
    equal (Error InvalidTable) (db.Read(fun v -> v.Find(foreign, "x")))
    equal (Error InvalidTable) (db.Read(fun v -> v.Scan other))
    let! invalid = db.Transact(fun tx ->
        tx.Put(products, pear)
        try tx.Find(foreign, "x") |> ignore with _ -> ()
        Ok () : Result<unit, unit>)
    equal (Error (Failed InvalidTable)) invalid
    equal (Ok [||]) (db.Read(fun v -> v.Scan products))
    match db.Read id with
    | Error error -> failwithf "%A" error
    | Ok view ->
        Assert.Throws<InvalidOperationException>(fun () -> view.Find(category, "x") |> ignore) |> ignore
        Assert.Throws<InvalidOperationException>(fun () -> view.Scan products |> ignore) |> ignore
}

[<Fact>]
let ``find decodes only matching rows and callers cannot mutate keys or results`` () = task {
    let schema = Schema()
    let mutable decoded = 0
    let codec = { Codec.bytes with Decode = fun bytes -> decoded <- decoded + 1; Ok bytes }
    let table = schema.DefineSet("bytes", Memory, 1, id, Codec.bytes, codec)
    let scratch = [| 0uy |]
    let byValue = schema.DefineIndex(table, "value", (fun row ->
        scratch[0] <- row[0]
        scratch), Codec.bytes)
    use db = Db.openMemory schema
    do! commit db (fun tx ->
        for n in 0uy..99uy do tx.Put(table, [| n |]))
    scratch[0] <- 200uy
    decoded <- 0
    let lookup () = db.Read(fun v -> v.Find(byValue, [| 4uy |]))
    match lookup () with
    | Ok [| item |] -> item[0] <- 0uy
    | other -> failwithf "Unexpected result %A" other
    equal 1 decoded
    equal (Ok [||]) (db.Read(fun v -> v.Find(byValue, [| 200uy |])))
    equal 1 decoded
    equal (Ok [| [| 4uy |] |]) (lookup ())
}

[<Fact>]
let ``a concurrent commit cannot mix index and row versions inside a read`` () = task {
    let schema, products, category, _ = indexed Memory
    use db = Db.openMemory schema
    do! commit db (fun tx -> tx.Put(products, apple))
    use active = new ManualResetEventSlim()
    use committed = new ManualResetEventSlim()
    let read (view: IReadView) = view.Find(category, apple.Category), view.Scan products
    let reader = Task.Run(fun () ->
        db.Read(fun view ->
            active.Set()
            Assert.True(committed.Wait(TimeSpan.FromSeconds 10.))
            read view))
    Assert.True(active.Wait(TimeSpan.FromSeconds 10.))
    let changed = { apple with Category = "new" }
    do! commit db (fun tx -> tx.Put(products, changed))
    committed.Set()
    let! previous = reader
    equal (Ok ([| apple |], [| apple |])) previous
    equal (Ok ([||], [| changed |])) (db.Read read)
}

[<Fact>]
let ``indexes can be added to existing files and failed rebuild releases the lease`` () = task {
    use dir = new TempDb()
    let schema, products = define Durable
    let! db = Db.openAsync schema dir.Path
    do! commit db (fun tx -> tx.Put(products, apple); tx.Put(products, pear))
    let! saved = db.CheckpointAsync()
    equal (Ok ()) saved
    let updated = { apple with Category = "other" }
    do! commit db (fun tx -> tx.Delete(products, pear.Id); tx.Put(products, updated))
    do! db.DisposeAsync()

    let broken, table = define Durable
    broken.DefineIndex(table, "bad", (fun _ -> failwith "invalid"), Codec.int32) |> ignore
    let! error = Assert.ThrowsAsync<InvalidOperationException>(Func<Task>(fun () -> Db.openAsync broken dir.Path))
    Assert.Contains("products.bad", error.Message)
    let next, table, category, _ = indexed Durable
    use! recovered = Db.openAsync next dir.Path
    equal (Ok ([||], [| updated |], [| updated |])) (recovered.Read(fun v ->
        v.Find(category, "果物"), v.Find(category, "other"), v.Scan table))
}

[<Fact>]
let ``index and scan agree after random transactions, checkpoints and restarts`` () = task {
    use dir = new TempDb()
    let random = Random 273
    let groups = [| ""; "a"; "b"; "果物" |]
    for cycle in 1..4 do
        let schema, products, category, count = indexed Durable
        use! db = Db.openAsync schema dir.Path
        let check (view: IReadView) =
            let rows = view.Scan products
            for group in groups do
                equal (rows |> Array.filter (fun p -> p.Category = group)) (view.Find(category, group))
            for quantity in 0..4 do
                equal (rows |> Array.filter (fun p -> p.Count = quantity)) (view.Find(count, quantity))
        equal (Ok ()) (db.Read check)
        for batch in 1..12 do
            let! result = db.Transact(fun tx ->
                for _ in 1..10 do
                    let key = random.Next 24
                    if random.Next(4) = 0 then tx.Delete(products, key)
                    else
                        let item = { Id = key; Category = groups[random.Next groups.Length]; Count = random.Next 5 }
                        tx.Put(products, item)
                check tx
                if batch % 5 = 0 then Error () else Ok ())
            equal (if batch % 5 = 0 then Error (Aborted ()) else Ok ()) result
            equal (Ok ()) (db.Read check)
            if batch = 7 then
                let! saved = db.CheckpointAsync()
                equal (Ok ()) saved
}
