module Squid.Tests.DatabaseTests

open System
open System.Threading
open System.Threading.Tasks
open Squid
open Xunit

type Stock = { Sku: string; Available: int }
type Reservation = { Id: Guid; Sku: string; Quantity: int }

let private equal expected actual =
    if expected <> actual then failwithf "Expected %A, got %A" expected actual

let private wait (signal: ManualResetEventSlim) =
    Assert.True(signal.Wait(TimeSpan.FromSeconds 10.), "Timed out waiting for test synchronization")

let private tables () =
    let schema = Schema()
    let stocks =
        schema.DefineSet("stocks", Memory, 1, (fun (s: Stock) -> s.Sku), Codec.string, Codec.json<Stock>)
    let reservations =
        schema.DefineSet("reservations", Memory, 1, (fun r -> r.Id), Codec.guid, Codec.json<Reservation>)
    schema, stocks, reservations

let private stock = { Sku = "リンゴ"; Available = 1 }
let private request () = { Id = Guid.NewGuid(); Sku = stock.Sku; Quantity = 1 }

let private commit (db: IDatabase) action = task {
    let! result = db.Transact(fun tx -> action tx; Ok () : Result<unit, unit>)
    equal (Ok ()) result
}

[<Fact>]
let ``set supports replacing, deleting and reading pending changes`` () = task {
    let schema, stocks, _ = tables ()
    use db = Db.openMemory schema
    let updated = { stock with Available = 2 }
    do! commit db (fun tx ->
        equal None (tx.TryGet(stocks, stock.Sku))
        tx.Put(stocks, stock)
        equal (Some stock) (tx.TryGet(stocks, stock.Sku))
        tx.Put(stocks, updated)
        equal (Some updated) (tx.TryGet(stocks, stock.Sku))
        tx.Delete(stocks, stock.Sku)
        equal None (tx.TryGet(stocks, stock.Sku))
        tx.Put(stocks, updated))
    equal (Ok (Some updated)) (db.Read(fun v -> v.TryGet(stocks, stock.Sku)))
    do! commit db (fun tx ->
        tx.Delete(stocks, stock.Sku)
        tx.Delete(stocks, stock.Sku)
        equal None (tx.TryGet(stocks, stock.Sku)))
    equal (Ok None) (db.Read(fun v -> v.TryGet(stocks, stock.Sku)))
}

[<Fact>]
let ``business errors and exceptions roll back both tables without stopping the writer`` () = task {
    let schema, stocks, reservations = tables ()
    use db = Db.openMemory schema
    let r = request ()
    do! commit db (fun tx -> tx.Put(stocks, stock))
    let change (tx: ITransaction) =
        tx.Delete(stocks, stock.Sku)
        tx.Put(reservations, r)
    let read () = db.Read(fun v -> v.TryGet(stocks, stock.Sku), v.TryGet(reservations, r.Id))
    let! aborted = db.Transact(fun tx -> change tx; Error "rejected" : Result<unit, _>)
    equal (Error (Aborted "rejected")) aborted
    equal (Ok (Some stock, None)) (read ())
    let! failed = db.Transact(fun tx -> change tx; failwith "oops" : Result<unit, unit>)
    match failed with
    | Error (Failed (CallbackFailed e)) -> equal "oops" e.Message
    | other -> failwithf "Unexpected result %A" other
    equal (Ok (Some stock, None)) (read ())
    do! commit db change
    equal (Ok (None, Some r)) (read ())
}

[<Fact>]
let ``one of 100 competing reservations wins and resending does not consume stock`` () = task {
    let schema, stocks, reservations = tables ()
    use db = Db.openMemoryWithCapacity 128 schema
    do! commit db (fun tx -> tx.Put(stocks, stock))
    let reserve (r: Reservation) =
        db.Transact(fun tx ->
            match tx.TryGet(reservations, r.Id) with
            | Some prior when prior = r -> Ok prior
            | Some _ -> Error "conflict"
            | None ->
                match tx.TryGet(stocks, r.Sku) with
                | Some s when s.Available >= r.Quantity ->
                    tx.Put(stocks, { s with Available = s.Available - r.Quantity })
                    tx.Put(reservations, r)
                    Ok r
                | _ -> Error "out of stock")
    let requests = Array.init 100 (fun _ -> request ())
    let start = TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
    let pending =
        requests |> Array.map (fun r -> task {
            do! start.Task
            return! reserve r
        })
    start.SetResult()
    let! results = Task.WhenAll pending
    equal 99 (results |> Array.filter ((=) (Error (Aborted "out of stock"))) |> Array.length)
    let winner = results |> Array.choose Result.toOption |> Array.exactlyOne
    let! replay = reserve winner
    equal (Ok winner) replay
    let! conflict = reserve { winner with Quantity = 2 }
    equal (Error (Aborted "conflict")) conflict
    let state = db.Read(fun v ->
        let saved = requests |> Array.choose (fun r -> v.TryGet(reservations, r.Id))
        v.TryGet(stocks, stock.Sku), saved)
    equal (Ok (Some { stock with Available = 0 }, [| winner |])) state
}

[<Fact>]
let ``a read snapshot spans a commit and partial writes remain invisible`` () = task {
    let schema, stocks, reservations = tables ()
    use db = Db.openMemory schema
    let r = request ()
    do! commit db (fun tx -> tx.Put(stocks, stock))
    use reading = new ManualResetEventSlim()
    use committed = new ManualResetEventSlim()
    use halfway = new ManualResetEventSlim()
    use proceed = new ManualResetEventSlim()
    let readBoth (v: IReadView) = v.TryGet(stocks, stock.Sku), v.TryGet(reservations, r.Id)
    let reader = Task.Run(fun () ->
        db.Read(fun v ->
            let before = readBoth v
            reading.Set()
            wait committed
            before, readBoth v))
    wait reading
    let after = { stock with Available = 0 }
    let writer = commit db (fun tx ->
        tx.Put(stocks, after)
        halfway.Set()
        wait proceed
        tx.Put(reservations, r))
    wait halfway
    let during = db.Read readBoth
    proceed.Set()
    do! writer
    committed.Set()
    let! observed = reader
    let original = Some stock, None
    equal (Ok original) during
    equal (Ok (original, original)) observed
    equal (Ok (Some after, Some r)) (db.Read readBoth)
}

[<Fact>]
let ``schema is frozen and foreign handles cannot commit even when caught`` () = task {
    let schema, stocks, _ = tables ()
    let _, foreign, _ = tables ()
    let define name mode =
        schema.DefineSet(name, mode, 1, id, Codec.int32, Codec.int32) |> ignore
    Assert.Throws<ArgumentException>(fun () -> define "stocks" Memory) |> ignore
    let disk = Schema()
    disk.DefineSet("disk", Durable, 1, id, Codec.int32, Codec.int32) |> ignore
    Assert.Throws<ArgumentException>(fun () -> Db.openMemory disk |> ignore) |> ignore
    use db = Db.openMemory schema
    Assert.Throws<InvalidOperationException>(fun () -> define "late" Memory) |> ignore
    equal (Error InvalidTable) (db.Read(fun v -> v.TryGet(foreign, stock.Sku)))
    let! result = db.Transact(fun tx ->
        tx.Put(stocks, stock)
        try tx.Put(foreign, stock) with _ -> ()
        Ok () : Result<unit, unit>)
    equal (Error (Failed InvalidTable)) result
    equal (Ok None) (db.Read(fun v -> v.TryGet(stocks, stock.Sku)))
}

[<Fact>]
let ``mutable encoded keys and rows are isolated at both boundaries`` () = task {
    let schema = Schema()
    let table = schema.DefineSet("bytes", Memory, 1, id, Codec.bytes, Codec.bytes)
    use db = Db.openMemory schema
    let original = [| 42uy |]
    do! commit db (fun tx -> tx.Put(table, original))
    original[0] <- 0uy
    let read () = db.Read(fun v -> v.TryGet(table, [| 42uy |]))
    match read () with
    | Ok (Some value) -> value[0] <- 1uy
    | other -> failwithf "Unexpected result %A" other
    equal (Ok (Some [| 42uy |])) (read ())
    use other = Db.openMemory schema
    equal (Ok None) (other.Read(fun v -> v.TryGet(table, [| 42uy |])))
}

[<Fact>]
let ``caught codec failures still prevent commit`` () = task {
    let schema, stocks, _ = tables ()
    let broken =
        { Codec.int32 with
            Encode = fun n -> if n < 0 then failwith "encode" else Codec.int32.Encode n
            Decode = fun _ -> Error "decode" }
    let t = schema.DefineSet("bad", Memory, 1, id, Codec.int32, broken)
    use db = Db.openMemory schema
    do! commit db (fun tx -> tx.Put(t, 0))
    equal (Error (CodecError "decode")) (db.Read(fun v -> v.TryGet(t, 0)))
    for message in [ "encode"; "decode" ] do
        let! result = db.Transact(fun tx ->
            tx.Put(stocks, stock)
            try
                if message = "encode" then tx.Put(t, -1)
                else tx.TryGet(t, 0) |> ignore
            with _ -> ()
            Ok () : Result<unit, unit>)
        equal (Error (Failed (CodecError message))) result
        equal (Ok None) (db.Read(fun v -> v.TryGet(stocks, stock.Sku)))
}

[<Fact>]
let ``expired views and nested transactions are rejected`` () = task {
    let schema, stocks, _ = tables ()
    use db = Db.openMemory schema
    let! escaped = db.Transact(fun tx -> Ok tx : Result<_, unit>)
    match escaped with
    | Ok tx -> Assert.Throws<InvalidOperationException>(fun () -> tx.Put(stocks, stock)) |> ignore
    | Error error -> failwithf "%A" error
    match db.Read id with
    | Ok v ->
        Assert.Throws<InvalidOperationException>(fun () -> v.TryGet(stocks, stock.Sku) |> ignore) |> ignore
    | Error error -> failwithf "%A" error
    let mutable nested = None
    let! outer = db.Transact(fun tx ->
        tx.Put(stocks, stock)
        nested <- Some (db.Transact(fun _ -> Ok () : Result<unit, unit>))
        Ok () : Result<unit, unit>)
    let! inner = nested.Value.WaitAsync(TimeSpan.FromSeconds 5.)
    match outer, inner with
    | Error (Failed (InvalidUsage _)), Error (Failed (InvalidUsage _)) -> ()
    | _ -> failwith "Reentry was not rejected"
    equal (Ok None) (db.Read(fun v -> v.TryGet(stocks, stock.Sku)))
}

[<Fact>]
let ``bounded queue rejects overflow and shutdown drains accepted work`` () = task {
    let schema, stocks, _ = tables ()
    use db = Db.openMemoryWithCapacity 1 schema
    use entered = new ManualResetEventSlim()
    use proceed = new ManualResetEventSlim()
    let first = commit db (fun tx ->
        entered.Set()
        wait proceed
        tx.Put(stocks, stock))
    wait entered
    let next () = db.Transact(fun tx -> Ok (tx.TryGet(stocks, stock.Sku)) : Result<_, unit>)
    let pending = next ()
    let overflow = next ()
    let closing = db.DisposeAsync().AsTask()
    let waiting = not closing.IsCompleted
    proceed.Set()
    do! first
    do! closing
    let! accepted = pending
    let! rejected = overflow
    let! closed = next ()
    Assert.True waiting
    equal (Ok (Some stock)) accepted
    equal (Error (Failed Busy)) rejected
    equal (Error (Failed Closed)) closed
    equal (Error Closed) (db.Read(fun _ -> ()))
}

[<Fact>]
let ``shutdown waits for an active snapshot and rejects new readers`` () = task {
    let schema, stocks, _ = tables ()
    use db = Db.openMemory schema
    do! commit db (fun tx -> tx.Put(stocks, stock))
    use entered = new ManualResetEventSlim()
    use proceed = new ManualResetEventSlim()
    let active = Task.Run(fun () ->
        db.Read(fun v ->
            entered.Set()
            wait proceed
            v.TryGet(stocks, stock.Sku)))
    wait entered
    let closing = db.DisposeAsync().AsTask()
    let stillWaiting = not closing.IsCompleted
    let refused = db.Read(fun _ -> ())
    proceed.Set()
    let! observed = active
    do! closing.WaitAsync(TimeSpan.FromSeconds 5.)
    Assert.True stillWaiting
    equal (Error Closed) refused
    equal (Ok (Some stock)) observed
}

[<Fact>]
let ``access from a second thread invalidates the transaction`` () = task {
    let schema, stocks, _ = tables ()
    use db = Db.openMemory schema
    let! result = db.Transact(fun tx ->
        tx.Put(stocks, stock)
        let thread = Thread(ThreadStart(fun () ->
            try tx.Delete(stocks, stock.Sku)
            with :? InvalidOperationException -> ()))
        thread.Start()
        Assert.True(thread.Join(TimeSpan.FromSeconds 5.))
        Ok () : Result<unit, unit>)
    match result with
    | Error (Failed (InvalidUsage _)) -> ()
    | other -> failwithf "Unexpected result %A" other
    equal (Ok None) (db.Read(fun v -> v.TryGet(stocks, stock.Sku)))
}

[<Fact>]
let ``random transaction batches agree with a sequential model`` () = task {
    let schema, stocks, _ = tables ()
    use db = Db.openMemory schema
    let random = Random 1221
    let keys = Array.init 12 string
    let mutable model = Map.empty
    for _ in 1 .. 200 do
        let mutable candidate = model
        let abort = random.Next(4) = 0
        let! result = db.Transact(fun tx ->
            for _ in 1 .. random.Next(1, 12) do
                let key = keys[random.Next(keys.Length)]
                equal (Map.tryFind key candidate) (tx.TryGet(stocks, key))
                if random.Next(3) = 0 then
                    tx.Delete(stocks, key)
                    candidate <- Map.remove key candidate
                else
                    let row = { Sku = key; Available = random.Next(100) }
                    tx.Put(stocks, row)
                    candidate <- Map.add key row candidate
            if abort then Error () else Ok ())
        if abort then equal (Error (Aborted ())) result
        else
            equal (Ok ()) result
            model <- candidate
        let actual = db.Read(fun v -> keys |> Array.map (fun k -> v.TryGet(stocks, k)))
        equal (Ok (keys |> Array.map (fun k -> Map.tryFind k model))) actual
}
