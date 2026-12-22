module Squid.Tests.RangeTests

open System
open System.IO
open System.Threading
open System.Threading.Tasks
open Squid
open Squid.Cluster
open Squid.Tests.PersistenceTests
open Xunit

let private equal expected actual =
    if expected <> actual then failwithf "Expected %A, got %A" expected actual

let private require = function
    | Ok x -> x
    | Error e -> failwithf "Unexpected error %A" e

let private numbers = [| Int32.MinValue; -257; -1; 0; 1; 255; 256; 257; Int32.MaxValue |]

[<Fact>]
let ``signed ranges match a reference model including missing keys and inverted bounds`` () = task {
    let schema = Schema()
    let rows = schema.DefineSet("rows", Memory, 1, id, Codec.orderedInt32, Codec.int32)
    let legacy = schema.DefineSet("legacy", Memory, 1, id, Codec.int32, Codec.int32)
    let index = schema.DefineIndex(rows, "signed64", int64, Codec.orderedInt64, 1)
    use db = Db.openMemory schema
    do! commit db (fun tx ->
        for n in Array.rev numbers do
            tx.Put(rows, n)
            tx.Put(legacy, n)
        equal numbers (tx.Range(rows, KeyRange.all, 100))
        equal (Array.sortBy Codec.int32.Encode numbers) (tx.Scan legacy))
    let endpoints = Array.append numbers [| -256; 2; 254; 258 |]
    let limits = [| 1; 3; 100 |]
    let check (v: IReadView) =
        for a in endpoints do
            for b in endpoints do
                for limit in limits do
                    let expected = numbers |> Array.filter (fun n -> a <= n && n < b) |> Array.truncate limit
                    equal expected (v.Range(rows, KeyRange.halfOpen a b, limit))
                    equal expected (v.FindRange(index, KeyRange.halfOpen (int64 a) (int64 b), limit))
        let bounds = { Lower = Bound.Exclusive -1; Upper = Bound.Inclusive 256 }
        equal [|0; 1; 255; 256|] (v.Range(rows, bounds, 10))
        equal [|257; Int32.MaxValue|] (v.Range(rows, { KeyRange.all with Lower = Bound.Exclusive 256 }, 8))
        equal numbers[..2] (v.Range(rows, { KeyRange.all with Upper = Bound.Exclusive 0 }, 10))
    db.Read check |> require
    for n in numbers do equal (Ok n) (Codec.orderedInt32.Decode(Codec.orderedInt32.Encode n))
    let extremes = [|Int64.MinValue; -1L; 0L; 255L; 256L; Int64.MaxValue|]
    equal extremes (Array.sortBy Codec.orderedInt64.Encode (Array.rev extremes))
    for n in extremes do equal (Ok n) (Codec.orderedInt64.Decode(Codec.orderedInt64.Encode n))
}

[<Fact>]
let ``fold and limited projections operate on the current view and stop decoding early`` () = task {
    let schema = Schema()
    let mutable decoded = 0
    let codec = { Codec.int32 with Decode = fun bytes -> decoded <- decoded + 1; Codec.int32.Decode bytes }
    let rows = schema.DefineSet("rows", Memory, 1, id, Codec.orderedInt32, codec)
    use db = Db.openMemory schema
    do! commit db (fun tx ->
        for i in 1..100 do tx.Put(rows, i)
        equal 5050 (tx.Fold(rows, 0, (+))))
    decoded <- 0
    equal (Ok [|1;2|]) (db.Read(fun v -> v.Scan(rows,2)))
    equal 2 decoded
    equal (Ok [|"3";"6"|]) (db.Read(fun v ->
        v.Choose(rows, 2, fun n -> if n % 3 = 0 then Some(string n) else None)))
    equal 8 decoded
    equal (Ok [|99|]) (db.Read(fun v -> v.Range(rows, KeyRange.closed 99 100, 1)))
    equal 9 decoded
    match db.Read(fun v -> v.Scan(rows, 0)) with
    | Error (InvalidUsage _) -> ()
    | r -> failwithf "%A" r
    let! failed = db.Transact(fun tx ->
        tx.Put(rows, 101)
        try tx.Fold(rows, (), fun () _ -> failwith "folder") with _ -> ()
        Ok () : Result<unit,unit>)
    match failed with
    | Error (Failed (CallbackFailed ex)) -> equal "folder" ex.Message
    | r -> failwithf "%A" r
    equal (Ok None) (db.Read(fun v -> v.TryGet(rows, 101)))
}

type Product = { Id: int; Code: string; Price: int; Group: string }

let private product id code price group = { Id = id; Code = code; Price = price; Group = group }
let private one = product 1 "a" 256 "fruit"
let private two = product 2 "b" 255 "fruit"

let private define storage unique =
    let schema = Schema()
    let rows = schema.DefineSet("products", storage, 1, (fun r -> r.Id), Codec.orderedInt32, Codec.json<Product>)
    let byPrice = schema.DefineIndex(rows, "price", (fun r -> r.Group,r.Price), Codec.pair Codec.string Codec.orderedInt32, 1)
    let byCode =
        if unique then schema.DefineUniqueIndex(rows, "code", (fun r -> r.Code), Codec.string, 1)
        else schema.DefineIndex(rows, "code", (fun r -> r.Code), Codec.string, 1)
    schema, rows, byPrice, byCode

[<Fact>]
let ``composite range order handles prefixes escaped zeroes and equal secondary values`` () = task {
    let schema, rows, index, _ = define Memory true
    let pair = Codec.pair Codec.string Codec.orderedInt32
    let keys = [| "",0; "a",-1; "a",0; "a",256; "a\000",0; "ab",0; "b",-1 |]
    for k in keys do equal (Ok k) (pair.Decode(pair.Encode k))
    for malformed in [|[||]; [|0uy|]; [|0uy;1uy|]; [|0uy;0uy|]|] do
        Assert.True(Result.isError (pair.Decode malformed))
    let composite = schema.DefineSet("composite", Memory, 1, id, pair, pair)
    use db = Db.openMemory schema
    let other = product -1 "c" 255 "fruit"
    do! commit db (fun tx ->
        for k in Array.rev keys do tx.Put(composite, k)
        for p in [one;two;other;product 3 "d" 255 "z"] do tx.Put(rows,p))
    equal (Ok keys) (db.Read(fun v -> v.Range(composite, KeyRange.all, 100)))
    let bounds = KeyRange.closed ("fruit",255) ("fruit",256)
    equal (Ok [|other;two;one|]) (db.Read(fun v -> v.FindRange(index, bounds, 10)))
    use cursor = db.OpenIndexCursor(index, bounds) |> require
    equal (Ok { Items = [|other|]; HasMore = true }) (cursor.ReadPage 1)
    do! commit db (fun tx ->
        tx.Delete(rows, two.Id)
        tx.Put(rows, { one with Price = 0 })
        tx.Put(rows, product 4 "e" 256 "fruit"))
    equal (Ok { Items = [|two;one|]; HasMore = false }) (cursor.ReadPage 2)
    equal 0 db.Status.ActiveCursors
    equal (Error CursorExpired) (cursor.ReadPage 1)
}

[<Fact>]
let ``primary pages pin one version and release capacity on dispose exhaustion timeout and close`` () = task {
    let schema = Schema()
    let rows = schema.DefineSet("rows", Memory, 1, id, Codec.orderedInt32, Codec.int32)
    let opts = { DatabaseOptions.Default with Cursors = { Capacity = 1; Lifetime = TimeSpan.FromSeconds 1. } }
    use db = Db.openMemoryWithOptions opts schema
    do! commit db (fun tx -> for n in numbers do tx.Put(rows,n))
    use cursor = db.OpenCursor(rows, KeyRange.all) |> require
    match db.OpenCursor(rows, KeyRange.all) with
    | Error CursorLimitReached -> ()
    | r -> failwithf "%A" r
    match cursor.ReadPage 0 with
    | Error (InvalidUsage _) -> ()
    | r -> failwithf "%A" r
    let first = cursor.ReadPage 2 |> require
    do! commit db (fun tx ->
        for n in numbers do tx.Delete(rows,n)
        tx.Put(rows, 42))
    let rest = ResizeArray<int>()
    let mutable more = first.HasMore
    while more do
        let next = cursor.ReadPage 3 |> require
        rest.AddRange next.Items
        more <- next.HasMore
    equal numbers (Array.append first.Items (rest.ToArray()))
    use empty = db.OpenCursor(rows, KeyRange.closed 0 1) |> require
    equal (Ok { Items = [||]; HasMore = false }) (empty.ReadPage 10)
    use disposed = db.OpenCursor(rows, KeyRange.all) |> require
    disposed.Dispose()
    equal (Error CursorExpired) (disposed.ReadPage 2)
    use expired = db.OpenCursor(rows, KeyRange.all) |> require
    use timeout = new CancellationTokenSource(TimeSpan.FromSeconds 5.)
    while db.Status.ActiveCursors > 0 do do! Task.Delay(20, timeout.Token)
    equal (Error CursorExpired) (expired.ReadPage 2)
    use last = db.OpenCursor(rows, KeyRange.all) |> require
    do! db.DisposeAsync()
    equal (Error Closed) (last.ReadPage 1)
    equal 0 db.Status.ActiveCursors
}

[<Fact>]
let ``unique validation precedes WAL append and permits final-state swaps through recovery`` () = task {
    use dir = new TempDb()
    let schema, rows, index, codes = define Durable true
    let a, b = { one with Code = "b" }, { two with Code = "a" }
    let seed () = task {
        use! db = Db.openAsync schema dir.Path
        do! commit db (fun tx -> tx.Put(rows,one); tx.Put(rows,two))
        let! checkpoint = db.CheckpointAsync()
        require checkpoint
        let before = db.Status.Durability.Value
        let! failed = db.Transact(fun tx ->
            tx.Put(rows, { one with Price = 0; Code = "b" })
            tx.Put(rows, product 3 "c" 1 "other")
            Ok () : Result<unit,unit>)
        equal (Error (Failed (UniqueViolation("products","code")))) failed
        equal before db.Status.Durability.Value
        equal (Ok [|one;two|]) (db.Read(fun v -> v.Scan rows))
        equal (Ok [|two;one|]) (db.Read(fun v -> v.FindRange(index,KeyRange.all,10)))
        equal (Ok [|one|]) (db.Read(fun v -> v.Find(codes,"a")))
        do! commit db (fun tx -> tx.Put(rows,b); tx.Put(rows,a))
    }
    do! seed ()
    let wrong,_,_,_ = define Durable false
    let! _ = Assert.ThrowsAsync<InvalidDataException>(Func<Task>(fun () -> Db.openAsync wrong dir.Path))
    use! reopened = Db.openAsync schema dir.Path
    equal (Ok [|a;b|]) (reopened.Read(fun v -> v.Range(rows, KeyRange.all, 10)))
    equal (Ok [|b|]) (reopened.Read(fun v -> v.Find(codes,"a")))
    equal 2L reopened.Status.Durability.Value.Sequence
    use archive = new TempDb()
    use restored = new TempDb()
    let! saved = reopened.BackupAsync archive.Path
    let! info = Db.restoreAsync schema archive.Path restored.Path
    equal (require saved).Info info
    use! copy = Db.openAsync schema restored.Path
    equal (Ok [|b;a|]) (copy.Read(fun v -> v.FindRange(index, KeyRange.all, 2)))
    let! rejected = copy.Transact(fun tx -> tx.Put(rows, one); Ok () : Result<unit,unit>)
    equal (Error (Failed (UniqueViolation("products","code")))) rejected
    let _, definitions = schema.Freeze false
    let duplicate = [one; {two with Code = "a"}] |> List.map (fun r -> Codec.orderedInt32.Encode r.Id, Codec.json<Product>.Encode r) |> Map.ofList
    Assert.Throws<InvalidDataException>(fun () -> State.rebuild definitions (Map.ofList ["products",duplicate]) |> ignore) |> ignore
}

[<Fact>]
let ``composite uniqueness follows encoded values through repeated writes and deletes`` () = task {
    let schema, rows, _, _ = define Memory false
    let unique =
        schema.DefineUniqueIndex(rows, "group-code", (fun p -> p.Group,p.Code), Codec.pair Codec.string Codec.string, 1)
    use db = Db.openMemory schema
    let rng = Random 902
    let mutable model : Map<int,Product> = Map.empty
    for _ in 1..150 do
        let mutable next = model
        let! result = db.Transact(fun tx ->
            for _ in 1..4 do
                let id = rng.Next(-6,7)
                if rng.Next(4) = 0 then
                    tx.Delete(rows,id)
                    next <- next.Remove id
                else
                    let row = product id (string (rng.Next 5)) (rng.Next 500) (string (rng.Next 3))
                    tx.Put(rows,row)
                    next <- next.Add(id,row)
            Ok () : Result<unit,unit>)
        let key row = row.Group,row.Code
        if (next.Values |> Seq.distinctBy key |> Seq.length) = next.Count then
            equal (Ok ()) result
            model <- next
        else equal (Error (Failed (UniqueViolation("products","group-code")))) result
        let expected = model.Values |> Seq.toArray
        equal (Ok expected) (db.Read(fun v -> v.Range(rows, KeyRange.all, 100)))
        equal (Ok (expected |> Array.sortBy key)) (db.Read(fun v -> v.FindRange(unique, KeyRange.all, 100)))
}

[<Fact>]
let ``cursor creation checks schema and decode errors release the snapshot`` () = task {
    let schema = Schema()
    let codec = { Codec.int32 with Decode = fun _ -> Error "broken" }
    let rows = schema.DefineSet("bad", Memory, 1, id, Codec.orderedInt32, codec)
    let _, foreign, index, _ = define Memory false
    use db = Db.openMemory schema
    do! commit db (fun tx -> tx.Put(rows,1); tx.Put(rows,2))
    for result in [db.OpenCursor(foreign, KeyRange.all); db.OpenIndexCursor(index, KeyRange.all)] do
        match result with
        | Error InvalidTable -> ()
        | r -> failwithf "%A" r
    use cursor = db.OpenCursor(rows, KeyRange.all) |> require
    equal (Error (CodecError "broken")) (cursor.ReadPage 1)
    equal 0 db.Status.ActiveCursors
    equal (Error CursorExpired) (cursor.ReadPage 1)
    let! result = db.Transact(fun tx ->
        tx.Delete(rows,1)
        db.OpenCursor(rows,KeyRange.all) |> ignore
        Ok () : Result<unit,unit>)
    match result with
    | Error (Failed (InvalidUsage _)) -> ()
    | r -> failwithf "%A" r
    equal 2 db.Status.TableRows["bad"]
}

[<Fact>]
let ``Raft checks uniqueness before proposal and applies swaps atomically across page reads`` () = task {
    let schema, rows, index, codes = define Durable true
    let other, _, _, _ = define Durable false
    let commands =
        { Command = Codec.int32; Reply = Codec.int32
          Handle = fun tx n ->
            match n with
            | 0 -> tx.Put(rows, one); tx.Put(rows, two)
            | 1 -> tx.Put(rows, { two with Code = one.Code })
            | _ ->
                tx.Put(rows, { two with Code = one.Code })
                tx.Put(rows, { one with Code = two.Code })
            Ok n }
    equal (UpgradeCompatibility.StopAll ["indexes"])
        (Cluster.compareContracts (Cluster.contract other commands) (Cluster.contract schema commands))
    let directory = Directory.CreateTempSubdirectory("squid-query-")
    try
        let id = Guid.NewGuid()
        let members = ClusterTests.endpoints () |> List.ofArray
        let start i =
            let options = Cluster.options id (Path.Combine(directory.FullName, string i)) members[i] members
            ClusterTests.startReplica options schema commands
        use! a = start 0
        use! b = start 1
        use! c = start 2
        use timeout = new CancellationTokenSource(TimeSpan.FromSeconds 15.)
        let mutable leader = None
        while leader.IsNone do
            do! Task.Delay(50, timeout.Token)
            match [a;b;c] |> List.tryFind _.IsLeader with
            | Some node ->
                let! result = node.ReadAsync ignore
                if Result.isOk result then leader <- Some node
            | None -> ()
        let node = leader.Value
        let! seed = node.ExecuteAsync(Guid.NewGuid(), 0)
        equal (Ok 0) seed
        let! opened = node.OpenIndexCursorAsync(index, KeyRange.all)
        use cursor = require opened
        equal (Ok { Items = [|two|]; HasMore = true }) (cursor.ReadPage 1)
        let requestId = Guid.NewGuid()
        let before = node.LocalStatus
        equal 1 before.ActiveCursors
        let! failed = node.ExecuteAsync(requestId, 1)
        equal (Error (LocalError (UniqueViolation("products","code")))) failed
        equal before.AppliedIndex node.LocalStatus.AppliedIndex
        equal before.ReceiptCount node.LocalStatus.ReceiptCount
        let! receipt = node.LookupAsync requestId
        equal (Ok None) receipt
        let! swapped = node.ExecuteAsync(requestId, 2)
        equal (Ok 2) swapped
        equal (Ok { Items = [|one|]; HasMore = false }) (cursor.ReadPage 1)
        equal 0 node.LocalStatus.ActiveCursors
        let! found = node.ReadAsync(fun v -> v.Find(codes, "a"))
        equal (Ok [|{ two with Code = "a" }|]) found
        let! primary = node.OpenCursorAsync(rows, KeyRange.closed 1 1)
        use latest = require primary
        equal (Ok { Items = [|{ one with Code = "b" }|]; HasMore = false }) (latest.ReadPage 1)
    finally
        if directory.Parent.FullName = DirectoryInfo(Path.GetTempPath()).FullName.TrimEnd(Path.DirectorySeparatorChar)
           && directory.Name.StartsWith("squid-query-") then directory.Delete(true)
}
