#if RELEASE
#r "../src/Squid/bin/Release/net10.0/Squid.dll"
#else
#r "../src/Squid/bin/Debug/net10.0/Squid.dll"
#endif

open System
open System.Diagnostics
open System.IO
open System.Threading
open Squid

let require = function Ok value -> value | Error error -> failwithf "%A" error
let rows = 50000
let schema = Schema()
let items = schema.DefineSet("items", Durable, 1, fst, Codec.orderedInt32, Codec.pair Codec.int32 Codec.int32)
let bucket (_, stock) = stock % 32

let verify (db: IDatabase) index =
    db.Read(fun view ->
        let all = view.Scan items
        if all.Length <> rows then failwith "Unexpected row count"
        let groups = all |> Array.groupBy bucket |> Map.ofArray
        for n in 0..31 do
            if view.Find(index,n) <> groups[n] then failwithf "Unexpected bucket %d" n)
    |> require

let build (db: IDatabase) = task {
    let! seeded = db.Transact(fun tx ->
        for i in 0..rows-1 do tx.Put(items, (i,i))
        Ok () : Result<unit,unit>)
    require seeded
    let! saved = db.CheckpointAsync()
    require saved

    // A first deployment may declare the index after the DB is already serving traffic.
    let index = schema.DefineOnlineIndex(items, "stock", bucket, Codec.orderedInt32, 1)
    use timeout = new CancellationTokenSource(TimeSpan.FromSeconds 60.)
    let timer = Stopwatch.StartNew()
    let building = db.BuildIndexAsync(index, timeout.Token)
    let mutable completed = 0
    while not building.IsCompleted do
        let key = completed % rows
        let! updated = db.Transact(fun tx ->
            let _, stock = tx.TryGet(items,key) |> Option.get
            tx.Put(items,(key,stock + 1))
            Ok () : Result<unit,unit>)
        require updated
        if not building.IsCompleted then completed <- completed + 1
    let! result = building
    require result
    timer.Stop()
    verify db index
    printfn "%d rows, %.1f ms, %d updates completed before build returned" rows timer.Elapsed.TotalMilliseconds completed
    return index
}

let withDatabase path action =
    let db = (Db.openAsync schema path).GetAwaiter().GetResult()
    try action db
    finally db.DisposeAsync().AsTask().GetAwaiter().GetResult()

let run path =
    let index = withDatabase path (fun db -> (build db).GetAwaiter().GetResult())
    // On the next process start, declare the same handle before opening.
    let timer = Stopwatch.StartNew()
    withDatabase path (fun reopened ->
        timer.Stop()
        verify reopened index)
    printfn "Reopened in %.1f ms. All 32 buckets match a full scan." timer.Elapsed.TotalMilliseconds

let dir = Directory.CreateTempSubdirectory("squid-online-index-")
try run dir.FullName
finally
    for file in dir.GetFiles() do file.Delete()
    dir.Delete()
