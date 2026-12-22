#r "../src/Squid/bin/Debug/net10.0/Squid.dll"

open System
open System.IO
open Squid

let require = function
    | Ok value -> value
    | Error e -> failwithf "%A" e

let source = Schema()
let orders = source.DefineSet("orders", Durable, 1, id, Codec.int32, Codec.int32)
let events = source.DefineOutbox("orders-created", 1, Codec.int32)

let destination = Schema()
let received = destination.DefineSet("received", Durable, 1, id, Codec.guid, Codec.guid)
let count = destination.DefineSet("count", Durable, 1, (fun (_: int) -> 0), Codec.int32, Codec.int32)

// Persist the deduplication marker together with the receiver's business update.
let deliver (receiver: IDatabase) (message: OutboxMessage<int>) _ = task {
    let! result = receiver.Transact(fun tx ->
        if tx.TryGet(received, message.EventId).IsNone then
            tx.Put(received, message.EventId)
            tx.Put(count, 1 + defaultArg (tx.TryGet(count, 0)) 0)
        Ok () : Result<unit,unit>)
    require result
    printfn "Delivered order %d with event ID %O" message.Payload message.EventId
}

let firstAttempt (sender: IDatabase) receiver = task {
    use feed = sender.Subscribe(orders, capacity = 1) |> require
    let! result = sender.Transact(fun tx ->
        tx.Put(orders, 42)
        Ok (events.Enqueue(tx, 42)) : Result<Guid,unit>)
    let id = require result
    let! notification = feed.ReadAsync()
    printfn "Committed changes %A" (require notification).Changes

    let loseResponse message token = task {
        do! deliver receiver message token
        raise (IOException "Simulated lost response")
    }
    try
        let! _ = events.DispatchAsync(sender, 10, loseResponse)
        failwith "Expected a simulated disconnect"
    with :? IOException as ex when ex.Message = "Simulated lost response" ->
        printfn "Connection lost after the receiver committed"
    let pending = sender.Read(fun v -> events.Pending(v, 10)) |> require
    if pending.Length <> 1 || pending[0].EventId <> id then failwith "Missing pending event"
}

let retry sender (receiver: IDatabase) = task {
    let! result = events.DispatchAsync(sender, 10, deliver receiver)
    if require result <> 1 then failwith "Expected one retry"
    let remaining = sender.Read(fun v -> events.Pending(v, 10)) |> require
    let applied = receiver.Read(fun v -> v.TryGet(count, 0)) |> require
    if remaining.Length <> 0 || applied <> Some 1 then failwith "Unexpected delivery state"
    printfn "Two deliveries, one business update, empty outbox"
}

let root = Directory.CreateTempSubdirectory("squid-changes-sample-")
let withDatabase schema name action =
    let db = (Db.openAsync schema (Path.Combine(root.FullName, name))).GetAwaiter().GetResult()
    try action db
    finally db.DisposeAsync().AsTask().GetAwaiter().GetResult()

try
    for attempt in [firstAttempt; retry] do
        // Both databases are closed and reopened between attempts.
        withDatabase source "sender" (fun sender ->
            withDatabase destination "receiver" (fun receiver ->
                (attempt sender receiver).GetAwaiter().GetResult()))
finally
    if root.Parent.FullName = DirectoryInfo(Path.GetTempPath()).FullName.TrimEnd(Path.DirectorySeparatorChar)
       && root.Name.StartsWith("squid-changes-sample-") then root.Delete(true)
