#r "../src/Squid/bin/Debug/net10.0/Squid.dll"

open System.IO
open Squid

type Counter = { Name: string; Value: int }

let directory =
    match fsi.CommandLineArgs |> Array.skip 1 with
    | [| path |] -> Path.GetFullPath path
    | [||] -> Path.GetFullPath ".squid-sample"
    | _ -> failwith "Usage: dotnet fsi samples/Durable.fsx [directory]"

let schema = Schema()
let counters =
    schema.DefineSet("counters", Durable, 1, (fun row -> row.Name), Codec.string, Codec.json<Counter>)

let withDatabase action =
    let db = (Db.openAsync schema directory).GetAwaiter().GetResult()
    try action db
    finally db.DisposeAsync().AsTask().GetAwaiter().GetResult()

let increment (db: IDatabase) =
    db.Transact(fun tx ->
        let previous = tx.TryGet(counters, "runs") |> Option.map _.Value |> Option.defaultValue 0
        if previous = System.Int32.MaxValue then Error "counter limit"
        else
            let row = { Name = "runs"; Value = previous + 1 }
            tx.Put(counters, row)
            Ok row.Value)

printfn "Database: %s" directory
withDatabase (fun db ->
    match (increment db).GetAwaiter().GetResult() with
    | Ok count -> printfn "Committed: %d" count
    | Error CommitUnknown -> failwith "Commit uncertain. Reopen and inspect the counter before retrying."
    | Error error -> failwithf "Update failed: %A" error)

withDatabase (fun db ->
    printfn "Recovered from WAL: %A" (db.Read(fun view -> view.TryGet(counters, "runs")))
    match db.CheckpointAsync().GetAwaiter().GetResult() with
    | Ok () -> printfn "Checkpoint saved."
    | Error error -> failwithf "Checkpoint failed: %A" error)
