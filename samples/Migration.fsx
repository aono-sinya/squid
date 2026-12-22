#r "../src/Squid/bin/Debug/net10.0/Squid.dll"

open System.IO
open Squid

// Pass an unused directory. If interrupted during conversion, run again
// with the same directory, source backup, revision and batch size.
let root =
    match fsi.CommandLineArgs |> Array.skip 1 with
    | [| path |] -> Path.GetFullPath path
    | _ -> failwith "Usage: dotnet fsi samples/Migration.fsx <directory>"

let source = Path.Combine(__SOURCE_DIRECTORY__, "../tests/Squid.Tests/Fixtures/phase7")
let work = Path.Combine(root, "work")
let output = Path.Combine(root, "converted")
let database = Path.Combine(root, "database")

let old = Schema()
let numbers = old.DefineSet("items", Durable, 1, id, Codec.int32, Codec.int32)

type Item = { Id: int; Label: string }

let target = Schema()
let codec = Codec.versioned "inventory" 2 Codec.json<Item>
let items = target.DefineSet("inventory", Durable, 2, (fun row -> row.Id), Codec.int32, codec)
let byLabel = target.DefineIndex(items, "label", (fun row -> row.Label), Codec.string, 1)

let plan = MigrationPlan(old, target, "items-to-inventory-v1")
plan.Transform(numbers, items, fun n -> { Id = n; Label = $"row-{n}" })

let require = function
    | Ok x -> x
    | Error errors -> failwithf "Migration stopped: %A" errors

let checkedPlan = plan.ValidateAsync(source).GetAwaiter().GetResult() |> require
printfn "Preflight: %A" checkedPlan.TargetRows

let options = { MigrationOptions.Default with RowsPerBatch = 1 }
let result = plan.MigrateAsync(source, work, output, options).GetAwaiter().GetResult() |> require
printfn "Resumed batches: %d" result.ResumedBatches

let restored = (Db.restoreAsync target output database).GetAwaiter().GetResult()
if Some restored <> result.Output then failwith "Unexpected restored metadata"
let db = (Db.openAsync target database).GetAwaiter().GetResult()
try
    let found = db.Read(fun view -> view.Find(byLabel, "row-2")) |> require
    if found <> [|{ Id = 2; Label = "row-2" }|] then failwith "Index mismatch"
    printfn "Verified: %A" found
finally
    db.DisposeAsync().AsTask().GetAwaiter().GetResult()
