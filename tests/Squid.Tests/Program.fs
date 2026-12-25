module Squid.Tests.Program

open System
open Squid
open Squid.Tests.PersistenceTests

// Fixtures share process-wide meters and run real Raft elections. Keep each
// scenario isolated while preserving the concurrency inside the scenario.
[<assembly: Xunit.CollectionBehavior(DisableTestParallelization = true)>]
do ()

// Run in a separate process so Exit bypasses disposal and all remaining writer steps.
[<EntryPoint>]
let main args =
    match args with
    | [| "--interrupt-disk"; directory; point |] -> DiskTests.interrupt directory point
    | [| "--interrupt-index"; directory; point |] -> OnlineIndexTests.interrupt directory point
    | [| "--interrupt-group"; directory; point |] -> GroupCommitTests.interrupt directory point
    | [| "--interrupt-migration"; work; output |] -> MigrationTests.interrupt work output
    | [| "--replica"; directory; ports; index |] ->
        ClusterTests.runReplica directory ports (int index)
    | [| "--interrupt-backup"; source; target |] ->
        let schema, _, _, _ = tables ()
        let db = (Db.openAsync schema source).GetAwaiter().GetResult()
        let options =
            { BackupOptions.Default with
                PartBytes = 1L
                PartsWritten = Some { new IProgress<int> with member _.Report(_) = Environment.Exit 42 } }
        db.BackupAsync(target, options).GetAwaiter().GetResult() |> ignore
        1
    | [| point; directory |] ->
        let automatic = point.StartsWith("Auto", StringComparison.Ordinal)
        let mutable switches = 0
        let observe event =
            if automatic && "Auto" + string event = point then
                switches <- switches + 1
                if switches = 3 then Environment.Exit 42
            elif string event = point then Environment.Exit 42
        let schema, numbers, labels, _ = tables ()
        let options =
            if automatic then { DatabaseOptions.Default with CheckpointWalBytes = Some 1L }
            else DatabaseOptions.Default
        let db = (Db.openConfigured observe options schema directory).GetAwaiter().GetResult()
        if automatic then
            for n in [7; 8] do
                (commit db (fun tx -> tx.Put(numbers, n))).GetAwaiter().GetResult()
        (commit db (fun tx -> tx.Put(numbers, 9); tx.Put(labels, "saved"))).GetAwaiter().GetResult()
        db.CheckpointAsync().GetAwaiter().GetResult() |> ignore
        1
    | _ -> 0
