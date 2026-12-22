module Squid.Soak

open System
open System.Diagnostics
open System.IO
open System.Net
open System.Net.Sockets
open System.Threading.Tasks
open Squid
open Squid.Cluster

let private require = function
    | Ok value -> value
    | Error error -> failwithf "Operation failed: %A" error

let private endpoints () =
    let listeners = List.init 3 (fun _ -> new TcpListener(IPAddress.Loopback, 0))
    try
        for listener in listeners do listener.Start()
        listeners |> List.map (fun l -> l.LocalEndpoint :?> IPEndPoint)
    finally
        for listener in listeners do listener.Stop()

let private ready (nodes: ClusterNode<int, int> list) = task {
    let timer = Stopwatch.StartNew()
    let mutable leader = None
    while leader.IsNone && timer.Elapsed < TimeSpan.FromSeconds 30. do
        do! Task.Delay 50
        match nodes |> List.tryFind _.IsLeader with
        | Some node ->
            let! probe = node.ReadAsync(ignore)
            if Result.isOk probe then leader <- Some node
        | None -> ()
    return leader |> Option.defaultWith (fun () -> failwith "No leader with quorum")
}

// Keep only one reporting window of samples, even during a multi-hour run.
let private quantiles (values: ResizeArray<float>) =
    values.Sort()
    let at p = values[int (ceil (p * float values.Count)) - 1]
    let result = at 0.95, at 0.99
    values.Clear()
    result

let private load duration (table: Table<int,int>) (db: IDatabase) (node: ClusterNode<int,int>) = task {
    use host = Process.GetCurrentProcess()
    let local, replicated = ResizeArray<float>(), ResizeArray<float>()
    let clock = Stopwatch.StartNew()
    let mutable count = 0
    let mutable last = TimeSpan.Zero
    printfn "elapsed_s,updates,wal_bytes,wal_appended_bytes,rotations,receipts,response_bytes,peak_working_set_bytes,local_p95_ms,local_p99_ms,raft_p95_ms,raft_p99_ms"
    let report () =
        let a, b = quantiles local
        let c, d = quantiles replicated
        let s, r = db.Status, node.LocalStatus
        let disk = s.Durability.Value
        if s.State <> DatabaseState.Running || s.TableRows["counter"] <> 1 ||
           r.TableRows["counter"] <> 1 || r.ReceiptCount <> count || r.ResponseBytes <> int64 count * 4L then
            failwithf "Unexpected state at %d: %A, %A" count s r
        host.Refresh()
        last <- clock.Elapsed
        printfn "%.3f,%d,%d,%d,%d,%d,%d,%d,%.4f,%.4f,%.4f,%.4f"
            last.TotalSeconds count disk.WalBytes disk.AppendedWalBytes disk.AutomaticCheckpoints
            r.ReceiptCount r.ResponseBytes host.PeakWorkingSet64 a b c d
    while clock.Elapsed < duration do
        count <- count + 1
        let start = Stopwatch.GetTimestamp()
        let! wrote = db.Transact(fun tx -> tx.Put(table, count); Ok () : Result<unit, unit>)
        require wrote
        local.Add(Stopwatch.GetElapsedTime(start).TotalMilliseconds)
        let id = Guid.NewGuid()
        let start = Stopwatch.GetTimestamp()
        let! applied = node.ExecuteAsync(id, 1)
        if require applied <> count then failwith "Unexpected counter"
        replicated.Add(Stopwatch.GetElapsedTime(start).TotalMilliseconds)
        if clock.Elapsed - last >= TimeSpan.FromSeconds 5. || local.Count >= 10000 then report ()
    if local.Count > 0 then report ()
    return count
}

let run duration = task {
    let dir = Directory.CreateTempSubdirectory("squid-soak-")
    let path name = Path.Combine(dir.FullName, name)
    try
        let schema = Schema()
        let table = schema.DefineSet("counter", Durable, 1, (fun (_: int) -> 0), Codec.int32, Codec.int32)
        let commands =
            { Command = Codec.int32
              Reply = Codec.int32
              Handle = fun tx delta ->
                  let current = defaultArg (tx.TryGet(table, 0)) 0 + delta
                  tx.Put(table, current)
                  Ok current }
        let members, id = endpoints (), Guid.NewGuid()
        let start i = Cluster.startAsync (Cluster.options id (path (string i)) members[i] members) schema commands
        let options = { DatabaseOptions.Default with CheckpointWalBytes = Some 65536L }
        let cycle expected = task {
            let clock = Stopwatch.StartNew()
            use! db = Db.openAsyncWithOptions options schema (path "local")
            let localMs = clock.Elapsed.TotalMilliseconds
            clock.Restart()
            use! a = start 0
            use! b = start 1
            use! c = start 2
            let! leader = ready [a; b; c]
            match expected with
            | None ->
                let! count = load duration table db leader
                let measure name (report: BackupReport) = task {
                    let! verified = Backup.verifyAsync schema (path name)
                    if verified <> report.Info then failwith "Backup mismatch"
                    printfn "%s: position %d, parts %d, receipts %d, snapshot held %.2f ms, allocated %d bytes, sampled managed peak %d bytes"
                        name verified.Position verified.PartCount verified.ReceiptCount
                        report.SnapshotDuration.TotalMilliseconds report.AllocatedBytes report.PeakManagedBytes
                }
                let settings = { BackupOptions.Default with PartBytes = 65536L }
                let! local = db.BackupAsync(path "local-backup", settings)
                do! measure "local-backup" (require local)
                let! replicated = leader.BackupAsync(path "raft-backup", settings)
                let report = require replicated
                if report.Info.ReceiptCount <> count then failwith "Missing receipts"
                do! measure "raft-backup" report
                return count
            | Some count ->
                let clusterMs = clock.Elapsed.TotalMilliseconds
                let read (view: IReadView) = view.TryGet(table, 0)
                let! value = leader.ReadAsync read
                if require value <> Some count || require (db.Read read) <> Some count ||
                   leader.LocalStatus.ReceiptCount <> count || leader.LocalStatus.ResponseBytes <> int64 count * 4L then
                    failwith "Recovery mismatch"
                printfn "Recovery verified for %d updates. Local open %.2f ms, three nodes through quorum read %.2f ms" count localMs clusterMs
                return count
        }
        let! count = cycle None
        let! _ = cycle (Some count)
        return ()
    finally
        if dir.Parent.FullName = DirectoryInfo(Path.GetTempPath()).FullName.TrimEnd(Path.DirectorySeparatorChar)
           && dir.Name.StartsWith("squid-soak-") then dir.Delete(true)
}
