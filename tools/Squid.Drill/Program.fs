module Squid.Drill.Program

open System
open System.Diagnostics
open System.IO
open System.Net
open System.Reflection
open System.Threading
open Squid.Cluster
open Squid.Drill.Protocol

type private Target = { Host: string option; Address: IPEndPoint }

let private targets path =
    let parse (line: string) =
        match line.Split(' ',StringSplitOptions.RemoveEmptyEntries) with
        | [|host;endpoint|] when Text.RegularExpressions.Regex.IsMatch(host, "^[a-zA-Z0-9][a-zA-Z0-9_.@-]*$") ->
            let ep = IPEndPoint.Parse endpoint
            if ep.Port < 1024 || ep.AddressFamily <> Sockets.AddressFamily.InterNetwork ||
               ep.Address = IPAddress.Any || IPAddress.IsLoopback ep.Address then
                failwith "Use concrete non-loopback IPv4 endpoints with ports >= 1024."
            { Host = Some host; Address = ep }
        | _ -> failwith "Expected SSH alias and IPv4:port."
    let nodes = File.ReadAllLines path |> Array.filter (String.IsNullOrWhiteSpace >> not) |> Array.map parse
    if nodes.Length <> 4 || (nodes |> Array.distinctBy _.Address).Length <> 4 ||
       (nodes[..2] |> Array.distinctBy _.Host).Length <> 3 ||
       (nodes[..2] |> Array.distinctBy _.Address.Address).Length <> 3 then
        failwith "Supply three distinct hosts and one replacement endpoint."
    nodes

type private Agent(target: Target) =
    let info = ProcessStartInfo(UseShellExecute = false, RedirectStandardInput = true,
                                RedirectStandardOutput = true, CreateNoWindow = true)
    do
        let args =
            match target.Host with
            | None -> [ "dotnet"; Assembly.GetExecutingAssembly().Location ]
            | Some host ->
                [ "ssh"; "-T"; "-oBatchMode=yes"; "-oStrictHostKeyChecking=yes"; "-oConnectTimeout=10"
                  host; "dotnet"; "squid-drill/Squid.Drill.dll" ]
        info.FileName <- args.Head
        for arg in args.Tail @ ["--worker"; string target.Address] do info.ArgumentList.Add arg
    let child = Process.Start info
    let read () =
        let line = child.StandardOutput.ReadLineAsync().WaitAsync(TimeSpan.FromSeconds 40.).GetAwaiter().GetResult()
        if isNull line then failwith "Worker exited unexpectedly."
        decode line
    member _.Hello() =
        let reply = read ()
        if reply.Op <> "ready" || (target.Host.IsSome && reply.Addresses <> [|target.Address|]) then
            failwith "Worker returned the wrong endpoint."
        reply
    member _.Call message =
        child.StandardInput.WriteLine(encode message)
        child.StandardInput.Flush()
        read ()
    interface IDisposable with
        member _.Dispose() =
            try
                if not child.HasExited then child.StandardInput.Close()
                if not (child.WaitForExit(15000)) then
                    child.Kill(true)
                    failwith "Worker cleanup timed out."
                if child.ExitCode <> 0 then failwith "Worker exited abnormally."
            finally child.Dispose()

let private check condition message = if not condition then failwith message

let private until label probe =
    let elapsed = Stopwatch.StartNew()
    let rec loop () =
        match probe () with
        | Some value -> value
        | None when elapsed.Elapsed.TotalSeconds > 30. -> failwithf "Timed out: %s" label
        | None -> Thread.Sleep 100; loop ()
    loop ()

let private run keepBackup (nodes: Target[]) =
    let runId = Guid.NewGuid()
    let directory = Directory.CreateDirectory(".squid-drill")
    let path = Path.Combine(directory.FullName,string runId + ".jsonl")
    printfn "Journal %s" path
    use file = new FileStream(path,FileMode.CreateNew,FileAccess.Write,FileShare.Read)
    let log kind data = RecoveryJournal.append file {| utc = DateTimeOffset.UtcNow; run = runId; kind = kind; data = data |}
    let agents = ResizeArray<Agent>()
    let requests = ResizeArray<Guid>()
    let accepted = Collections.Generic.Dictionary<Guid,int>()
    let unresolved = Collections.Generic.HashSet<Guid>()
    let mutable minority = 0
    let mutable passed = false
    let mutable scenario = "bootstrap"
    let timer = Stopwatch.StartNew()
    let fault name node =
        log "fault" {| scenario = scenario; fault = name; node = node |}
        let watch = Stopwatch.StartNew()
        fun (configuration: ClusterMembership) ->
            log "recovered" {| scenario = scenario; fault = name; durationMs = watch.ElapsedMilliseconds
                               version = configuration.Version; position = configuration.Position |}
    let beginCase name =
        scenario <- name
        timer.Restart()
        printfn "Running %s" name
        log "begin" {| scenario = name |}
    try
        log "setup" {| mode = (if nodes[0].Host.IsSome then "ssh" else "local"); count = nodes.Length; diagnostics = true |}
        for target in nodes do agents.Add(new Agent(target))
        let hello = agents |> Seq.map _.Hello() |> Seq.toArray
        let addresses = hello |> Array.map (fun h -> Array.exactlyOne h.Addresses)
        let pins = Array.append (hello |> Array.map (fun h -> h.Pins[0])) [|hello[renewedSlot].Pins[1]|]
        let call slot msg =
            let reply = agents[slot].Call msg
            let version = if isNull (box reply.Config) then -1L else reply.Config.Version
            log "operation" {| scenario = scenario; node = slot; operation = msg.Op; result = reply.Op
                               applied = reply.Applied; version = version; denied = reply.Denied
                               diagnostics = reply.Diagnostics |}
            reply
        let ok slot msg =
            let reply = call slot msg
            check (reply.Op = "ok") $"Node {slot} failed {msg.Op}: {reply.Op}"
            reply
        let mutable fresh = false
        let mutable retireOld = false
        let start slot =
            ok slot { packet "start" with Addresses = addresses; Slot = slot; Pins = pins; Run = runId
                                          Fresh = (slot = renewedSlot && fresh); RetireOld = retireOld } |> ignore
        let stop slot = ok slot (packet "stop") |> ignore
        let leader voters =
            until "quorum-confirmed leader" (fun () ->
                voters |> List.tryPick (fun i ->
                    let r = call i (packet "leader")
                    if r.Op = "ok" then Some(i,r.Config) else None))
        let confirm config voters =
            voters |> List.map (fun i ->
                let r = ok i { packet "catchup" with Config = config }
                Array.exactlyOne r.Reports) |> Array.ofList
        let send slot id op =
            if not (requests.Contains id) then requests.Add id
            let seqNo = requests.IndexOf id + 1
            let digest = RecoveryJournal.order id "reserve" |> RecoveryJournal.digest
            unresolved.Add id |> ignore
            log "send" {| sequence = seqNo; request = id; input = digest; node = slot; scenario = scenario |}
            let r = call slot { packet op with Id = id }
            log "reply" {| sequence = seqNo; request = id; result = r.Op |}
            if r.Op = "ok" then
                match accepted.TryGetValue id with
                | true,expected -> check (expected = r.Stock) "Retry returned a different response."
                | _ ->
                    check (initial - (accepted.Count + 1) * quantity = r.Stock) "Unexpected reservation result."
                    accepted.Add(id,r.Stock)
                unresolved.Remove id |> ignore
            r.Op
        let reserve slot id = check (send slot id "reserve" = "ok") "Reservation failed."
        let verify voters =
            let i,config = leader voters
            confirm config voters |> ignore
            let snapshot = ok i (packet "read")
            let expected = Set.ofSeq accepted.Keys
            let actual = Set.ofArray snapshot.Orders
            let missing = Set.difference expected actual
            let duplicate = snapshot.Orders.Length - actual.Count
            let balanced = snapshot.Stock + snapshot.Total = initial
            log "snapshot" {| scenario = scenario; version = config.Version; position = config.Position
                              lost = missing.Count; duplicates = duplicate; balanced = balanced
                              minoritySuccesses = minority; unresolved = unresolved.Count |}
            check (balanced && duplicate = 0 && expected = actual && snapshot.Total = expected.Count * quantity)
                  "Reservation or stock invariant failed."
            for KeyValue(id,stock) in accepted do
                let receipt = ok i { packet "lookup" with Id = id }
                check (receipt.Stock = stock) "Saved response changed."
            for voter in voters do
                let status = ok voter (packet "progress")
                check (status.Receipts = expected.Count) "Receipt count mismatch."
            log "verified" {| scenario = scenario; durationMs = timer.ElapsedMilliseconds |}
            i,config
        let original = [0;1;2]
        beginCase "bootstrap"
        List.iter start original
        let first,_ = verify original
        beginCase "lost-reply"
        let request = Guid.NewGuid()
        let retryComplete = fault "drop-response-and-stop-leader" first
        check (send first request "lose-reply" = "dropped") "Response was not dropped."
        stop first
        let successor,_ = leader (List.except [first] original)
        reserve successor request
        retryComplete (snd (leader (List.except [first] original)))
        start first
        let isolated,_ = verify original
        beginCase "partition"
        let majorityReady = fault "isolate-leader" isolated
        let majority = List.except [isolated] original
        let partition slot peers =
            let denied = peers |> List.map (fun i -> pins[i]) |> Array.ofList
            ok slot { packet "partition" with Pins = denied } |> ignore
        let refused = Guid.NewGuid()
        try
            partition isolated majority
            for i in majority do partition i [isolated]
            let elected,view = leader majority
            majorityReady view
            let read = call isolated (packet "read")
            let write = send isolated refused "reserve"
            for outcome in [read.Op;write] do
                if outcome = "ok" then minority <- minority + 1
                check (outcome = "no-quorum" || outcome = "not-leader") "Minority did not refuse operation."
            reserve elected (Guid.NewGuid())
            let behind = ok isolated (packet "progress")
            check (behind.Receipts < accepted.Count) "Isolated voter received a majority update."
        finally
            for i in original do partition i []
        let restored,_ = leader original
        let lookup = call restored { packet "lookup" with Id = refused }
        check (lookup.Op = "missing") "Minority request was committed."
        unresolved.Remove refused |> ignore
        log "reconciled" {| request = refused; result = lookup.Op |}
        verify original |> ignore

        beginCase "renew"
        let restart i =
            stop i
            leader (List.except [i] original) |> ignore
            start i
            verify original |> ignore
        // Both pins were staged before the run. Replace the leaf, then
        // retire the old pin one voter at a time while retaining a quorum.
        fresh <- true
        restart renewedSlot
        retireOld <- true
        restart 0
        restart 1
        stop renewedSlot
        let trusted,_ = leader [0;1]
        reserve trusted (Guid.NewGuid())
        let renewed = fault "retired-certificate" renewedSlot
        fresh <- false
        start renewedSlot
        until "rejection of retired certificate" (fun () ->
            [0;1] |> List.tryPick (fun i ->
                let state = ok i (packet "progress")
                if state.Denied > 0 then Some() else None))
        let rejected = ok renewedSlot (packet "progress")
        check (rejected.Receipts < accepted.Count) "Retired certificate caught up."
        stop renewedSlot
        fresh <- true
        start renewedSlot
        let current,before = verify original
        renewed before

        beginCase "replace-without-quorum"
        let old = (current + 1) % 3
        let other = (current + 2) % 3
        let kept = [current;other;3]
        stop old
        ok 3 { packet "join" with Slot = 3; Addresses = addresses; Run = runId; Pins = pins
                                  RetireOld = true; Config = before } |> ignore
        let candidate = ok 3 (packet "progress")
        let added = ok current { packet "add" with Config = before; Reports = candidate.Reports }
        check (added.Config.Members.Length = 4 && added.Config.Version > before.Version) "Addition did not commit."
        let proofs = confirm added.Config kept
        let removal config reports =
            { packet "remove" with Slot = old; Addresses = addresses; Config = config; Reports = reports }
        let quorumRestored = fault "lose-four-voter-majority" other
        stop other
        let blocked = call current (removal added.Config proofs)
        check (blocked.Op = "not-leader" || blocked.Op = "no-quorum") "Removal was not blocked."
        start other
        let resumed,expanded = leader kept
        quorumRestored expanded
        check (expanded.Version = added.Config.Version && expanded.Members = added.Config.Members)
              "The configuration changed while quorum was lost."
        let final = (ok resumed (removal expanded (confirm expanded kept))).Config
        check (final.Version > expanded.Version && final.Members = (kept |> List.map (fun i -> addresses[i]) |> List.sortBy string))
              "Unexpected replacement membership."
        confirm final kept |> ignore
        reserve resumed (Guid.NewGuid())
        verify kept |> ignore

        beginCase "restart-and-retired-peer"
        let restarted = fault "restart-all" -1
        List.iter stop kept
        List.iter start kept
        restarted (snd (verify kept))
        start old
        Thread.Sleep 1200
        let active,after = verify kept
        check (after.Version = final.Version && after.Members = final.Members) "Retired peer rolled back the configuration."
        check ((call old (packet "leader")).Op <> "ok") "Retired peer gained a quorum."
        reserve active request
        stop active
        let successor,_ = leader (List.except [active] kept)
        reserve successor (Guid.NewGuid())
        start active
        let _,last = verify kept
        check (last.Version = final.Version && last.Members = final.Members) "Membership changed after re-election."
        if keepBackup then
            let live,_ = leader kept
            ok live { packet "backup" with Run = runId } |> ignore
            printfn "Backup %s" (localBackupPath runId)
        check (unresolved.Count = 0 && minority = 0) "Unresolved requests or minority successes."
        passed <- true
    finally
        let mutable clean = true
        for agent in agents do
            try (agent :> IDisposable).Dispose()
            with _ -> clean <- false
        passed <- passed && clean
        log "summary" {| passed = passed; confirmed = accepted.Count; unresolved = unresolved.Count
                         minoritySuccesses = minority; scenario = scenario; cleanup = clean |}
    check passed "Worker cleanup failed. Inspect the test hosts."
    printfn "Verified %d reservations. No unresolved requests." accepted.Count

[<EntryPoint>]
let main args =
    try
        match args with
        | [|"--worker"; bind|] -> Worker.run (IPEndPoint.Parse bind)
        | [|"--local"|] | [|"--local"; "--backup"|] ->
            run (args.Length = 2) (Array.create 4 {Host = None; Address = IPEndPoint(IPAddress.Loopback,0)})
            0
        | [|"--ssh"; path|] -> run false (targets path); 0
        | [|"--reconcile"; journal; backup|] -> RecoveryJournal.local journal backup; 0
        | [|"--interrupt-restore"; run|] -> Recovery.interrupt (Guid.Parse run)
        | [|"--recovery"|] -> Recovery.run None
        | [|"--recovery"; rto; rpo; count|] ->
            match Int64.TryParse rto, Int64.TryParse rpo, Int32.TryParse count with
            | (true,t), (true,p), (true,n) when t >= 0L && p >= 0L && n >= 0 -> Recovery.run (Some(t,p,n))
            | _ -> eprintfn "Specify nonnegative recovery ms, exposure ms and request count."; 2
        | _ -> eprintfn "Usage: Squid.Drill --local [--backup] | --ssh HOSTS | --reconcile JOURNAL BACKUP | --recovery [RTO_MS RPO_MS MAX_REQUESTS]"; 2
    with ex ->
        eprintfn "Drill failed: %s" ex.Message
        1
