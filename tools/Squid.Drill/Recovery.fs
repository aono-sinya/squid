module Squid.Drill.Recovery

open System
open System.Diagnostics
open System.IO
open System.Net
open System.Net.Sockets
open System.Reflection
open System.Security.Cryptography
open System.Text.Json
open System.Threading
open System.Threading.Tasks
open Squid
open Squid.Cluster
open Squid.Reservations.Program
open Squid.Drill.Protocol
open Squid.Drill.RecoveryJournal

type private Model(version: int) =
    let schema = Schema()
    let inventory = schema.DefineSet("stock",Durable,1,(fun (s: Stock) -> s.Sku),Codec.string,Codec.json<Stock>)
    let table = if version = 1 then "orders" else "reservations"
    let orders = schema.DefineSet(table,Durable,version,(fun (o: Reservation) -> o.Id),Codec.guid,Codec.json<Reservation>)
    let index = schema.DefineIndex(orders,"sku",(fun o -> o.Sku),Codec.string,version)
    let events = schema.DefineOutbox("payments",version,Codec.guid)
    let mutable calls = 0
    let reserve (tx: ITransaction) (o: Reservation) =
        Interlocked.Increment(&calls) |> ignore
        let count = tx.TryGet(inventory,sku) |> Option.map _.Available |> Option.defaultValue initial
        if o.Sku <> sku || o.Quantity <= 0 || o.Quantity > count || tx.TryGet(orders,o.Id).IsSome then
            Error "Rejected reservation"
        else
            let remaining = { Sku = sku; Available = count-o.Quantity }
            tx.Put(inventory,remaining)
            tx.Put(orders,o)
            events.Enqueue(tx,o.Id) |> ignore
            Ok remaining
    member _.Schema = schema
    member _.Orders = orders
    member _.Events = events
    member _.HandlerCalls = Volatile.Read(&calls)
    member _.Commands = { commands with Handle = reserve }
    member _.Read (v: IReadView) =
        let rows = v.Find(index,sku)
        let remaining = (v.TryGet(inventory,sku) |> Option.get).Available
        let pending = events.Pending(v,100)
        let ids = rows |> Array.map _.Id |> Set.ofArray
        check (rows.Length = ids.Count && rows.Length = (v.Scan orders).Length &&
               (rows |> Array.sumBy _.Quantity) + remaining = initial) "Stock or index mismatch."
        check (pending.Length = ids.Count && (pending |> Array.map _.Payload |> Set.ofArray) = ids)
              "Outbox does not match recovered orders."
        remaining,pending

type private Node = ClusterNode<Reservation,Stock>
let private rootOf (id: Guid) = Path.GetFullPath(Path.Combine(".squid-drill","recovery-" + string id))
let private path (root: string) (name: string) = Path.Combine(root,name)

let private endpoints () =
    let listeners = List.init 3 (fun _ -> new TcpListener(IPAddress.Loopback,0))
    try
        for listener in listeners do listener.Start()
        listeners |> List.map (fun listener -> listener.LocalEndpoint :?> IPEndPoint)
    finally
        for listener in listeners do listener.Stop()

let private withLeader id directory members (model: Model) action =
    let nodes = ResizeArray<Node>()
    try
        for i,endpoint in List.indexed members do
            let options = Cluster.options id (path directory (string i)) endpoint members
            nodes.Add(Cluster.startAsync options model.Schema model.Commands |> wait)
        let watch = Stopwatch.StartNew()
        let rec elect () =
            match nodes |> Seq.tryFind (fun n -> n.IsLeader && (n.CheckReadinessAsync() |> wait |> Result.isOk)) with
            | Some n -> n
            | None when watch.Elapsed.TotalSeconds > 25. -> failwith "No majority-confirmed leader."
            | None -> Thread.Sleep 50; elect ()
        action (elect ())
    finally
        nodes |> Seq.map (fun n -> (n :> IAsyncDisposable).DisposeAsync().AsTask())
              |> Task.WhenAll |> fun all -> all.GetAwaiter().GetResult()

let private fingerprint directory =
    Directory.GetFiles(directory,"*",SearchOption.AllDirectories)
    |> Array.map (fun file ->
        use input = File.OpenRead file
        Path.GetRelativePath(directory,file), Convert.ToHexString(SHA256.HashData input))
    |> Map.ofArray

type Evidence = { Request: Guid; Event: Guid; Input: string; Kind: string }

let private evidence kind (msg: OutboxMessage<Guid>) =
    { Request = msg.Payload; Event = msg.EventId; Input = digest (order msg.Payload "reserve"); Kind = kind }

let private capture run root (model: Model) (node: Node) =
    use journal = File.Open(path root "journal.jsonl", FileMode.CreateNew, FileAccess.Write)
    use externalLog = File.Open(path root "external.jsonl", FileMode.CreateNew, FileAccess.Write)
    let log kind data = append journal {| run = run; utc = DateTimeOffset.UtcNow; kind = kind; data = data |}
    log "setup" {| mode = "recovery" |}
    let mutable sequence = 0
    let submit request (key: SessionRequest option) variant expected =
        sequence <- sequence + 1
        let command = order request variant
        let session,serial = match key with Some k -> k.SessionId,k.Sequence | None -> Guid.Empty,0L
        log "send" {| sequence = sequence; request = request; input = digest command
                      variant = variant; session = session; serial = serial |}
        let actual =
            match key with
            | Some k -> node.ExecuteSessionAsync(k,command) |> wait
            | None -> node.ExecuteAsync(request,command) |> wait
        let reply =
            match actual with
            | Ok _ when expected = "dropped" -> "dropped" // suppress the reply after the commit
            | Ok _ -> "ok"
            | Error (Rejected _) -> "rejected"
            | Error RequestConflict -> "conflict"
            | Error e -> failwithf "Unexpected result %A" e
        check (reply = expected) "Unexpected reservation outcome."
        log "reply" {| sequence = sequence; request = request; result = reply |}

    let session,expired = Guid.NewGuid(),Guid.NewGuid()
    let key id n = Some { SessionId = id; Sequence = n }
    let first = Guid.NewGuid()
    submit first None "reserve" "dropped"
    submit (Guid.NewGuid()) None "overstock" "rejected"
    submit first None "changed" "conflict"
    for id in [session;expired] do node.OpenSessionAsync id |> wait |> require
    submit (Guid.NewGuid()) (key session 1L) "reserve" "ok"
    node.AcknowledgeAsync(session,1L) |> wait |> require
    submit (Guid.NewGuid()) (key session 2L) "overstock" "rejected"
    submit (Guid.NewGuid()) (key session 3L) "reserve" "ok"
    submit (Guid.NewGuid()) (key expired 1L) "reserve" "ok"
    node.ExpireSessionAsync expired |> wait |> require

    // The mock receiver durably records the event before losing its response.
    // The sender therefore still has this exact event in its outbox at the cut.
    let deliver (msg: OutboxMessage<Guid>) _ = task {
        append externalLog (evidence "delivered" msg)
        raise (IOException "Simulated delivery reply loss")
    }
    try
        node.DispatchOutboxAsync(model.Events,1,deliver,(fun _ _ -> failwith "Unexpected acknowledgement"))
        |> wait |> ignore
        failwith "Expected a lost delivery response."
    with :? IOException as e when e.Message = "Simulated delivery reply loss" -> ()
    let baseline = node.ReadAsync model.Read |> wait |> require
    let backup = path root "backup"
    let saved = node.BackupAsync(backup,{ BackupOptions.Default with PartBytes = 128L }) |> wait |> require
    let info = Backup.verifyAsync model.Schema backup |> wait
    check (saved.Info = info && info.SourceClusterId = Some run) "Backup verification mismatch."
    let cut = sequence
    submit (Guid.NewGuid()) None "reserve" "dropped"
    submit (Guid.NewGuid()) (key session 4L) "reserve" "ok"
    let _,all = node.ReadAsync model.Read |> wait |> require
    for msg in all do
        append externalLog (evidence "paid" msg)
    let watch = Stopwatch.StartNew()
    let fault = DateTimeOffset.UtcNow
    log "fault" {| fault = "source-offline"; afterSequence = cut |}
    info,baseline,session,cut,fault,watch

let private damageCopy root (model: Model) =
    let damaged = Directory.CreateDirectory(path root "damaged")
    for file in Directory.GetFiles(path root "backup") do
        File.Copy(file,path damaged.FullName (Path.GetFileName file))
    do
        use file = File.Open(Directory.GetFiles(damaged.FullName,"part-*.bin")[0], FileMode.Open,FileAccess.ReadWrite)
        let b = file.ReadByte()
        file.Position <- 0L
        file.WriteByte(byte (b ^^^ 1))
    let target = path root "invalid-restore"
    let mustReject op =
        try op (); failwith "Corrupt part was accepted."
        with :? InvalidDataException -> ()
    mustReject (fun () -> Backup.verifyAsync model.Schema damaged.FullName |> wait |> ignore)
    mustReject (fun () ->
        Cluster.restoreAsync (Guid.NewGuid()) (endpoints ()) model.Schema model.Commands damaged.FullName target |> wait |> ignore)
    check (not (Directory.Exists target)) "Published a corrupt backup."

let private migrate root (source: Model) (target: Model) =
    let backup = path root "backup"
    let plan = Cluster.migrationPlan "drill-v2" source.Schema source.Commands target.Schema target.Commands
    plan.Transform(source.Orders,target.Orders,id)
    plan.TransformOutbox(source.Events,target.Events,id)
    plan.ValidateAsync backup |> wait |> require |> ignore
    let converted = path root "converted"
    plan.MigrateAsync(backup,path root "work",converted) |> wait |> require |> ignore
    converted

// Executed only in a separate drill process. Exit bypasses the staging cleanup.
let interrupt run =
    let model = Model 2
    let root = rootOf run
    let options = { RestoreOptions.Default with
                        ReplicasWritten = Some { new IProgress<int> with
                                                    member _.Report n = if n = 1 then Environment.Exit 42 } }
    Cluster.restoreWithOptionsAsync (Guid.NewGuid()) (endpoints ()) model.Schema model.Commands
                                    (path root "converted") (path root "interrupted") options |> wait |> ignore
    1

let private interruptAndCheck (run: Guid) root =
    let start = ProcessStartInfo("dotnet", UseShellExecute = false, CreateNoWindow = true)
    for arg in [Assembly.GetExecutingAssembly().Location; "--interrupt-restore"; string run] do
        start.ArgumentList.Add arg
    use child = Process.Start start
    if not (child.WaitForExit 30000) then
        child.Kill(true)
        failwith "Restore child timed out."
    check (child.ExitCode = 42 && not (Directory.Exists(path root "interrupted"))) "Interrupted restore was not isolated."
    let stage = Directory.GetDirectories(root,".squid-staging-*") |> Array.exactlyOne
    check (File.Exists(Path.Combine(stage,"0","cluster.seed")) && not (Directory.Exists(path stage "1")))
          "Expected one staged replica."

let private assess root (entries: Entry[]) (statuses: BackupRequest[]) (pending: OutboxMessage<Guid>[]) cut =
    let evidence =
        File.ReadAllLines(path root "external.jsonl")
        |> Array.map (fun line -> JsonSerializer.Deserialize<Evidence>(line))
    let payments = evidence |> Array.filter (fun e -> e.Kind = "paid")
    let deliveries = evidence |> Array.filter (fun e -> e.Kind = "delivered")
    check (evidence.Length = 7 && payments.Length = 6 && deliveries.Length = 1 &&
           (payments |> Array.distinctBy _.Request).Length = payments.Length &&
           (payments |> Array.distinctBy _.Event).Length = payments.Length) "Unexpected external ledger."
    let matches id event (e: Evidence) =
        e.Request = id && e.Event = event && e.Input = digest (order id "reserve")
    for msg in pending do
        check (payments |> Array.exists (matches msg.Payload msg.EventId)) "Missing payment for restored event."
    for receipt in deliveries do
        check (pending |> Array.exists (fun msg -> matches msg.Payload msg.EventId receipt))
              "Delivery does not match restored EventId."
    for payment in payments do
        check (entries |> Array.exists (fun e -> e.Order.Id = payment.Request && e.Digest = payment.Input))
              "Orphan payment."
    Array.map2 (fun (entry: Entry) status ->
        let id = entry.Order.Id
        let event = pending |> Array.tryFind (fun m -> m.Payload = id && entry.Order.Quantity = quantity)
        let payment = payments |> Array.tryFind (fun p -> p.Request = id && p.Input = entry.Digest)
        let delivered = deliveries |> Array.exists (fun receipt -> receipt.Request = id && receipt.Input = entry.Digest)
        let action =
            match status with
            | BackupRequest.Conflict -> "resolve-input-conflict"
            | BackupRequest.NotRecorded when payment.IsSome -> "reconcile-payment-with-missing-order"
            | BackupRequest.NotRecorded -> "check-original-outcome"
            | BackupRequest.Expired | BackupRequest.Acknowledged -> "confirm-client-record"
            | BackupRequest.Rejected -> "retain-rejection"
            | BackupRequest.Accepted when delivered -> "verify-delivery-before-ack"
            | BackupRequest.Accepted -> "confirm-pending-event"
        {| sequence = entry.Sequence; request = id; sentUtc = entry.Sent; reply = entry.Reply
           session = entry.Key |> Option.map _.SessionId; serial = entry.Key |> Option.map _.Sequence
           category = classify status; status = string status; afterCut = entry.Sequence > cut
           paid = payment.IsSome; paymentEvent = payment |> Option.map _.Event
           pendingEvent = event |> Option.map _.EventId; delivered = delivered
           hold = status <> BackupRequest.Rejected; action = action |}) entries statuses

let run goals =
    let runId = Guid.NewGuid()
    let root = rootOf runId
    Directory.CreateDirectory root |> ignore
    printfn "Recovery workspace %s" root
    let live,backup = path root "source",path root "backup"
    let source,target = Model 1, Model 2
    let info,baseline,session,cut,fault,watch =
        withLeader runId live (endpoints ()) source (capture runId root source)
    let protectedFiles = fingerprint live, fingerprint backup
    let journal = read (path root "journal.jsonl") true
    let entries = snd journal
    let original,expected = reconcile source.Schema source.Commands backup journal
    let expectedStatuses =
        [| BackupRequest.Accepted; BackupRequest.Rejected; BackupRequest.Conflict
           BackupRequest.Acknowledged; BackupRequest.Rejected; BackupRequest.Accepted
           BackupRequest.Expired; BackupRequest.NotRecorded; BackupRequest.NotRecorded |]
    check (info = original && expected = expectedStatuses) "Unexpected receipt classifications."
    damageCopy root source
    let converted = migrate root source target
    let migrated,statuses = reconcile target.Schema target.Commands converted journal
    check (migrated.Position = info.Position && migrated.CapturedAtUtc = info.CapturedAtUtc && expected = statuses)
          "Migration changed the recovery point or receipts."
    interruptAndCheck runId root
    let newId,members = Guid.NewGuid(),endpoints ()
    let destination = path root "restored"
    let restored = Cluster.restoreAsync newId members target.Schema target.Commands converted destination |> wait
    check (restored = migrated) "Restore metadata mismatch."
    let report = path root "report.json"
    let duration,rows =
        withLeader newId destination members target (fun node ->
            let recovered = node.ReadAsync target.Read |> wait |> require
            check (recovered = baseline) "Restored inventory or outbox changed."
            let status = node.SessionStatusAsync(session) |> wait |> require
            check (status.IsSealed && status.LastSequence = 3L) "Old session is not sealed."
            // Probe with a new, unused key, never a missing business request.
            let probe = { SessionId = session; Sequence = status.LastSequence + 2L }
            let refused = node.ExecuteSessionAsync(probe,order (Guid.NewGuid()) "reserve") |> wait
            check (refused = Error SessionSealed) "New command accepted on an old session."
            let rows = assess root entries statuses (snd recovered) cut
            for row in rows do
                if row.status = "Accepted" then
                    let reply =
                        match row.session,row.serial with
                        | Some id,Some serial -> node.LookupSessionAsync({ SessionId = id; Sequence = serial })
                        | _ -> node.LookupAsync row.request
                    check ((reply |> wait |> require).IsSome) "Committed response was not restored."
            node.OpenSessionAsync(Guid.NewGuid()) |> wait |> require
            check (node.ReadAsync target.Read |> wait |> require = baseline) "Unexpected business write after recovery."
            node.CheckReadinessAsync() |> wait |> require
            watch.Stop()
            watch.ElapsedMilliseconds,rows)
    check (protectedFiles = (fingerprint live, fingerprint backup)) "Source directory or backup changed."
    check (target.HandlerCalls = 0) "A business handler ran during reconciliation or restore."
    let gapMs = int64 (Math.Ceiling((fault - info.CapturedAtUtc).TotalMilliseconds))
    let gapRequests = rows |> Array.filter _.afterCut |> Array.length
    check (gapMs >= 0L && gapRequests = 2) "Invalid recovery interval."
    let within = goals |> Option.map (fun (rto,rpo,count) -> duration <= rto && gapMs <= rpo && gapRequests <= count)
    let held = rows |> Array.filter _.hold |> Array.map _.sequence
    let summary =
        {| run = runId; restoredClusterId = newId; sourcePosition = info.Position
           capturedUtc = info.CapturedAtUtc; faultUtc = fault
           recoveryMs = duration; exposureMs = gapMs; exposedRequests = gapRequests
           targetRecoveryMs = goals |> Option.map (fun (t,_,_) -> t)
           targetExposureMs = goals |> Option.map (fun (_,t,_) -> t)
           targetRequests = goals |> Option.map (fun (_,_,n) -> n)
           withinTargets = within; technicalReadiness = true; resumeApproved = false
           originalUnchanged = true; corruptCopyRejected = true; interruptedRestoreIsolated = true
           oldSessionSealed = true; automaticallyReissued = target.HandlerCalls; reviewSequences = held; requests = rows |}
    use output = File.Open(report,FileMode.CreateNew,FileAccess.Write)
    JsonSerializer.Serialize(output,summary,JsonSerializerOptions(WriteIndented=true))
    output.Flush true
    printfn "Report %s" report
    for row in rows do printfn "%d %O %s %s" row.sequence row.request row.status row.action
    printfn "Technical recovery %d ms. Exposure %d ms, %d requests. Holds %d. No automatic reissue." duration gapMs gapRequests held.Length
    match within with
    | Some false -> eprintfn "Recovery target exceeded."; 3
    | _ -> 0
