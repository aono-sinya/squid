module Squid.Drill.Worker

open System
open System.IO
open System.Net
open System.Net.Security
open System.Net.Sockets
open System.Security.Cryptography
open System.Security.Cryptography.X509Certificates
open System.Threading
open System.Threading.Tasks
open Squid
open Squid.Cluster
open Squid.Reservations.Program
open Squid.Drill.Protocol

// Reset only this worker's incoming Raft streams when the partition changes.
// A separate loopback endpoint keeps the listener under test behind the relay.
type private Relay(address: IPEndPoint, target: IPEndPoint) =
    let listener = new TcpListener(address)
    do listener.Start()
    let stop = new CancellationTokenSource()
    let mutable connections = new CancellationTokenSource()
    let bridge (incoming: TcpClient) (token: CancellationToken) = task {
        use client = incoming
        use server = new TcpClient()
        try
            do! server.ConnectAsync(target, token)
            let left,right = client.GetStream(),server.GetStream()
            let! _ = Task.WhenAny(left.CopyToAsync(right, token),right.CopyToAsync(left, token))
            ()
        with
        | :? OperationCanceledException | :? SocketException | :? IOException -> ()
    }
    let pump = task {
        try
            while not stop.IsCancellationRequested do
                let! client = listener.AcceptTcpClientAsync(stop.Token)
                bridge client (Volatile.Read(&connections).Token) |> ignore
        with :? OperationCanceledException -> ()
    }
    member _.Address = listener.LocalEndpoint :?> IPEndPoint
    member _.Reset() =
        let previous = Interlocked.Exchange(&connections, new CancellationTokenSource())
        previous.Cancel()
    interface IDisposable with
        member _.Dispose() =
            stop.Cancel()
            pump.GetAwaiter().GetResult()
            listener.Stop()
            connections.Cancel()
            connections.Dispose()
            stop.Dispose()

let private issue () =
    use key = RSA.Create(2048)
    let request = CertificateRequest("CN=squid-drill",key,HashAlgorithmName.SHA256,RSASignaturePadding.Pkcs1)
    use cert = request.CreateSelfSigned(DateTimeOffset.UtcNow.AddMinutes(-5.),DateTimeOffset.UtcNow.AddHours 2.)
    // Schannel needs a key container for server authentication on Windows.
    X509CertificateLoader.LoadPkcs12(cert.Export(X509ContentType.Pfx),null)

let private publicPin (cert: X509Certificate) = Convert.ToBase64String(cert.GetRawCertData())
let private wait (work: Task<'T>) = work.GetAwaiter().GetResult()

let private result reply = function
    | Ok value -> reply value
    | Error (NotLeader _) -> packet "not-leader"
    | Error NoQuorum -> packet "no-quorum"
    | Error OutcomeUnknown -> packet "unknown"
    | Error DeadlineExceeded -> packet "deadline"
    | Error e -> failwithf "Unexpected drill error %A" e

let private configured config = { packet "ok" with Config = config }
let private report (p: MemberProgress) = { configured p.Configuration with Reports = [|p|] }

let run (address: IPEndPoint) =
    use original = issue ()
    use replacement = issue ()
    let listener = new TcpListener(IPAddress.Loopback,0)
    listener.Start()
    let local = listener.LocalEndpoint :?> IPEndPoint
    use relay = new Relay(address,local)
    listener.Stop()
    let root = Directory.CreateTempSubdirectory("squid-drill-")
    let mutable running: ClusterNode<Reservation,Stock> option = None
    let mutable feed: ISystemSubscription<ClusterEvent> option = None
    let diagnostics (status: LocalNodeStatus) =
        let names = ResizeArray<string>()
        let mutable missed = 0L
        let rec drain (source: ISystemSubscription<ClusterEvent>) =
            match source.TryRead() with
            | Ok (Some item) ->
                missed <- missed + item.Missed
                names.Add(
                    match item.Event with
                    | ClusterEvent.RoleChanged role -> "role:" + string role
                    | ClusterEvent.MemberAdded _ -> "added"
                    | ClusterEvent.MemberRemoved _ -> "removed"
                    | ClusterEvent.Stopped _ -> "stopped")
                drain source
            | Ok None | Error Closed -> ()
            | Error e -> failwithf "Event read failed: %A" e
        feed |> Option.iter drain
        { Role = string status.Role; Committed = status.CommittedIndex; Lag = status.ApplyLag
          NoQuorum = status.NoQuorumFailures; Unknown = status.UnknownOutcomes
          Rejected = status.QueueRejections; Timeouts = status.QueueTimeouts
          Events = names.ToArray(); Missed = missed }
    let mutable blocked = Set.empty<string>
    let mutable denied = 0
    let close () =
        running |> Option.iter (fun node -> (node :> IAsyncDisposable).DisposeAsync().AsTask().GetAwaiter().GetResult())
        running <- None
    let respond msg =
        Console.Out.WriteLine(encode msg)
        Console.Out.Flush()
    let start (m: Packet) =
        if running.IsSome || m.Addresses[m.Slot] <> relay.Address then failwith "Invalid worker slot"
        let cert = if m.Fresh then replacement else original
        let pins =
            m.Addresses |> Array.mapi (fun i ep ->
                let old = m.Pins[i]
                let allowed =
                    if i <> renewedSlot then [old]
                    elif m.RetireOld && (i <> m.Slot || m.Fresh) then [m.Pins[4]]
                    else [old;m.Pins[4]]
                ep, allowed |> List.map (Convert.FromBase64String >> X509CertificateLoader.LoadCertificate)) |> Array.toList
        let transport =
            try PeerTls.transport local relay.Address cert pins
            finally for _,certs in pins do for c in certs do c.Dispose()
        let server = transport.SslOptions.ServerOptions
        let validate = server.RemoteCertificateValidationCallback
        server.RemoteCertificateValidationCallback <-
            RemoteCertificateValidationCallback(fun sender remote chain errors ->
                let approved = validate.Invoke(sender,remote,chain,errors)
                if not approved && not (isNull remote) && publicPin remote = m.Pins[renewedSlot] then
                    Interlocked.Increment(&denied) |> ignore
                approved && not ((Volatile.Read(&blocked)).Contains(publicPin remote)))
        let options =
            { Cluster.options m.Run root.FullName relay.Address (List.ofArray m.Addresses[..2]) with
                Transport = transport; Timeout = TimeSpan.FromSeconds 5. }
        let node =
            if m.Op = "join" then Cluster.startJoiningAsync options schema commands m.Config
            else Cluster.startAsync options schema commands
        running <- Some (wait node)
        feed <- Some (running.Value.SubscribeSystem() |> Result.defaultWith (fun e -> failwithf "Subscribe failed: %A" e))
        packet "ok"
    let handle (m: Packet) =
        let node () = running.Value
        match m.Op with
        | "start" | "join" -> start m
        | "stop" -> close (); packet "ok"
        | "partition" ->
            Volatile.Write(&blocked,Set.ofArray m.Pins)
            relay.Reset()
            packet "ok"
        | "leader" -> wait ((node()).GetMembershipAsync()) |> result configured
        | "backup" when IPAddress.IsLoopback address.Address && m.Run <> Guid.Empty ->
            wait ((node()).BackupAsync(localBackupPath m.Run)) |> result (fun _ -> packet "ok")
        | "progress" -> wait ((node()).GetMemberProgressAsync()) |> result report
        | "catchup" -> wait ((node()).WaitForCatchUpAsync m.Config) |> result report
        | "add" -> wait ((node()).AddMemberAsync(m.Config,Array.exactlyOne m.Reports)) |> result configured
        | "remove" -> wait ((node()).RemoveMemberAsync(m.Config,m.Addresses[m.Slot],List.ofArray m.Reports)) |> result configured
        | "read" ->
            wait ((node()).ReadAsync(fun view ->
                let rows = view.Find(bySku,sku)
                { packet "ok" with Stock = (available view sku).Available
                                   Total = rows |> Array.sumBy _.Quantity
                                   Orders = rows |> Array.map _.Id })) |> result id
        | "reserve" | "lose-reply" ->
            let order = { Id = m.Id; Sku = sku; Quantity = quantity }
            wait ((node()).ExecuteAsync(m.Id,order))
            |> result (fun value ->
                // Discard the committed response on the server side. Only the
                // fault injection acknowledgement reaches the coordinator.
                if m.Op = "lose-reply" then packet "dropped"
                else { packet "ok" with Stock = value.Available })
        | "lookup" ->
            wait ((node()).LookupAsync m.Id)
            |> result (function Some value -> { packet "ok" with Stock = value.Available } | None -> packet "missing")
        | _ -> failwith "Unknown command"
    try
        respond { packet "ready" with Addresses = [|relay.Address|]; Pins = [|publicPin original;publicPin replacement|] }
        let mutable line = Console.ReadLine()
        while not (isNull line) do
            let previous = running
            let reply = handle (decode line)
            match Option.orElse previous running with
            | Some node ->
                let status = node.LocalStatus
                respond { reply with Applied = status.AppliedIndex; Receipts = status.ReceiptCount
                                     Denied = Volatile.Read(&denied); Diagnostics = diagnostics status }
                if running.IsNone then
                    feed |> Option.iter _.Dispose()
                    feed <- None
            | None -> respond reply
            line <- Console.ReadLine()
        0
    finally
        close ()
        feed |> Option.iter _.Dispose()
        if root.Parent.FullName = DirectoryInfo(Path.GetTempPath()).FullName.TrimEnd(Path.DirectorySeparatorChar)
           && root.Name.StartsWith("squid-drill-") then root.Delete(true)
