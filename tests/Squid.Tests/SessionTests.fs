module Squid.Tests.SessionTests

open System
open System.IO
open System.Net
open System.Net.Http
open System.Security.Cryptography
open System.Security.Cryptography.X509Certificates
open System.Threading
open System.Threading.Tasks
open Xunit
open Squid
open Squid.Cluster
open Squid.Tests.ClusterTests
open Squid.Reservations
open Microsoft.AspNetCore.Builder
open Microsoft.AspNetCore.Http
open Microsoft.Extensions.Logging

let private equal expected actual =
    if expected <> actual then failwithf "Expected %A, got %A" expected actual

let private expect expected operation = task {
    let! actual = (operation: Task<_>)
    equal expected actual
}

[<Fact>]
let ``client survives lost responses and failover without executing a sequence twice`` () = task {
    let mutable calls = 0
    use group = new Group(onCommand = (fun () -> calls <- calls + 1))
    do! group.StartAll()
    let! first = group.Leader()
    let mutable lost = false
    let send ep request token = task {
        let! result = group.Dispatch ep request token
        match request, result with
        | ClientRequest.ExecuteSession _, Ok _ when not lost ->
            lost <- true
            do! group.Stop first
            return raise (IOException "Lost response")
        | _ -> return result
    }
    let client = ClusterClient(group.Members, Codec.int32, send)
    do! client.FindLeaderAsync() |> expect (Ok group.Members[first])
    let id = Guid.NewGuid()
    let key n = { SessionId = id; Sequence = n }
    do! client.ExecuteSessionAsync(key 1L, 2) |> expect (Error UnknownSession)
    do! client.OpenSessionAsync id |> expect (Ok ())
    do! client.ExecuteSessionAsync(key 2L, 2) |> expect (Error InvalidSequence)
    do! client.ExecuteSessionAsync(key 1L, 2) |> expect (Ok 2)
    Assert.True lost
    do! client.LookupSessionAsync(key 1L) |> expect (Ok (Some 2))
    do! client.ExecuteSessionAsync(key 1L, 7) |> expect (Error RequestConflict)
    do! client.ExecuteSessionAsync(key 2L, -5) |> expect (Error (Rejected "negative"))
    do! client.LookupSessionAsync(key 2L) |> expect (Error (Rejected "negative"))
    do! client.AcknowledgeAsync(id, 3L) |> expect (Error InvalidSequence)
    do! client.AcknowledgeAsync(id, 1L) |> expect (Ok ())
    do! client.AcknowledgeAsync(id, 1L) |> expect (Ok ())
    do! client.LookupSessionAsync(key 1L) |> expect (Error AlreadyAcknowledged)
    do! client.ExecuteSessionAsync(key 1L, 2) |> expect (Error AlreadyAcknowledged)
    let legacy = Guid.NewGuid()
    do! client.LookupAsync legacy |> expect (Ok None)
    do! client.ExecuteAsync(legacy, 1) |> expect (Ok 3)
    do! client.LookupAsync legacy |> expect (Ok (Some 3))
    let! second = group.Leader()
    let status = (group.Node second).LocalStatus
    equal 2 status.ReceiptCount
    equal 12L status.ResponseBytes
    equal 1 status.LegacyReceiptCount
    equal 4L status.LegacyResponseBytes
    equal 3 calls
    do! group.Start first
    for i in 0..2 do do! group.Stop i
    do! group.StartAll()
    let! _ = group.Leader()
    do! client.ExecuteSessionAsync(key 1L, 2) |> expect (Error AlreadyAcknowledged)
    do! client.ExecuteSessionAsync(key 2L, -5) |> expect (Error (Rejected "negative"))
    do! client.ExecuteSessionAsync(key 3L, 1) |> expect (Ok 4)
    do! client.ExpireSessionAsync id |> expect (Ok ())
    do! client.ExpireSessionAsync id |> expect (Ok ())
    do! client.OpenSessionAsync id |> expect (Error SessionExpired)
    do! client.ExecuteSessionAsync(key 3L, 1) |> expect (Error SessionExpired)
    let! active = group.Leader()
    equal 1 (group.Node active).LocalStatus.ReceiptCount
    equal 4L (group.Node active).LocalStatus.ResponseBytes
    equal 4 calls
}

[<Fact>]
let ``retry has one deadline and never follows an unconfigured endpoint or retries denial`` () = task {
    let members = endpoints () |> List.ofArray
    let mutable attempts = 0
    let mutable denial = false
    let mutable hang = false
    let send ep _ _ : Task<Result<ClientResponse<int>,ClusterError>> =
        Assert.Contains(ep, members)
        attempts <- attempts + 1
        if denial then Task.FromResult(Error AccessDenied)
        elif hang then TaskCompletionSource<Result<ClientResponse<int>,ClusterError>>().Task
        else Task.FromResult(Error (NotLeader (Some (IPEndPoint(IPAddress.Loopback, 0)))))
    let client = ClusterClient(members, Codec.int32, send, timeout = TimeSpan.FromMilliseconds 250.,
                               retryDelay = TimeSpan.FromMilliseconds 10.)
    do! client.FindLeaderAsync() |> expect (Error DeadlineExceeded)
    Assert.True(attempts > 1)
    hang <- true
    do! client.ExecuteAsync(Guid.NewGuid(), 1) |> expect (Error OutcomeUnknown)
    attempts <- 0
    denial <- true
    do! client.ExecuteAsync(Guid.NewGuid(), 1) |> expect (Error AccessDenied)
    equal 1 attempts
}

[<Fact>]
let ``unresponsive first endpoint cannot consume the whole retry deadline`` () = task {
    let members = endpoints () |> List.ofArray
    let id = Guid.NewGuid()
    let mutable seen = []
    let send ep request (_: CancellationToken) : Task<Result<ClientResponse<int>,ClusterError>> =
        seen <- (ep, request) :: seen
        if ep = members.Head then
            TaskCompletionSource<Result<ClientResponse<int>,ClusterError>>().Task
        else Task.FromResult(Ok (ClientResponse.Value 5))
    let client = ClusterClient(members, Codec.int32, send, timeout = TimeSpan.FromSeconds 1.)
    do! client.ExecuteAsync(id, 5) |> expect (Ok 5)
    equal [members[1], ClientRequest.Execute(id,5); members[0], ClientRequest.Execute(id,5)] seen
}

[<Fact>]
let ``large receipt snapshots preserve only the unacknowledged suffix after restart`` () = task {
    let padded =
        { Codec.int32 with
            Encode = fun n -> Array.append (Codec.int32.Encode n) (Array.zeroCreate 65536)
            Decode = fun bytes -> Codec.int32.Decode bytes[0..3] }
    use group = new Group(reply = padded, configure = (fun options -> { options with SnapshotEvery = 2 }))
    do! group.StartAll()
    let! first = group.Leader()
    let node = group.Node first
    let id = Guid.NewGuid()
    let key n = { SessionId = id; Sequence = int64 n }
    do! node.OpenSessionAsync id |> expect (Ok ())
    for n in 1..6 do
        let timer = System.Diagnostics.Stopwatch.StartNew()
        let! result = node.ExecuteSessionAsync(key n, 1)
        if result <> Ok n then
            let status = node.LocalStatus
            failwithf "Expected Ok %d, got %A after %O (role %A, committed %d, applied %d)"
                n result timer.Elapsed status.Role status.CommittedIndex status.AppliedIndex
    do! node.AcknowledgeAsync(id, 4L) |> expect (Ok ())
    do! node.AcknowledgeAsync(id, 2L) |> expect (Ok ())
    for i in 0..2 do do! group.Stop i
    do! group.StartAll()
    let! next = group.Leader()
    let restarted = group.Node next
    equal 2 restarted.LocalStatus.ReceiptCount
    equal (2L * 65540L) restarted.LocalStatus.ResponseBytes
    do! restarted.ExecuteSessionAsync(key 4, 1) |> expect (Error AlreadyAcknowledged)
    do! restarted.ExecuteSessionAsync(key 5, 1) |> expect (Ok 5)
    do! restarted.ExecuteSessionAsync(key 6, 1) |> expect (Ok 6)
    do! restarted.AcknowledgeAsync(id, 6L) |> expect (Ok ())
    equal 0L restarted.LocalStatus.ResponseBytes
    do! group.Read restarted |> expect (Ok (Some 6))
}

[<Fact>]
let ``HTTP client routes authenticated operations and denies anonymous and read-only updates`` () = task {
    use group = new Group()
    do! group.StartAll()
    let! _ = group.Leader()
    let readKey, writeKey = Guid.NewGuid().ToString("N"), Guid.NewGuid().ToString("N")
    let access = Rpc.Access(readKey, writeKey)
    let host i =
        let builder = WebApplication.CreateSlimBuilder()
        builder.Logging.ClearProviders() |> ignore
        let app = builder.Build()
        app.Urls.Add("http://127.0.0.1:0")
        let handle = Rpc.handle access group.Members group.Commands (group.Node i)
        Rpc.mapHealth app access (group.Node i)
        Rpc.mapMembership app access (group.Node i)
        app.MapPost("/rpc", Func<HttpContext, Rpc.Request, Task<IResult>>(handle)) |> ignore
        app
    use a = host 0
    use b = host 1
    use c = host 2
    let apps = [|a; b; c|]
    for app in apps do do! app.StartAsync()
    use http = new HttpClient()
    let! elected = group.Leader()
    let probe index name auth expected = task {
        use request = new HttpRequestMessage(HttpMethod.Get, Seq.exactlyOne apps[index].Urls + "/health/" + name)
        if auth then request.Headers.Authorization <- Headers.AuthenticationHeaderValue("Bearer",readKey)
        use! response = http.SendAsync request
        equal expected (int response.StatusCode)
    }
    for path in ["live";"local";"ready"] do do! probe elected path false 401
    let follower = (elected + 1) % 3
    do! probe follower "live" true 200
    do! probe follower "local" true 200
    do! probe follower "ready" true 503
    do! probe elected "ready" true 200
    let connect token =
        Rpc.client http token group.Members (fun i -> Seq.exactlyOne apps[i].Urls) Codec.int32 Codec.int32
    let reader, writer = connect readKey, connect writeKey
    let! membership = (group.Node elected).GetMembershipAsync()
    let current = match membership with Ok config -> config | Error e -> failwithf "%A" e
    let routes =
        group.Members |> List.mapi (fun i raft ->
            { Raft = raft; Api = IPEndPoint(IPAddress.Loopback, Uri(Seq.exactlyOne apps[i].Urls).Port) })
    let dynamic token = Rpc.dynamicClient token current routes Codec.int32 Codec.int32
    do! (dynamic "unknown").RefreshMembershipAsync() |> expect (Error AccessDenied)
    let routed = dynamic readKey
    do! routed.RefreshMembershipAsync() |> expect (Ok current)
    do! routed.FindLeaderAsync() |> expect (Ok group.Members[elected])
    do! routed.ExecuteAsync(Guid.NewGuid(), 9) |> expect (Error AccessDenied)
    let id = Guid.NewGuid()
    let key = { SessionId = id; Sequence = 1L }
    do! (connect "unknown").FindLeaderAsync() |> expect (Error AccessDenied)
    do! reader.OpenSessionAsync id |> expect (Error AccessDenied)
    do! writer.OpenSessionAsync id |> expect (Ok ())
    do! reader.ExecuteSessionAsync(key, 4) |> expect (Error AccessDenied)
    do! writer.ExecuteSessionAsync(key, 1) |> expect (Ok 1)
    do! reader.LookupSessionAsync key |> expect (Ok (Some 1))
    do! reader.AcknowledgeAsync(id, 1L) |> expect (Error AccessDenied)
    do! writer.AcknowledgeAsync(id, 1L) |> expect (Ok ())
    do! reader.LookupSessionAsync key |> expect (Error AlreadyAcknowledged)
    let! result = reader.SessionStatusAsync id
    equal (Ok { AcknowledgedThrough = 1L; LastSequence = 1L; IsExpired = false; IsSealed = false }) result
}

let private issue name =
    use key = RSA.Create(2048)
    let request = CertificateRequest("CN=" + name, key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1)
    use cert = request.CreateSelfSigned(DateTimeOffset.UtcNow.AddMinutes(-1.), DateTimeOffset.UtcNow.AddHours 1.)
    X509CertificateLoader.LoadPkcs12(cert.Export(X509ContentType.Pfx), null)

[<Fact>]
let ``mutual TLS refuses unapproved peer and rolling renewal permits rejoin`` () = task {
    use a = issue "a"
    use b = issue "b"
    use c = issue "c"
    use renewed = issue "renewed"
    use untrusted = issue "untrusted"
    let addresses = endpoints () |> Array.mapi (fun i ep -> IPEndPoint(IPAddress.Parse($"127.0.0.{i+1}"), ep.Port))
    let certs = [|a; b; c|]
    let configure (o: NodeOptions) =
        let local = o.Transport.PublicEndPoint :?> IPEndPoint
        let index = o.Members |> List.findIndex (fun ep -> ep.Equals local)
        let trust =
            [ o.Members[0], [a]; o.Members[1], [b]
              o.Members[2], (if index = 2 && certs[2] = untrusted then [untrusted] else [c; renewed]) ]
        { o with Transport = PeerTls.transport addresses[index] local certs[index] trust }
    use group = new Group(addresses = addresses, configure = configure, proxy = true)
    do! group.StartAll()
    let! first = group.Leader()
    do! (group.Node first).ExecuteAsync(Guid.NewGuid(), 1) |> expect (Ok 1)
    do! group.Stop 2
    let! leader = group.Leader()
    do! (group.Node leader).ExecuteAsync(Guid.NewGuid(), 1) |> expect (Ok 2)
    certs[2] <- untrusted
    do! group.Start 2
    do! Task.Delay (2 * election.UpperValue)
    Assert.True((group.Node 2).AppliedRequestCount < 2)
    do! group.Stop 2
    certs[2] <- renewed
    do! group.Start 2
    use timeout = new CancellationTokenSource(TimeSpan.FromSeconds 12.)
    while (group.Node 2).AppliedRequestCount < 2 do do! Task.Delay(50, timeout.Token)
    let! next = group.Leader()
    do! group.Read(group.Node next) |> expect (Ok (Some 2))
    group.Cut()
    let! isolated = group.Read(group.Node next)
    Assert.True(Result.isError isolated)
    group.Heal()
    let! recovered = group.Leader()
    do! group.Read(group.Node recovered) |> expect (Ok (Some 2))
}
