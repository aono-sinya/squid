module Squid.Tests.ClientRoutingTests

open System
open System.IO
open System.Net
open System.Threading.Tasks
open Squid
open Squid.Cluster
open Xunit

let private equal expected actual =
    if expected <> actual then failwithf "Expected %A, got %A" expected actual
let private require = function Ok v -> v | Error e -> failwithf "Unexpected rejection %A" e
let private invalid = function
    | Error (LocalError (InvalidUsage _)) -> ()
    | other -> failwithf "Expected invalid configuration, got %A" other

let private ep port = IPEndPoint(IPAddress.Loopback, port)
let private routes () = [for n in 0..5 -> { Raft = ep (19000+n); Api = ep (20000+n) }]
let private config version ids =
    { DatabaseId = "trusted-db"; Version = version; Position = 10L * version
      Members = ids |> List.map (fun i -> ep (19000+i)) }
let private initial () = config 0L [0;1;2]
let private ok _ _ _ : Task<Result<ClientResponse<int>, ClusterError>> = Task.FromResult(Ok ClientResponse.Done)

[<Fact>]
let ``membership is monotonic and both sides of every route are pinned`` () = task {
    let approved = routes ()
    let seed = initial ()
    let mutable fetched = config 4L [1;2;3;4]
    let source (candidates: ClientEndpoint list) _ =
        candidates.Head.Raft.Port <- 50
        candidates.Head.Api.Port <- 51
        Task.FromResult(Ok fetched)
    let send (route: ClientEndpoint) req token =
        equal (ep 20001) route.Api
        route.Api.Port <- 52
        ok route req token
    let client = ClusterClient(seed, approved, Codec.int32, send, source)
    approved[1].Api.Port <- 53
    seed.Members.Head.Port <- 54
    equal (Some (initial ())) client.CurrentMembership
    let! changed = client.RefreshMembershipAsync()
    equal fetched (require changed)
    fetched.Members.Head.Port <- 55
    (require changed).Members.Head.Port <- 56
    client.CurrentMembership.Value.Members.Head.Port <- 57
    let expected = config 4L [1;2;3;4]
    for rejected in
        [ config 3L [1;2;3]
          config 4L [1;2;3]
          { expected with Version = 5L; DatabaseId = "other" }
          config 5L [1;2;6]
          config 5L [1;2;2]
          config 5L [1;2]
          config 5L [0;1;2;3;4;5] ] do
        fetched <- rejected
        let! denied = client.RefreshMembershipAsync()
        invalid denied
        equal (Some expected) client.CurrentMembership
    let unchanged = { expected with Members = List.rev expected.Members; Position = 99L }
    equal expected (require (client.UpdateMembership unchanged))
    for _ in 1..2 do
        let! leader = client.FindLeaderAsync()
        equal (ep 19001) (require leader)
        (require leader).Port <- 58
    for duplicate in [{ Raft = ep 19000; Api = ep 20100 }; { Raft = ep 19100; Api = ep 20000 }] do
        Assert.Throws<ArgumentException>(fun () ->
            ClusterClient(initial (), duplicate :: routes (), Codec.int32, ok, source) |> ignore) |> ignore
}

[<Fact>]
let ``late fetch cannot roll back an overlapping replacement or publish after timeout`` () = task {
    let entered = TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
    let pending = TaskCompletionSource<Result<ClusterMembership, ClusterError>>(TaskCreationOptions.RunContinuationsAsynchronously)
    let source _ _ =
        entered.TrySetResult() |> ignore
        pending.Task
    let client = ClusterClient(initial (), routes (), Codec.int32, ok, source)
    let loading = client.RefreshMembershipAsync()
    do! entered.Task.WaitAsync(TimeSpan.FromSeconds 5.)
    let next = config 2L [3;4;5]
    equal next (require (client.UpdateMembership next))
    pending.SetResult(Ok (config 1L [0;1;2;3]))
    let! stale = loading
    invalid stale
    equal (Some next) client.CurrentMembership
    let! leader = client.FindLeaderAsync()
    equal (Ok (ep 19003)) leader

    let late = TaskCompletionSource<Result<ClusterMembership, ClusterError>>()
    let blocked = ClusterClient(initial (), routes (), Codec.int32, ok, (fun _ _ -> late.Task),
                                timeout = TimeSpan.FromMilliseconds 150.)
    let! expired = blocked.RefreshMembershipAsync().WaitAsync(TimeSpan.FromSeconds 3.)
    equal (Error DeadlineExceeded) expired
    late.SetResult(Ok next)
    equal (Some (initial ())) blocked.CurrentMembership
}

[<Fact>]
let ``lost replies retain request identity and encoded payload across automatic replacement`` () = task {
    for session in [false;true] do
        let id = Guid.NewGuid()
        let key = { SessionId = id; Sequence = 13L }
        let input = [| 7uy |]
        let observed = ResizeArray<int>()
        let mutable refreshes = 0
        let source candidates _ =
            equal (initial ()).Members (candidates |> List.map _.Raft)
            refreshes <- refreshes + 1
            Task.FromResult(Ok (config 2L [3;4;5]))
        let send route request _ : Task<Result<ClientResponse<int>,ClusterError>> = task {
            let bytes =
                match request with
                | ClientRequest.Execute(actual, payload) when not session && actual = id -> payload
                | ClientRequest.ExecuteSession(actual, payload) when session && actual = key -> payload
                | _ -> failwith "Changed request identity"
            equal [| 7uy |] bytes
            bytes[0] <- 8uy
            observed.Add route.Api.Port
            match route.Api.Port with
            | 20000 ->
                input[0] <- 9uy
                return raise (IOException "Reply lost after commit")
            | 20001 -> return Error (NotLeader (Some (ep 19003)))
            | 20002 -> return Error (NotLeader (Some (ep 19999)))
            | 20003 when refreshes = 1 -> return Ok (ClientResponse.Value 1)
            | _ -> return Error AccessDenied
        }
        let client = ClusterClient(initial (), routes (), Codec.bytes, send, source, retryDelay = TimeSpan.FromMilliseconds 2.)
        let! reply = if session then client.ExecuteSessionAsync(key,input) else client.ExecuteAsync(id,input)
        equal (Ok 1) reply
        equal [20000;20001;20002;20003] (List.ofSeq observed)
        equal 1 refreshes
}

[<Fact>]
let ``discovery errors retain known routes and refresh cannot extend uncertain writes`` () = task {
    let mutable fetches = 0
    let mutable reached = 0
    let fetch _ _ : Task<Result<ClusterMembership,ClusterError>> =
        fetches <- fetches + 1
        raise (IOException "Source offline")
    let send route _ _ =
        reached <- reached + 1
        if reached > 3 then Task.FromResult(Ok (ClientResponse.Value route.Api.Port))
        else Task.FromResult(Error NoQuorum)
    let client = ClusterClient(initial (), routes (), Codec.int32, send, fetch)
    let! value = client.ExecuteAsync(Guid.NewGuid(), 1)
    equal (Ok 20000) value
    equal 1 fetches
    equal (Some (initial ())) client.CurrentMembership

    let mutable version = 0L
    let source _ _ =
        version <- version + 1L
        Task.FromResult(Ok (config version [0;1;2]))
    let lost _ _ _ : Task<Result<ClientResponse<int>,ClusterError>> = Task.FromResult(Error OutcomeUnknown)
    let bounded = ClusterClient(initial (), routes (), Codec.int32, lost, source,
                                retryDelay = TimeSpan.FromMilliseconds 5., timeout = TimeSpan.FromMilliseconds 400.)
    let! result = bounded.ExecuteAsync(Guid.NewGuid(), 1).WaitAsync(TimeSpan.FromSeconds 3.)
    equal (Error OutcomeUnknown) result
    Assert.True(version > 0L)
}

[<Fact>]
let ``a stalled old cluster leaves budget to discover a disjoint new voter set`` () = task {
    let stalled = TaskCompletionSource<Result<ClientResponse<int>,ClusterError>>()
    let send route request token =
        if route.Api.Port < 20003 then stalled.Task else ok route request token
    let next = config 6L [3;4;5]
    let source _ _ = Task.FromResult(Ok next)
    let client = ClusterClient(initial (), routes (), Codec.int32, send, source,
                               timeout = TimeSpan.FromSeconds 2., retryDelay = TimeSpan.FromMilliseconds 5.)
    let! result = client.FindLeaderAsync()
    equal (Ok (ep 19003)) result
    equal (Some next) client.CurrentMembership
}

[<Fact>]
let ``late leader hint and preference from five voters cannot index into three`` () = task {
    let before = config 2L [0;1;2;3;4]
    let after = config 4L [0;1;2]
    let entered = TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
    let release = TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
    let mutable calls = 0
    let send route _ _ : Task<Result<ClientResponse<int>,ClusterError>> = task {
        calls <- calls + 1
        match calls with
        | 1 -> return Error (NotLeader (Some (ep 19004)))
        | 2 ->
            equal (ep 19004) route.Raft
            entered.SetResult()
            do! release.Task
            return Ok ClientResponse.Done
        | _ ->
            equal (ep 19000) route.Raft
            return Ok ClientResponse.Done
    }
    let client = ClusterClient(before, routes (), Codec.int32, send, (fun _ _ -> Task.FromResult(Ok after)))
    let prior = client.FindLeaderAsync()
    do! entered.Task.WaitAsync(TimeSpan.FromSeconds 5.)
    let! changed = client.RefreshMembershipAsync()
    equal (Ok after) changed
    release.SetResult()
    let! finished = prior
    equal (Ok (ep 19000)) finished
    let! leader = client.FindLeaderAsync()
    equal (Ok (ep 19000)) leader
}
