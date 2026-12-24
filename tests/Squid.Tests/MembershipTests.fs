module Squid.Tests.MembershipTests

open System
open System.IO
open System.Net
open System.Net.Sockets
open System.Threading
open System.Threading.Tasks
open Squid
open Squid.Cluster
open Xunit

let private require = function Ok x -> x | Error e -> failwithf "Unexpected result %A" e
let private equal a b = if a <> b then failwithf "Expected %A, got %A" a b
let private get (t: Task<Result<'T,'E>>) = task {
    let! result = t
    return require result
}

type private Node = ClusterNode<int,int>

let private endpoints () =
    let sockets = Array.init 5 (fun _ -> new TcpListener(IPAddress.Loopback,0))
    try
        for s in sockets do s.Start()
        sockets |> Array.map (fun s -> s.LocalEndpoint :?> IPEndPoint)
    finally
        for s in sockets do s.Stop()

type private Group() =
    let dir = Directory.CreateTempSubdirectory("squid-members-")
    let endpoints = endpoints ()
    let original = Array.take 3 endpoints |> List.ofArray
    let id = Guid.NewGuid()
    let schema = Schema()
    let items = schema.DefineSet("counter",Durable,1,(fun (_: int) -> 0),Codec.int32,Codec.int32)
    let commands =
        { Command = Codec.int32; Reply = Codec.int32
          Handle = fun tx delta ->
            let value = (tx.TryGet(items,0) |> Option.defaultValue 0) + delta
            tx.Put(items,value)
            if delta < 0 then Error "negative" else Ok value }
    let nodes: Node option[] = Array.create endpoints.Length None
    member _.Address i = endpoints[i]
    member _.Id = id
    member _.Schema = schema
    member _.Commands = commands
    member _.Items = items
    member _.Original = original
    member _.Home = dir.FullName
    member _.Path i = Path.Combine(dir.FullName,string i)
    member this.Options i =
        let options = Cluster.options id (this.Path i) endpoints[i] original
        { options with SnapshotEvery = 3; Timeout = TimeSpan.FromSeconds 5. }
    member _.Node i = nodes[i].Value
    member _.Client(initial, ?loseReply: unit -> Task) =
        // Simulate an application transport whose ports differ from the Raft ports.
        let routes = endpoints |> Array.mapi (fun i ep -> { Raft = ep; Api = IPEndPoint(IPAddress.Loopback, 18000+i) })
        let mutable loss = loseReply
        let send route request (ct: CancellationToken) = task {
            let i = route.Api.Port - 18000
            equal endpoints[i] route.Raft
            match nodes[i] with
            | Some node ->
                let! reply = node.DispatchAsync request
                match loss, request, reply with
                | Some pause, ClientRequest.Execute _, Ok _ ->
                    loss <- None
                    do! (pause ()).WaitAsync(ct)
                    return raise (IOException "Response lost during replacement")
                | _ -> return reply
            | None -> return Error (LocalError Closed)
        }
        let fetch candidates (ct: CancellationToken) = task {
            let mutable result = Error NoQuorum
            for route in candidates do
                ct.ThrowIfCancellationRequested()
                match nodes[route.Api.Port - 18000] with
                | Some n when n.IsLeader ->
                    let! config = n.GetMembershipAsync()
                    result <- config
                | _ -> ()
            return result
        }
        ClusterClient(initial, List.ofArray routes, Codec.int32, send, fetch, timeout = TimeSpan.FromSeconds 60.)
    member this.Start i = task {
        let! node = ClusterTests.startReplica (this.Options i) schema commands
        nodes[i] <- Some node
    }
    member this.RestartWith i members = task {
        let! node = ClusterTests.startReplica { this.Options i with Members = members } schema commands
        nodes[i] <- Some node
    }
    member this.StartAll ids = task {
        for i in ids do do! this.Start i
    }
    member this.Join i current = task {
        let! node = ClusterTests.startJoiningReplica (this.Options i) schema commands current
        nodes[i] <- Some node
        return! get (node.GetMemberProgressAsync())
    }
    member _.Stop i = task {
        match nodes[i] with
        | Some node ->
            nodes[i] <- None
            do! (node :> IAsyncDisposable).DisposeAsync()
        | None -> ()
    }
    member this.StopAll() = task {
        for i in 0..nodes.Length-1 do do! this.Stop i
    }
    member _.Leader() = task {
        use timeout = new CancellationTokenSource(TimeSpan.FromSeconds 15.)
        let mutable leader = None
        while leader.IsNone do
            do! Task.Delay(50,timeout.Token)
            for i in 0..nodes.Length-1 do
                match nodes[i] with
                | Some node when node.IsLeader ->
                    let! check = node.GetMembershipAsync()
                    if Result.isOk check then leader <- Some (i,node,require check)
                | _ -> ()
        return leader.Value
    }
    member this.Confirm (current: ClusterMembership) ids = task {
        let mutable proofs = []
        for i in ids do
            let! proof = get ((this.Node i).WaitForCatchUpAsync current)
            proofs <- proof :: proofs
        return proofs
    }
    member _.Read (node: Node) = get (node.ReadAsync(fun v -> v.TryGet(items,0)))
    interface IAsyncDisposable with
        member this.DisposeAsync() = ValueTask(task {
            do! this.StopAll()
            if dir.Parent.FullName = DirectoryInfo(Path.GetTempPath()).FullName.TrimEnd(Path.DirectorySeparatorChar)
               && dir.Name.StartsWith("squid-members-") then dir.Delete(true)
        } :> Task)

[<Fact>]
let ``a failed voter can be replaced through a caught up fourth member`` () = task {
    use g = new Group()
    do! g.StartAll [0;1;2]
    let! leaderId,node,initial = g.Leader()
    let committed = TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
    let release = TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
    let pause () =
        committed.SetResult()
        release.Task
    let client = g.Client(initial, loseReply = pause)
    let old = (leaderId + 1) % 3
    let other = (leaderId + 2) % 3
    let survivors = [leaderId;other;3]
    let request = Guid.NewGuid()
    let pending = client.ExecuteAsync(request,7)
    do! committed.Task.WaitAsync(TimeSpan.FromSeconds 10.)
    do! g.Stop old
    let! current = get (node.GetMembershipAsync())
    use events = node.SubscribeSystem() |> require
    let! receiver = g.Join 3 current
    Assert.False receiver.Ready
    let! invalid = node.AddMemberAsync(current,{receiver with Configuration = {receiver.Configuration with DatabaseId = "wrong"}})
    match invalid with
    | Error (LocalError (InvalidUsage _)) -> ()
    | other -> failwithf "Wrong database accepted %A" other
    let! expanded = get (node.AddMemberAsync(current,receiver))
    equal 4 expanded.Members.Length
    let! four = get (client.RefreshMembershipAsync())
    equal expanded.Members four.Members
    // Lose the committed reply after publishing the new routes. The same
    // in-flight call must recover its receipt without applying +7 twice.
    release.SetResult()
    let! replay = get pending
    equal 7 replay
    let! once = g.Read node
    equal (Some 7) once
    Assert.True(expanded.Version > current.Version)
    let! missing = node.RemoveMemberAsync(expanded,g.Address old,[])
    match missing with
    | Error (LocalError (InvalidUsage _)) -> ()
    | other -> failwithf "No catch-up evidence %A" other
    let! proofs = g.Confirm expanded survivors
    let! stale = node.RemoveMemberAsync(current,g.Address old,proofs)
    match stale with
    | Error (LocalError (InvalidUsage _)) -> ()
    | result -> failwithf "Stale configuration accepted %A" result
    let! final = get (node.RemoveMemberAsync(expanded,g.Address old,proofs))
    equal (survivors |> List.map g.Address |> List.sortBy string) final.Members
    let! three = get (client.RefreshMembershipAsync())
    equal final.Members three.Members
    let observed = ResizeArray<ClusterEvent>()
    use deadline = new CancellationTokenSource(TimeSpan.FromSeconds 5.)
    while not (observed.Contains(ClusterEvent.MemberRemoved(string (g.Address old)))) do
        let! item = get (events.ReadAsync deadline.Token)
        observed.Add item.Event
    Assert.Contains(ClusterEvent.MemberAdded(string (g.Address 3)),observed)
    do! g.StopAll()
    do! g.StartAll survivors
    let! _,next,restarted = g.Leader()
    equal final.Members restarted.Members
    let! retry = get (client.ExecuteAsync(request,7))
    equal 7 retry
    let! read = g.Read next
    equal (Some 7) read
    // Reconnect the old disk with the original membership, then force another election.
    do! g.Start old
    do! Task.Delay (2 * ClusterTests.election.UpperValue)
    let! id,live,after = g.Leader()
    Assert.NotEqual(old,id)
    equal final.Members after.Members
    let! added = get (live.ExecuteAsync(Guid.NewGuid(),1))
    equal 8 added
    do! g.Stop id
    let! elected,again,verified = g.Leader()
    Assert.NotEqual(old,elected)
    equal final.Members verified.Members
    let! finalValue = g.Read again
    equal (Some 8) finalValue
}

[<Fact>]
let ``three to five voters survive leader loss and restart at each membership boundary`` () = task {
    use g = new Group()
    do! g.StartAll [0;1;2]
    let! _,initial,config = g.Leader()
    let client = g.Client config
    let request, rejected, sessionId = Guid.NewGuid(),Guid.NewGuid(),Guid.NewGuid()
    let session = { SessionId = sessionId; Sequence = 1L }
    let! success = get (client.ExecuteAsync(request,10))
    equal 10 success
    let! reject = initial.ExecuteAsync(rejected,-5)
    equal (Error (Rejected "negative")) reject
    let! () = get (initial.OpenSessionAsync sessionId)
    let! response = get (initial.ExecuteSessionAsync(session,2))
    equal 12 response
    let verify (node: Node) = task {
        let! retry = get (node.ExecuteAsync(request,10))
        equal 10 retry
        let! repeated = node.ExecuteAsync(rejected,-5)
        equal (Error (Rejected "negative")) repeated
        let! result = get (node.ExecuteSessionAsync(session,2))
        equal 12 result
        let! value = g.Read node
        equal (Some 12) value
    }
    for next in [3;4] do
        let! former,leader,before = g.Leader()
        let! candidate = g.Join next before
        let! expanded = get (leader.AddMemberAsync(before,candidate))
        equal (next+1) expanded.Members.Length
        let! learned = get (client.RefreshMembershipAsync())
        equal expanded.Members learned.Members
        equal expanded.Version learned.Version
        let! _ = g.Confirm expanded [0..next]
        do! g.Stop former
        let! _,elected,after = g.Leader()
        equal expanded.Members after.Members
        let! repeated = get (client.ExecuteSessionAsync(session,2))
        equal 12 repeated
        do! verify elected
        do! g.StopAll()
        do! g.StartAll [0..next]
        let! _,restarted,loaded = g.Leader()
        equal expanded.Members loaded.Members
        equal expanded.Version loaded.Version
        do! verify restarted
    let! a,node,config = g.Leader()
    let remaining = [0..4] |> List.except [a]
    let! _ = g.Confirm config remaining
    do! g.Stop a
    do! g.Stop remaining.Head
    let! _,surviving,majority = g.Leader()
    equal 5 majority.Members.Length
    do! verify surviving
    let! updated = get (surviving.ExecuteAsync(Guid.NewGuid(),1))
    equal 13 updated
}

[<Fact>]
let ``five fresh voters can shrink one at a time without removing the leader or falling below three`` () = task {
    use g = new Group()
    let all = [0..4] |> List.map g.Address
    for i in 0..4 do do! g.RestartWith i all
    let! _,initial,_ = g.Leader()
    let! _ = get (initial.ExecuteAsync(Guid.NewGuid(),12))
    let mutable live = [0..4]
    for size in [5;4;3] do
        let! id,leader,current = g.Leader()
        equal size current.Members.Length
        let! proofs = g.Confirm current live
        let reject target = task {
            let! result = leader.RemoveMemberAsync(current,g.Address target,proofs)
            match result with
            | Error (LocalError (InvalidUsage _)) -> ()
            | other -> failwithf "Invalid removal %A" other
        }
        do! reject id
        let victim = live |> List.find ((<>) id)
        if size = 3 then do! reject victim
        else
            let! next = get (leader.RemoveMemberAsync(current,g.Address victim,proofs))
            live <- live |> List.except [victim]
            equal (live |> List.map g.Address |> List.sortBy string) next.Members
            let! _ = g.Confirm next live
            do! g.Stop victim
            do! g.Stop id
            let! _,elected,after = g.Leader()
            equal next.Members after.Members
            let! result = g.Read elected
            equal (Some 12) result
            do! g.StopAll()
            for i in live do do! g.RestartWith i all
}

[<Fact>]
let ``interrupted replacement resumes from disk and needs three votes until removal`` () = task {
    use g = new Group()
    do! g.StartAll [0;1;2]
    let! _,_,initial = g.Leader()
    let! _ = g.Join 3 initial
    do! g.StopAll()
    do! g.StartAll [0;1;2;3]
    let! id,node,current = g.Leader()
    equal initial.Members current.Members
    let! candidate = get ((g.Node 3).GetMemberProgressAsync())
    Assert.False candidate.Ready
    let old,other = (id+1)%3,(id+2)%3
    do! g.Stop old
    let! expanded = get (node.AddMemberAsync(current,candidate))
    let! proofs = g.Confirm expanded [other;3]
    let! value = get (node.ExecuteAsync(Guid.NewGuid(),9))
    equal 9 value
    do! g.Stop other
    let! blocked = node.RemoveMemberAsync(expanded,g.Address old,proofs)
    match blocked with
    | Error NoQuorum | Error (NotLeader _) -> ()
    | result -> failwithf "Two of four cannot remove a voter %A" result
    do! g.StopAll()
    let live = [id;other;3]
    do! g.StartAll live
    let! _,recovered,after = g.Leader()
    equal expanded.Members after.Members
    equal expanded.Version after.Version
    let! reports = g.Confirm after live
    let! final = get (recovered.RemoveMemberAsync(after,g.Address old,reports))
    equal (live |> List.map g.Address |> List.sortBy string) final.Members
    let! actual = g.Read recovered
    equal (Some 9) actual
}

[<Fact>]
let ``loss of quorum blocks reconfiguration and missing membership never reboots from options`` () = task {
    use g = new Group()
    do! g.StartAll [0;1;2]
    let! id,leader,current = g.Leader()
    let! candidate = g.Join 3 current
    for i in [0..2] do
        if i <> id then do! g.Stop i
    let! blocked = leader.AddMemberAsync(current,candidate)
    match blocked with
    | Error NoQuorum | Error (NotLeader _) -> ()
    | other -> failwithf "Expected no majority, got %A" other
    do! g.StopAll()
    do! g.StartAll [0;1;2]
    let! _,_,loaded = g.Leader()
    equal current.Members loaded.Members
    equal current.Version loaded.Version
    do! g.StopAll()
    let file = Path.Combine(g.Path id,"cluster.members")
    File.Move(file,file + ".saved")
    let! _ = Assert.ThrowsAsync<InvalidDataException>(Func<Task>(fun () -> g.Start id))
    return ()
}

[<Fact>]
let ``legacy metadata upgrades once and a new endpoint can restart with updated addresses`` () = task {
    use g = new Group()
    // Pre-Phase 12 on-disk format. This includes a native seed and a receipt,
    // so a change to the log identity would make the initial state unreadable.
    let _, tables = g.Schema.Freeze false
    let hash (data: byte[]) = Security.Cryptography.SHA256.HashData data
    let legacy =
        Wal.bytes (fun w ->
            w.Write("SQRAFT1"B)
            w.Write(g.Id.ToByteArray())
            for ep in List.sortBy string g.Original do w.Write(ep.ToString())
            w.Write g.Commands.Command.FormatId
            w.Write g.Commands.Reply.FormatId
            w.Write(Checkpoint.schemaBytes tables)) |> hash
    let request = Guid.NewGuid()
    let receipt = { Digest = hash (Codec.int32.Encode 23); Accepted = true; Response = Codec.int32.Encode 23 }
    let root = State.update State.empty tables["counter"] "counter" (Codec.int32.Encode 0) (Some receipt.Response)
    let saved = LogFormat.create root (Map.ofList [request,receipt]) Map.empty
    let seed = LogFormat.blocks legacy saved |> Array.concat
    for i in 0..2 do
        let folder = Directory.CreateDirectory(g.Path i)
        folder.CreateSubdirectory("log") |> ignore
        folder.CreateSubdirectory("state") |> ignore
        let meta = Array.concat ["SQSEED1"B;legacy;Wal.utf8.GetBytes((g.Address i).ToString());hash seed]
        File.WriteAllBytes(Path.Combine(g.Path i,"cluster.meta"),meta)
        File.WriteAllBytes(Path.Combine(g.Path i,"cluster.seed"),seed)
    do! g.StartAll [0;1;2]
    let! id,node,expected = g.Leader()
    let! oldValue = g.Read node
    equal (Some 23) oldValue
    let! _ = Assert.ThrowsAsync<InvalidDataException>(Func<Task>(fun () -> g.Join 3 expected))
    File.WriteAllBytes(Path.Combine(g.Path 3,"cluster.seed"),seed)
    let! candidate = g.Join 3 expected
    let! more = get (node.AddMemberAsync(expected,candidate))
    let old = (id + 1) % 3
    let keep = [id; (id+2)%3; 3]
    let! confirmations = g.Confirm more keep
    let! final = get (node.RemoveMemberAsync(more,g.Address old,confirmations))
    let! _ = g.Confirm final keep
    do! g.StopAll()
    for i in keep do do! g.RestartWith i final.Members
    let! _,restarted,current = g.Leader()
    equal final.Members current.Members
    let! retry = get (restarted.ExecuteAsync(request,23))
    equal 23 retry
    let! value = g.Read restarted
    equal (Some 23) value
}

[<Fact>]
let ``restore initializes five durable voters and a five-address client can route to the leader`` () = task {
    use g = new Group()
    let all = [0..4] |> List.map g.Address
    let path name = Path.Combine(g.Home,name)
    use! db = Db.openAsync g.Schema (path "standalone")
    do! PersistenceTests.commit db (fun tx -> tx.Put(g.Items,5))
    let! _ = get (db.BackupAsync(path "backup"))
    let! _ = Cluster.restoreAsync g.Id all g.Schema g.Commands (path "backup") (path "replicas")
    let start i =
        let dir = Path.Combine(path "replicas",string i)
        ClusterTests.startReplica { g.Options i with Directory = dir; Members = all } g.Schema g.Commands
    use! a = start 0
    use! b = start 1
    use! c = start 2
    use! d = start 3
    use! e = start 4
    let nodes = [a;b;c;d;e]
    let send address request (_: CancellationToken) =
        let index = all |> List.findIndex ((=) address)
        nodes[index].DispatchAsync request
    let client = ClusterClient(all,Codec.int32,send)
    let! value = get (client.ExecuteAsync(Guid.NewGuid(),2))
    equal 7 value
    let! endpoint = get (client.FindLeaderAsync())
    let leader = nodes[List.findIndex ((=) endpoint) all]
    let! config = get (leader.GetMembershipAsync())
    equal (List.sortBy string all) config.Members
}
