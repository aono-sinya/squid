module Squid.Tests.ClusterTests

open System
open System.IO
open System.Diagnostics
open System.Reflection
open System.Net
open System.Net.Sockets
open System.Threading
open System.Threading.Tasks
open Xunit
open Squid
open Squid.Cluster

type private Node = ClusterNode<int, int>

// A fixture runs up to five voters on one shared runner. Leave room for
// synchronous disk flushes and multi-block transfers between heartbeats.
let internal election = DotNext.Net.Cluster.Consensus.Raft.ElectionTimeout(LowerValue = 1200, UpperValue = 2000)
let private timing = Some (election, TimeSpan.FromSeconds 1.)

let internal startReplica options schema commands =
    Cluster.startWithTiming timing None options schema commands

let internal startJoiningReplica options schema commands current =
    Cluster.startWithTiming timing (Some current) options schema commands

let internal endpoints () =
    let listeners = Array.init 3 (fun _ -> new TcpListener(IPAddress.Loopback, 0))
    try
        for listener in listeners do listener.Start()
        listeners |> Array.map (fun l -> l.LocalEndpoint :?> IPEndPoint)
    finally
        for listener in listeners do listener.Stop()

let internal withReplicas (start: int -> Task<ClusterNode<'C,'R>>) action = task {
    use! a = start 0
    use! b = start 1
    use! c = start 2
    let nodes = [a;b;c]
    use timeout = new CancellationTokenSource(TimeSpan.FromSeconds 20.)
    let mutable leader = None
    while leader.IsNone do
        do! Task.Delay(50, timeout.Token)
        match nodes |> List.tryFind _.IsLeader with
        | Some node ->
            let! probe = node.ReadAsync ignore
            if Result.isOk probe then leader <- Some node
        | None -> ()
    let follower = nodes |> List.find (fun n -> not (obj.ReferenceEquals(n,leader.Value)))
    return! action leader.Value follower
}

let private equal expected actual =
    if expected <> actual then failwithf "Expected %A, got %A" expected actual

// All Raft traffic traverses real TCP connections. Cancel both directions of
// existing streams as well as rejecting incoming connections during a partition.
type private Link(target: IPEndPoint) =
    let listener = new TcpListener(IPAddress.Loopback, 0)
    do listener.Start()
    let stopping = new CancellationTokenSource()
    let mutable links = new CancellationTokenSource()
    let bridge (client: TcpClient) (token: CancellationToken) = task {
        use client = client
        use server = new TcpClient()
        try
            do! server.ConnectAsync(target, token)
            let left, right = client.GetStream(), server.GetStream()
            let! _ = Task.WhenAny(left.CopyToAsync(right, token), right.CopyToAsync(left, token))
            ()
        with
        | :? OperationCanceledException | :? SocketException | :? IOException -> ()
    }
    let pump = task {
        try
            while not stopping.IsCancellationRequested do
                let! incoming = listener.AcceptTcpClientAsync(stopping.Token)
                bridge incoming (Volatile.Read(&links).Token) |> ignore
        with :? OperationCanceledException -> ()
    }
    member _.Address = listener.LocalEndpoint :?> IPEndPoint
    member _.Cut() = links.Cancel()
    member _.Heal() = Volatile.Write(&links, new CancellationTokenSource())
    member _.Stop() = task {
        stopping.Cancel()
        do! pump
        links.Cancel()
        listener.Stop()
    }

type internal Group(?proxy: bool, ?configure: NodeOptions -> NodeOptions, ?addresses: IPEndPoint[],
                   ?reply: Codec<int>, ?onCommand: unit -> unit) =
    let dir = Directory.CreateTempSubdirectory("squid-raft-")
    let hosts = defaultArg addresses (endpoints ())
    let links = if defaultArg proxy false then hosts |> Array.map Link else [||]
    let members = if links.Length = 0 then hosts else links |> Array.map _.Address
    let clusterId = Guid.NewGuid()
    let schema = Schema()
    let items = schema.DefineSet("counter", Durable, 1, (fun (_: int) -> 0), Codec.int32, Codec.int32)
    let index = schema.DefineIndex(items, "value", id, Codec.int32)
    let nodes : Node option[] = Array.create 3 None
    let commands =
        { Command = Codec.int32
          Reply = defaultArg reply Codec.int32
          Handle = fun tx delta ->
              onCommand |> Option.iter (fun f -> f ())
              let value = defaultArg (tx.TryGet(items, 0)) 0 + delta
              tx.Put(items, value)
              if value < 0 then Error "negative" else Ok value }

    member _.Start i = task {
        let options = Cluster.options clusterId (Path.Combine(dir.FullName, string i)) hosts[i] (List.ofArray members)
        let transport = DotNext.Net.Cluster.Consensus.Raft.RaftCluster.TcpConfiguration(hosts[i], PublicEndPoint = members[i])
        let configured = (defaultArg configure id) { options with SnapshotEvery = 3; Transport = transport }
        let! node = startReplica configured schema commands
        nodes[i] <- Some node
    }

    member this.StartAll() = task {
        for i in 0..2 do do! this.Start i
    }
    member _.Cut() = for link in links do link.Cut()
    member _.Heal() = for link in links do link.Heal()

    member _.Stop i = task {
        match nodes[i] with
        | None -> ()
        | Some node ->
            nodes[i] <- None
            do! (node :> IAsyncDisposable).DisposeAsync()
    }

    member _.Node i = nodes[i].Value
    member _.Members = List.ofArray members
    member _.Commands = commands
    member _.Dispatch ep request (_: CancellationToken) =
        let i = members |> Array.findIndex (fun member' -> member'.Equals(ep: IPEndPoint))
        match nodes[i] with
        | Some node -> node.DispatchAsync request
        | None -> Task.FromResult(Error (LocalError Closed))
    member _.Read (node: Node) =
        node.ReadAsync(fun v ->
            let value = v.TryGet(items, 0)
            match value with
            | Some n -> equal [| n |] (v.Find(index, n))
            | None -> ()
            value)

    member this.Leader() = task {
        let started = Diagnostics.Stopwatch.StartNew()
        let mutable found = None
        while found.IsNone && started.Elapsed < TimeSpan.FromSeconds 15. do
            do! Task.Delay 50
            for i in 0..2 do
                match nodes[i] with
                | Some n when n.IsLeader ->
                    let! probe = this.Read n
                    if Result.isOk probe then found <- Some i
                | _ -> ()
        return found |> Option.defaultWith (fun () -> failwith "No leader with a quorum")
    }

    interface IAsyncDisposable with
        member this.DisposeAsync() =
            ValueTask(task {
                for i in 0..2 do do! this.Stop i
                for link in links do do! link.Stop()
                if dir.Parent.FullName = DirectoryInfo(Path.GetTempPath()).FullName.TrimEnd(Path.DirectorySeparatorChar)
                   && dir.Name.StartsWith("squid-raft-") then dir.Delete(true)
            } :> Task)

[<Fact>]
let ``commit survives leader failure and retries are idempotent`` () = task {
    use group = new Group()
    do! group.StartAll()
    let! first = group.Leader()
    let leader = group.Node first
    let id = Guid.NewGuid()
    let! result = leader.ExecuteAsync(id, 3)
    equal (Ok 3) result
    equal NodeRole.Leader leader.LocalStatus.Role
    Assert.True(leader.LocalStatus.AppliedIndex > 0L)
    do! group.Stop first
    equal NodeRole.Stopped leader.LocalStatus.Role
    let! next = group.Leader()
    let replacement = group.Node next
    let! repeated = replacement.ExecuteAsync(id, 3)
    equal (Ok 3) repeated
    let! conflict = replacement.ExecuteAsync(id, 7)
    equal (Error RequestConflict) conflict
    let! current = group.Read replacement
    equal (Ok (Some 3)) current
    equal NodeRole.Leader replacement.LocalStatus.Role
    equal 1 replacement.LocalStatus.ReceiptCount
    equal 4L replacement.LocalStatus.ResponseBytes
}

[<Fact>]
let ``a disconnected leader refuses reads and writes until a quorum returns`` () = task {
    use group = new Group(proxy = true)
    do! group.StartAll()
    let! first = group.Leader()
    let leader = group.Node first
    let! original = leader.ExecuteAsync(Guid.NewGuid(), 1)
    equal (Ok 1) original
    group.Cut()
    do! Task.Delay 100
    let! read = group.Read leader
    let! write = leader.ExecuteAsync(Guid.NewGuid(), 10)
    let unavailable = function
        | Error NoQuorum | Error (NotLeader _) -> ()
        | other -> failwithf "Unexpected result during partition: %A" other
    unavailable read
    unavailable write
    group.Heal()
    let! newLeader = group.Leader()
    let! result = group.Read (group.Node newLeader)
    equal (Ok (Some 1)) result
}

[<Fact>]
let ``partition after the read barrier leaves a proposal unknown and same-ID retry is safe`` () = task {
    let mutable disconnect = ignore
    use group = new Group(proxy = true, onCommand = (fun () -> disconnect ()))
    do! group.StartAll()
    let! first = group.Leader()
    let request = Guid.NewGuid()
    disconnect <- group.Cut
    let! lost = (group.Node first).ExecuteAsync(request, 1)
    equal (Error OutcomeUnknown) lost
    equal 1L (group.Node first).LocalStatus.UnknownOutcomes
    disconnect <- ignore
    group.Heal()
    let! next = group.Leader()
    let! result = (group.Node next).ExecuteAsync(request, 1)
    equal (Ok 1) result
    equal 1 (group.Node next).LocalStatus.ReceiptCount
}

[<Fact>]
let ``offline member catches up after snapshots and a full restart preserves receipts and indexes`` () = task {
    use group = new Group()
    do! group.StartAll()
    let! first = group.Leader()
    let leader = group.Node first
    let offline = (first + 1) % 3
    let! refused = (group.Node offline).ExecuteAsync(Guid.NewGuid(), 1)
    match refused with Error (NotLeader _) -> () | other -> failwithf "%A" other
    do! group.Stop offline
    let rejectedId, id = Guid.NewGuid(), Guid.NewGuid()
    let! rejected = leader.ExecuteAsync(rejectedId, -1)
    equal (Error (Rejected "negative")) rejected
    let! accepted = leader.ExecuteAsync(id, 2)
    equal (Ok 2) accepted
    for n in 3..12 do
        let! result = leader.ExecuteAsync(Guid.NewGuid(), 1)
        equal (Ok n) result
    do! group.Start offline
    let deadline = Diagnostics.Stopwatch.StartNew()
    while (group.Node offline).AppliedRequestCount < 12 && deadline.Elapsed < TimeSpan.FromSeconds 10. do
        do! Task.Delay 50
    equal 12 (group.Node offline).AppliedRequestCount
    let verify (node: Node) =
        let status = node.LocalStatus
        equal 1 status.TableRows["counter"]
        equal 12 status.ReceiptCount
        equal 52L status.ResponseBytes
    verify leader
    verify (group.Node offline)
    do! group.Stop first
    let! second = group.Leader()
    let! replay = (group.Node second).ExecuteAsync(id, 2)
    equal (Ok 2) replay
    for i in 0..2 do do! group.Stop i
    do! group.StartAll()
    let! third = group.Leader()
    let! after = group.Read (group.Node third)
    equal (Ok (Some 12)) after
    let! again = (group.Node third).ExecuteAsync(rejectedId, -1)
    equal (Error (Rejected "negative")) again
    let! repeated = (group.Node third).ExecuteAsync(id, 2)
    equal (Ok 2) repeated
    verify (group.Node third)
}

[<Fact>]
let ``full queue and expired waits never invoke the command handler`` () = task {
    let mutable calls = 0
    use group = new Group(configure = (fun o -> { o with QueueCapacity = 1; Timeout = TimeSpan.FromSeconds 1. }),
                          onCommand = (fun () -> calls <- calls + 1))
    do! group.StartAll()
    let! first = group.Leader()
    let leader = group.Node first
    let entered = TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
    use resume = new ManualResetEventSlim()
    let running = Task.Run<Result<unit, ClusterError>>(fun () ->
        leader.ReadAsync(fun _ ->
            entered.SetResult()
            if not (resume.Wait(TimeSpan.FromSeconds 10.)) then failwith "Queue test stalled"))
    try
        do! entered.Task.WaitAsync(TimeSpan.FromSeconds 5.)
        let pending = leader.ExecuteAsync(Guid.NewGuid(), 1)
        equal 1 leader.LocalStatus.PendingRequests
        let! overflow = leader.ExecuteAsync(Guid.NewGuid(), 1)
        equal (Error QueueFull) overflow
        let! expired = pending
        equal (Error QueueTimeout) expired
        equal 1L leader.LocalStatus.QueueRejections
        equal 1L leader.LocalStatus.QueueTimeouts
        equal 0 leader.LocalStatus.PendingRequests
    finally resume.Set()
    let! completed = running
    equal (Ok ()) completed
    let! result = leader.ExecuteAsync(Guid.NewGuid(), 3)
    equal (Ok 3) result
    equal 1 calls
}

[<Fact>]
let ``failed reply decode reports committed on first call and retry`` () = task {
    let mutable attempts = 0
    let decode _ =
        attempts <- attempts + 1
        if attempts = 1 then Error "bad reply" else failwith "bad reply"
    use group = new Group(reply = { Codec.int32 with Decode = decode })
    do! group.StartAll()
    let! first = group.Leader()
    let leader = group.Node first
    let id = Guid.NewGuid()
    for _ in 1..2 do
        let! result = leader.ExecuteAsync(id, 1)
        equal (Error (CommittedReplyError "bad reply")) result
    let! value = group.Read leader
    equal (Ok (Some 1)) value
    equal 1 leader.LocalStatus.ReceiptCount
}

[<Fact>]
let ``concurrent commands run serially and simultaneous retries only increment once`` () = task {
    use group = new Group()
    do! group.StartAll()
    let! first = group.Leader()
    let leader = group.Node first
    let id = Guid.NewGuid()
    let! duplicates = Array.init 8 (fun _ -> leader.ExecuteAsync(id, 1)) |> Task.WhenAll
    for result in duplicates do equal (Ok 1) result
    let! distinct = Array.init 10 (fun _ -> leader.ExecuteAsync(Guid.NewGuid(), 1)) |> Task.WhenAll
    for result in distinct do Assert.True(Result.isOk result, $"Unexpected {result}")
    let! total = group.Read leader
    equal (Ok (Some 11)) total
}

[<Fact>]
let ``an uncompacted log restores state and durable receipts after a complete stop`` () = task {
    use group = new Group()
    do! group.StartAll()
    let! first = group.Leader()
    let id = Guid.NewGuid()
    let! result = (group.Node first).ExecuteAsync(id, 7)
    equal (Ok 7) result
    for i in 0..2 do do! group.Stop i
    do! group.StartAll()
    let! next = group.Leader()
    let! value = group.Read (group.Node next)
    equal (Ok (Some 7)) value
    let! repeated = (group.Node next).ExecuteAsync(id, 7)
    equal (Ok 7) repeated
}

[<Fact>]
let ``memory tables and invalid membership are rejected`` () = task {
    let members = endpoints () |> List.ofArray
    let options = Cluster.options (Guid.NewGuid()) "" members.Head members
    let schema = Schema()
    schema.DefineSet("cache", Memory, 1, id, Codec.int32, Codec.int32) |> ignore
    let commands = { Command = Codec.int32; Reply = Codec.int32; Handle = fun _ x -> Ok x }
    let! _ = Assert.ThrowsAsync<ArgumentException>(Func<Task>(fun () -> Cluster.startAsync options schema commands))
    let invalid = { options with Members = [members.Head; members.Head; members[1]] }
    let! _ = Assert.ThrowsAsync<ArgumentException>(Func<Task>(fun () -> Cluster.startAsync invalid (Schema()) commands))
    return ()
}

// Separate-process reservation service. The reply decoder runs after the
// committed receipt is visible, immediately before ExecuteAsync can return.
let runReplica directory (ports: string) index =
    let members = ports.Split(',') |> Array.map (fun port -> IPEndPoint(IPAddress.Loopback, int port))
    let id = Guid.Parse("dfc48cae-a740-4a19-a379-ee6fdb37d0e5")
    let options = Cluster.options id directory members[index] (List.ofArray members)
    let schema = Schema()
    let inventory = schema.DefineSet("stock", Durable, 1, (fun (_: int) -> 0), Codec.int32, Codec.int32)
    let orders = schema.DefineSet("orders", Durable, 1, (fun key -> key), Codec.guid, Codec.guid)
    let mutable exitBeforeReply = false
    let decode bytes =
        if exitBeforeReply then Environment.Exit 42
        Codec.int32.Decode bytes
    let commands =
        { Command = Codec.guid
          Reply = { Codec.int32 with Decode = decode }
          Handle = fun tx order ->
              let remaining = defaultArg (tx.TryGet(inventory, 0)) 10 - 1
              tx.Put(inventory, remaining)
              tx.Put(orders, order)
              Ok remaining }
    let node = (Cluster.startAsync options schema commands).GetAwaiter().GetResult()
    let mutable line = Console.ReadLine()
    while not (isNull line) do
        let response =
            match line.Split(' ') with
            | [| "status" |] ->
                let read = node.ReadAsync(fun v -> defaultArg (v.TryGet(inventory, 0)) 10, (v.Scan orders).Length)
                match read.GetAwaiter().GetResult() with
                | Ok (stock, count) -> $"leader {stock} {count}"
                | _ -> "unavailable"
            | [| mode; requestId |] ->
                exitBeforeReply <- mode = "crash"
                match node.ExecuteAsync(Guid.Parse requestId, Guid.Parse requestId).GetAwaiter().GetResult() with
                | Ok remaining -> $"reserved {remaining}"
                | Error error -> $"error {error}"
            | _ -> "invalid"
        Console.WriteLine response
        line <- Console.ReadLine()
    (node :> IAsyncDisposable).DisposeAsync().AsTask().GetAwaiter().GetResult()
    0

[<Fact>]
let ``process exit after commit before reply cannot double reserve on the new leader`` () = task {
    let dir = Directory.CreateTempSubdirectory("squid-replicas-")
    let ports = endpoints () |> Array.map (fun p -> string p.Port) |> String.concat ","
    let workers = ResizeArray<Process>()
    let send (child: Process) (line: string) = task {
        child.StandardInput.WriteLine line
        return! child.StandardOutput.ReadLineAsync().WaitAsync(TimeSpan.FromSeconds 12.)
    }
    let findLeader () = task {
        let mutable leader = None
        let timer = Stopwatch.StartNew()
        while leader.IsNone && timer.Elapsed < TimeSpan.FromSeconds 20. do
            do! Task.Delay 100
            for worker in workers do
                if not worker.HasExited && leader.IsNone then
                    let! answer = send worker "status"
                    if answer.StartsWith("leader ") then leader <- Some worker
        return leader |> Option.defaultWith (fun () -> failwith "No leader")
    }
    try
        for i in 0..2 do
            let info = ProcessStartInfo("dotnet", UseShellExecute = false, CreateNoWindow = true,
                                        RedirectStandardInput = true, RedirectStandardOutput = true)
            for arg in [ Assembly.GetExecutingAssembly().Location; "--replica"; Path.Combine(dir.FullName, string i); ports; string i ] do
                info.ArgumentList.Add arg
            workers.Add(Process.Start info)
        let! first = findLeader ()
        let requestId = Guid.NewGuid()
        let! lost = send first $"crash {requestId}"
        Assert.Null lost
        do! first.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds 10.)
        equal 42 first.ExitCode
        let! replacement = findLeader ()
        let! retried = send replacement $"reserve {requestId}"
        equal "reserved 9" retried
        let! state = send replacement "status"
        equal "leader 9 1" state
    finally
        for worker in workers do
            if not worker.HasExited then worker.StandardInput.Close()
        for worker in workers do
            if not (worker.WaitForExit 10000) then
                worker.Kill()
                worker.WaitForExit()
            worker.Dispose()
        if dir.Parent.FullName = DirectoryInfo(Path.GetTempPath()).FullName.TrimEnd(Path.DirectorySeparatorChar)
           && dir.Name.StartsWith("squid-replicas-") then dir.Delete(true)
}
