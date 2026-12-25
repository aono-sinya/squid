module Squid.Tests.PartitionTests

open System
open System.IO
open System.Threading
open System.Threading.Tasks
open Xunit
open Squid
open Squid.Cluster
open Squid.Cluster.PartitionProtocol

let private equal expected actual =
    if expected <> actual then failwithf "Expected %A, got %A" expected actual

let private require (work: Task<Result<'T,'E>>) = task {
    match! work with
    | Ok value -> return value
    | Error e -> return failwithf "Unexpected error %A" e
}

let private counter catalog version =
    PartitionSchema(catalog,version,Codec.int32,Codec.int32,Codec.int32,fun _ state delta ->
        let value = defaultArg state 0 + delta
        if value < 0 then Error "negative" else Ok (Some value,value))

type private Groups() =
    let dir = Directory.CreateTempSubdirectory("squid-partition-tests-")
    let a,b = Guid.NewGuid(),Guid.NewGuid()
    let model = counter a 1
    let hosts = ClusterTests.endpoints()
    let rec other () =
        let more = ClusterTests.endpoints()
        if more |> Array.exists (fun address -> Array.contains address hosts) then other() else more
    let members = [a,hosts; b,other()]
    let nodes = ResizeArray<PartitionNode>()

    member _.A = a
    member _.B = b
    member _.Model = model
    member _.Leader group = nodes |> Seq.tryFind (fun n -> n.GroupId = group && n.IsLeader)
    member this.Client() = PartitionClient(model,this.Leader)
    member this.Forward group frame = this.Leader(group).Value.DispatchAsync frame
    member _.Operation group frame = unwrap model.Contract group frame |> decode |> snd

    member this.Start() = task {
        for group,addresses in members do
            for host in addresses do
                let path = Path.Combine(dir.FullName,string host.Port)
                let options = Cluster.options group path host (List.ofArray addresses)
                let! node = model.StartWithTiming({ options with SnapshotEvery = 3 },
                                                  Some(ClusterTests.election, TimeSpan.FromSeconds 1.))
                nodes.Add node
        use timeout = new CancellationTokenSource(TimeSpan.FromSeconds 30.)
        for group,_ in members do
            let mutable ready = false
            while not ready do
                do! Task.Delay(50,timeout.Token)
                match this.Leader group with
                | Some leader ->
                    let! status = leader.CheckReadinessAsync()
                    ready <- Result.isOk status
                | None -> ()
    }

    member _.Stop() = task {
        do! nodes |> Seq.map (fun n -> (n :> IAsyncDisposable).DisposeAsync().AsTask()) |> Task.WhenAll
        nodes.Clear()
    }

    interface IAsyncDisposable with
        member this.DisposeAsync() =
            ValueTask(task {
                do! this.Stop()
                if dir.Parent.FullName = DirectoryInfo(Path.GetTempPath()).FullName.TrimEnd(Path.DirectorySeparatorChar)
                   && dir.Name.StartsWith("squid-partition-tests-") then dir.Delete(true)
            } :> Task)

[<Fact>]
let ``cross tenant commands never reach a group`` () = task {
    let mutable sends = 0
    let client = PartitionClient<int,int,int>.FromTransport(counter (Guid.NewGuid()) 1,fun _ _ ->
        sends <- sends + 1
        Task.FromResult(Error NoQuorum))
    let! mixed = client.ExecuteBatchAsync(Guid.NewGuid(),["one",1;"two",2])
    equal (Error PartitionError.CrossPartition) mixed
    let! invalid = client.ExecuteAsync("one",Guid.Empty,1)
    Assert.True(Result.isError invalid)
    let! oversized = client.ReadAsync(String('x',257))
    Assert.True(Result.isError oversized)
    equal 0 sends
}

[<Fact>]
let ``independent owners commit atomic batches and recover the reply after relocation`` () = task {
    use g = new Groups()
    do! g.Start()
    let c = g.Client()
    let! absent = c.ReadAsync "a"
    equal (Error PartitionError.UnknownTenant) absent
    let! original = require (c.AssignAsync("a",g.A))
    let! _ = require (c.AssignAsync("b",g.B))
    let! wrong = PartitionClient(counter g.A 2,g.Leader).ReadAsync "a"
    match wrong with
    | Error (PartitionError.GroupError(_,LocalError (CodecError _))) -> ()
    | other -> failwithf "Unexpected contract result %A" other
    let id = Guid.NewGuid()
    let! replies = Task.WhenAll(c.ExecuteAsync("a",id,10),c.ExecuteAsync("b",id,20))
    equal [|Ok 10;Ok 20|] replies
    let rejected = Guid.NewGuid()
    let! refusal = c.ExecuteBatchAsync(rejected,["a",7;"a",-18])
    equal (Error (PartitionError.Rejected "negative")) refusal
    let! initial = require (c.ReadAsync "a")
    equal (Some 10) initial

    // Lose the reply after commit, and move before the caller can retry.
    let mutable lost = false
    let transport group frame = task {
        let! result = g.Forward group frame
        match g.Operation group frame, result with
        | Apply _, Ok _ when not lost ->
            lost <- true
            let! _ = require (g.Client().MoveAsync(original,g.B))
            return Error OutcomeUnknown
        | _ -> return result
    }
    let retry = PartitionClient<int,int,int>.FromTransport(g.Model,transport)
    let batch = Guid.NewGuid()
    let! values = require (retry.ExecuteBatchAsync(batch,["a",2;"a",3]))
    equal [12;15] values
    Assert.True(lost)
    let! placement = require (c.GetPlacementAsync "a")
    equal { original with Version = 2L; Owner = g.B } placement
    let! conflict = c.ExecuteAsync("a",id,99)
    equal (Error PartitionError.RequestConflict) conflict
    let! first = require (c.ExecuteAsync("a",id,10))
    equal 10 first
    let! stillRejected = c.ExecuteBatchAsync(rejected,["a",7;"a",-18])
    equal refusal stillRejected
    let! lookup = require (c.LookupBatchAsync("a",batch))
    equal (Some values) lookup
    let! states = Task.WhenAll(c.ReadAsync "a",c.ReadAsync "b")
    equal [|Ok (Some 15);Ok (Some 20)|] states
}

[<Fact>]
let ``a paused move fences stale writers and survives loss of both transfer acknowledgements`` () = task {
    use g = new Groups()
    do! g.Start()
    let old = g.Client()
    let! original = require (old.AssignAsync("shop",g.A))
    let id = Guid.NewGuid()
    let! _ = require (old.ExecuteAsync("shop",id,5))
    let mover = g.Client()
    let! unreachable = mover.MoveAsync(original,Guid.NewGuid())
    match unreachable with
    | Error (PartitionError.GroupUnavailable _) -> ()
    | e -> failwithf "Unexpected probe result %A" e
    let! paused = require (mover.BeginMoveAsync(original,g.B))
    equal { original with Target = g.B } paused
    let! blocked = old.ExecuteAsync("shop",Guid.NewGuid(),9)
    equal (Error (PartitionError.Moving paused)) blocked
    let! hidden = g.Client().ReadAsync "shop"
    equal (Error (PartitionError.Moving paused)) hidden

    let mutable delayedInstall = [||]
    let mutable loseRetire = true
    let transport group frame = task {
        let! result = g.Forward group frame
        match g.Operation group frame, result with
        | Install _,Ok _ when delayedInstall.Length = 0 ->
            delayedInstall <- frame
            return Error OutcomeUnknown
        | Retire,Ok _ when loseRetire ->
            loseRetire <- false
            return Error OutcomeUnknown
        | _ -> return result
    }
    let interrupted = PartitionClient<int,int,int>.FromTransport(g.Model,transport)
    let! installed = interrupted.ResumeAsync "shop"
    equal (Error (PartitionError.GroupError(g.B,OutcomeUnknown))) installed
    let delayedWrite () =
        encode original (Apply(Guid.NewGuid(),g.Model.Encode [99])) |> envelope g.Model.Contract g.A
    let! fenced = g.Forward g.A (delayedWrite())
    equal (Error (Rejected "stale")) fenced
    do! g.Stop()
    do! g.Start()
    let! retired = interrupted.ResumeAsync "shop"
    equal (Error (PartitionError.GroupError(g.A,OutcomeUnknown))) retired
    do! g.Stop()
    do! g.Start()
    let fresh = g.Client()
    let! destination = require (fresh.ResumeAsync "shop")
    equal (next paused) destination
    let! reply = require (fresh.LookupAsync("shop",id))
    equal (Some 5) reply
    let! _ = require (fresh.ExecuteAsync("shop",Guid.NewGuid(),1))
    let! back = require (fresh.MoveAsync(destination,g.A))
    equal { original with Version = 3L } back
    let! replay = g.Forward g.B delayedInstall
    equal (Error (Rejected "stale")) replay
    let! obsolete = g.Forward g.A (delayedWrite())
    equal (Error (Rejected "stale")) obsolete
    let! staleMove = fresh.MoveAsync(original,g.B)
    equal (Error PartitionError.StalePlacement) staleMove
    let! current = require (old.ReadAsync "shop")
    equal (Some 6) current
}

[<Fact>]
let ``a write before the source fence moves with the tenant and a cached destination works without the catalog`` () = task {
    use g = new Groups()
    do! g.Start()
    let mutable catalogOnline = true
    let resolve group = if group = g.A && not catalogOnline then None else g.Leader group
    let cached = PartitionClient(g.Model,resolve)
    let! original = require (cached.AssignAsync("first",g.A))
    let! _ = require (cached.AssignAsync("second",g.B))
    let transport group frame =
        match g.Operation group frame with
        | Freeze -> Task.FromResult(Error NoQuorum)
        | _ -> g.Forward group frame
    let mover = PartitionClient<int,int,int>.FromTransport(g.Model,transport)
    let! interrupted = mover.MoveAsync(original,g.B)
    equal (Error (PartitionError.GroupError(g.A,NoQuorum))) interrupted
    let id = Guid.NewGuid()
    let! committed = require (cached.ExecuteAsync("first",id,3))
    equal 3 committed
    let! _ = require (g.Client().ResumeAsync "first")
    let! moved = require (cached.ExecuteAsync("first",Guid.NewGuid(),4))
    equal 7 moved
    catalogOnline <- false
    let! retry = require (cached.ExecuteAsync("first",id,3))
    equal 3 retry
    let! other = require (cached.ExecuteAsync("second",id,11))
    equal 11 other
    let! cold = PartitionClient(g.Model,resolve).ReadAsync "first"
    equal (Error (PartitionError.GroupUnavailable g.A)) cold
}
