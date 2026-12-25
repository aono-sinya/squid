// Build squid.slnx before running this demo. Add --measure to compare two writers.
#if RELEASE
#I "../tests/Squid.Tests/bin/Release/net10.0"
#else
#I "../tests/Squid.Tests/bin/Debug/net10.0"
#endif
#r "DotNext.dll"
#r "DotNext.IO.dll"
#r "DotNext.Net.Cluster.dll"
#r "Squid.dll"
#r "Squid.Cluster.dll"

open System
open System.Diagnostics
open System.IO
open System.Net
open System.Net.Sockets
open System.Threading
open System.Threading.Tasks
open Squid
open Squid.Cluster

let require (work: Task<Result<'T,PartitionError>>) = task {
    match! work with
    | Ok value -> return value
    | Error error -> return failwithf "%A" error
}

let addresses =
    let sockets = Array.init 6 (fun _ -> new TcpListener(IPAddress.Loopback,0))
    try
        for s in sockets do s.Start()
        sockets |> Array.map (fun s -> s.LocalEndpoint :?> IPEndPoint) |> Array.chunkBySize 3
    finally
        for s in sockets do s.Stop()

// Use permanent IDs when reopening existing groups.
let a,b = Guid.NewGuid(),Guid.NewGuid()
let model =
    PartitionSchema(a,1,Codec.int32,Codec.int32,Codec.int32,fun _ current delta ->
        let next = defaultArg current 0 + delta
        if next < 0 then Error "negative" else Ok (Some next,next))

let measure (client: PartitionClient<int,int,int>) label secondGroup = task {
    let tenants = [|label + "-1"; label + "-2"|]
    for tenant,group in Array.zip tenants [|a;secondGroup|] do
        let! _ = require (client.AssignAsync(tenant,group))
        for _ in 1..50 do
            let! _ = require (client.ExecuteAsync(tenant,Guid.NewGuid(),1))
            ()
    let write tenant = task {
        for _ in 1..500 do
            let! _ = require (client.ExecuteAsync(tenant,Guid.NewGuid(),1))
            ()
    }
    let timer = Stopwatch.StartNew()
    let! _ = Task.WhenAll(Array.map write tenants)
    timer.Stop()
    for tenant in tenants do
        let! count = require (client.ReadAsync tenant)
        if count <> Some 550 then failwith "Wrong count"
    printfn "%s   %.0f writes/s" label (1000. / timer.Elapsed.TotalSeconds)
}

let run root = task {
    let nodes = ResizeArray<PartitionNode>()
    let leader group = nodes |> Seq.tryFind (fun n -> n.GroupId = group && n.IsLeader)
    try
        for group,hosts in Array.zip [|a;b|] addresses do
            for host in hosts do
                let dir = Path.Combine(root,string host.Port)
                let! node = model.StartAsync(Cluster.options group dir host (List.ofArray hosts))
                nodes.Add node
        use timeout = new CancellationTokenSource(TimeSpan.FromSeconds 30.)
        for group in [a;b] do
            let mutable ready = false
            while not ready do
                do! Task.Delay(50,timeout.Token)
                match leader group with
                | None -> ()
                | Some node ->
                    let! status = node.CheckReadinessAsync()
                    ready <- Result.isOk status

        let admin = PartitionClient(model,leader)
        let app = PartitionClient(model,leader)
        let! original = require (admin.AssignAsync("east",a))
        let! _ = require (admin.AssignAsync("west",b))
        let id = Guid.NewGuid()
        let! initial = require (app.ExecuteAsync("east",id,10))
        let! paused = require (admin.BeginMoveAsync(original,b))
        let! blocked = app.ExecuteAsync("east",Guid.NewGuid(),3)
        if blocked <> Error (PartitionError.Moving paused) then failwith "Expected a fence"
        let! west = require (app.ExecuteAsync("west",Guid.NewGuid(),7))
        let! moved = require (admin.ResumeAsync "east")
        let! retry = require (app.ExecuteAsync("east",id,10))
        let! balance = require (app.ReadAsync "east")
        if retry <> initial || balance <> Some 10 then failwith "Duplicate write"
        printfn "east v%d -> v%d, first %d, retry %d, balance %A, west %d"
            original.Version moved.Version initial retry balance west
        if Array.contains "--measure" fsi.CommandLineArgs then
            do! measure app "one-group" a
            do! measure app "two-groups" b
    finally
        for node in nodes do (node :> IAsyncDisposable).DisposeAsync().AsTask().GetAwaiter().GetResult()
}

let dir = Directory.CreateTempSubdirectory("squid-partitions-demo-")
try (run dir.FullName).GetAwaiter().GetResult()
finally
    if dir.Parent.FullName = DirectoryInfo(Path.GetTempPath()).FullName.TrimEnd(Path.DirectorySeparatorChar)
       && dir.Name.StartsWith("squid-partitions-demo-") then
        try dir.Delete(true)
        with :? IOException -> eprintfn "Could not clean up %s" dir.FullName
