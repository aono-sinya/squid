// Build the solution in Debug first. The test output includes the TCP transport dependencies.
#I "../tests/Squid.Tests/bin/Debug/net10.0"
#r "DotNext.dll"
#r "DotNext.IO.dll"
#r "DotNext.Net.Cluster.dll"
#r "Squid.dll"
#r "Squid.Cluster.dll"

open System
open System.IO
open System.Net
open System.Net.Sockets
open System.Threading
open System.Threading.Tasks
open Squid
open Squid.Cluster

let require (operation: Task<Result<'T,ClusterError>>) = task {
    let! result = operation
    return match result with Ok value -> value | Error e -> failwithf "%A" e
}

let addresses =
    let sockets = Array.init 4 (fun _ -> new TcpListener(IPAddress.Loopback,0))
    try
        for s in sockets do s.Start()
        sockets |> Array.map (fun s -> s.LocalEndpoint :?> IPEndPoint)
    finally
        for s in sockets do s.Stop()

let initial = addresses[..2] |> List.ofArray
let schema = Schema()
let values = schema.DefineSet("counter", Durable, 1, (fun _ -> 0), Codec.int32, Codec.int32)
let commands =
    { Command = Codec.int32; Reply = Codec.int32
      Handle = fun tx delta ->
        let next = defaultArg (tx.TryGet(values,0)) 0 + delta
        tx.Put(values,next)
        Ok next }

let run root = task {
    let id = Guid.NewGuid()
    let options i = Cluster.options id (Path.Combine(root,string i)) addresses[i] initial
    let nodes = ResizeArray<ClusterNode<int,int>>()
    try
        for i in 0..2 do
            let! node = Cluster.startAsync (options i) schema commands
            nodes.Add node
        use timeout = new CancellationTokenSource(TimeSpan.FromSeconds 15.)
        let mutable elected = None
        while elected.IsNone do
            do! Task.Delay(50,timeout.Token)
            elected <- nodes |> Seq.tryFindIndex _.IsLeader
        let index = elected.Value
        let leader = nodes[index]
        let old = (index + 1) % 3
        let other = (index + 2) % 3
        let request = Guid.NewGuid()
        let! value = require (leader.ExecuteAsync(request,7))
        let! current = require (leader.GetMembershipAsync())
        printfn "Starting voters %A" current.Members
        do! (nodes[old] :> IAsyncDisposable).DisposeAsync()

        let! receiver = Cluster.startJoiningAsync (options 3) schema commands current
        nodes.Add receiver
        let! candidate = require (receiver.GetMemberProgressAsync())
        let! expanded = require (leader.AddMemberAsync(current,candidate))
        printfn "After adding one voter %A" expanded.Members

        let! existing = require (nodes[other].WaitForCatchUpAsync expanded)
        let! added = require (receiver.WaitForCatchUpAsync expanded)
        let! final = require (leader.RemoveMemberAsync(expanded,addresses[old],[existing;added]))
        let! _ = require (receiver.WaitForCatchUpAsync final)
        let! retry = require (leader.ExecuteAsync(request,7))
        if retry <> value || final.Members.Length <> 3 || List.contains addresses[old] final.Members then
            failwith "Unexpected state after replacement"
        printfn "Replaced one voter %A. Retried result %d" final.Members retry
    finally
        for node in nodes do (node :> IAsyncDisposable).DisposeAsync().AsTask().GetAwaiter().GetResult()
}

let dir = Directory.CreateTempSubdirectory("squid-membership-demo-")
try (run dir.FullName).GetAwaiter().GetResult()
finally
    if dir.Parent.FullName = DirectoryInfo(Path.GetTempPath()).FullName.TrimEnd(Path.DirectorySeparatorChar)
       && dir.Name.StartsWith("squid-membership-demo-") then
        try dir.Delete(true)
        with :? IOException -> eprintfn "Could not clean up %s" dir.FullName
