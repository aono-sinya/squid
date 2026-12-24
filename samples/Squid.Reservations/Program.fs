module Squid.Reservations.Program

open System
open System.IO
open System.Net
open System.Security.Cryptography.X509Certificates
open System.Threading.Tasks
open Microsoft.AspNetCore.Builder
open Microsoft.AspNetCore.Http
open Microsoft.Extensions.Hosting
open Squid
open Squid.Cluster
open Squid.Reservations

type Stock = { Sku: string; Available: int }
type Reservation = { Id: Guid; Sku: string; Quantity: int }

let schema = Schema()
let stock = schema.DefineSet("stock", Durable, 1, (fun (row: Stock) -> row.Sku), Codec.string, Codec.json<Stock>)
let orders = schema.DefineSet("orders", Durable, 1, (fun row -> row.Id), Codec.guid, Codec.json<Reservation>)
let bySku = schema.DefineIndex(orders, "sku", (fun row -> row.Sku), Codec.string)
let available (view: IReadView) sku =
    view.TryGet(stock, sku) |> Option.defaultValue { Sku = sku; Available = 10 }

let commands =
    { Command = Codec.json<Reservation>
      Reply = Codec.json<Stock>
      Handle = fun tx order ->
          if isNull (box order) || String.IsNullOrWhiteSpace order.Sku then Error "Invalid reservation"
          elif tx.TryGet(orders, order.Id).IsSome then Error "Order ID already used"
          elif order.Quantity <= 0 then Error "Quantity must be positive"
          else
              let current = available tx order.Sku
              if order.Quantity > current.Available then Error "Out of stock"
              else
                  let remaining = { current with Available = current.Available - order.Quantity }
                  tx.Put(stock, remaining)
                  tx.Put(orders, order)
                  Ok remaining }

let env name = Environment.GetEnvironmentVariable name
let members =
    match env "SQUID_MEMBERS" with
    | null -> [ for i in 0..2 -> IPEndPoint(IPAddress.Loopback, 18300 + i) ]
    | value -> value.Split(',') |> Array.map IPEndPoint.Parse |> Array.toList
let url i =
    let first = match env "SQUID_HTTP_BASE" with null -> 18400 | port -> int port
    $"http://127.0.0.1:{first + i}"

let respond result =
    match result with
    | Ok value -> Results.Ok value
    | Error (Rejected reason) -> Results.BadRequest reason
    | Error RequestConflict -> Results.Conflict "Request ID already used for another command"
    | Error (NotLeader endpoint) ->
        let target = endpoint |> Option.bind (fun address -> members |> List.tryFindIndex address.Equals)
        let hint = target |> Option.map url |> Option.defaultValue ""
        Results.Json({| error = "not_leader"; leader = hint |}, statusCode = 503)
    | Error OutcomeUnknown -> Results.Json({| error = "retry_same_id" |}, statusCode = 503)
    | Error QueueFull -> Results.Json({| error = "queue_full" |}, statusCode = 429)
    | Error QueueTimeout -> Results.Json({| error = "queue_timeout" |}, statusCode = 504)
    | Error DeadlineExceeded -> Results.StatusCode 504
    | Error AccessDenied -> Results.StatusCode 403
    | Error (SessionExpired | SessionSealed | AlreadyAcknowledged) -> Results.StatusCode 410
    | Error UnknownSession -> Results.StatusCode 404
    | Error InvalidSequence -> Results.StatusCode 409
    | Error (CommittedReplyError _) -> Results.Json({| error = "committed_reply_error" |}, statusCode = 500)
    | Error NoQuorum -> Results.StatusCode 503
    | Error (LocalError _) -> Results.StatusCode 500

let run i directory = task {
    let access = Rpc.Access(env "SQUID_READ_TOKEN", env "SQUID_WRITE_TOKEN")
    let clusterId =
        match env "SQUID_CLUSTER_ID" with
        | null -> Guid.Parse("0423a7f8-8f21-46a4-a78e-ca95bd93e1b1")
        | id -> Guid.Parse id
    let options = Cluster.options clusterId (Path.Combine(directory, string i)) members[i] members
    use certificate =
        match env "SQUID_PEER_PFX" with
        | null -> null
        | path -> X509CertificateLoader.LoadPkcs12FromFile(path, env "SQUID_PEER_PASSWORD")
    let options =
        if isNull certificate then options
        else
            let approved = env "SQUID_PEER_TRUST"
            let pins =
                members |> List.mapi (fun number ep ->
                    ep, Directory.GetFiles(approved, $"{number}-*.cer")
                        |> Array.map X509CertificateLoader.LoadCertificateFromFile |> Array.toList)
            try { options with Transport = PeerTls.transport members[i] members[i] certificate pins }
            finally
                for _, certs in pins do
                    for cert in certs do cert.Dispose()
    use! node = Cluster.startAsync options schema commands
    let builder = WebApplication.CreateSlimBuilder()
    use app = builder.Build()
    app.Urls.Add(url i)
    Rpc.mapHealth app access node
    Rpc.mapMembership app access node
    app.MapPost("/rpc", Func<HttpContext, Rpc.Request, Task<IResult>>(Rpc.handle access members commands node)) |> ignore
    app.MapGet("/stock/{sku}", Func<HttpContext, string, Task<IResult>>(fun ctx sku ->
      access.Protect(ctx, "stock", false, fun () -> task {
        let! result = node.ReadAsync(fun view ->
            let item = available view sku
            {| stock = item.Available; orders = (view.Find(bySku, sku)).Length |})
        return respond result
    }))) |> ignore
    app.MapPost("/reserve/{id:guid}/{sku}/{quantity:int}", Func<HttpContext, Guid, string, int, Task<IResult>>(fun ctx id sku quantity ->
      access.Protect(ctx, "reserve", true, fun () -> task {
        let! result = node.ExecuteAsync(id, { Id = id; Sku = sku; Quantity = quantity })
        return respond result
    }))) |> ignore
    do! app.RunAsync()
}

[<EntryPoint>]
let main args =
    match args with
    | [| ("0" | "1" | "2") as number; directory |] ->
        (run (int number) (Path.GetFullPath directory)).GetAwaiter().GetResult()
        0
    | _ ->
        eprintfn "Usage: dotnet Squid.Reservations.dll <0|1|2> <data-directory>"
        1
