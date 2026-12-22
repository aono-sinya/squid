namespace Squid.Cluster

open System
open System.Net
open System.Net.Security
open System.Security.Cryptography
open System.Security.Cryptography.X509Certificates
open DotNext.Net.Cluster.Consensus.Raft
open DotNext.Net.Security

/// Explicit trust in exact leaf certificates. Multiple pins per member allow
/// rolling renewal. Do not share this trust list with application clients.
[<RequireQualifiedAccess>]
module PeerTls =
    let private pin (certificate: X509Certificate) = certificate.GetCertHashString(HashAlgorithmName.SHA256)

    let private validate (approved: Set<string>) =
        RemoteCertificateValidationCallback(fun _ certificate _ _ ->
            match certificate with
            | :? X509Certificate2 as leaf when approved.Contains(pin leaf) ->
                let now = DateTime.UtcNow
                leaf.NotBefore.ToUniversalTime() <= now && now < leaf.NotAfter.ToUniversalTime()
            | _ -> false)

    let transport (local: IPEndPoint) (advertised: IPEndPoint) (certificate: X509Certificate2)
                  (trusted: (IPEndPoint * X509Certificate2 list) list) =
        if not certificate.HasPrivateKey then invalidArg "certificate" "A private key is required."
        let peers = trusted |> List.map (fun (ep, certificates) -> ep, certificates |> List.map pin |> Set.ofList)
        if peers.Length < 3 || (peers |> List.map fst |> List.distinct |> List.length) <> peers.Length ||
           peers |> List.exists (fun (_, pins) -> pins.IsEmpty) then
            invalidArg "trusted" "Provide certificates for all active and joining members."
        let all = peers |> List.collect (snd >> Set.toList)
        if Set.count (Set.ofList all) <> all.Length then invalidArg "trusted" "Do not share certificates between peers."
        if not (peers |> List.exists (fun (ip, pins) -> ip.Equals advertised && pins.Contains(pin certificate))) then
            invalidArg "trusted" "Local certificate does not match the advertised endpoint."
        let incoming = peers |> Seq.filter (fun (ep, _) -> not (ep.Equals advertised)) |> Seq.map snd |> Set.unionMany
        let server =
            SslServerAuthenticationOptions(ServerCertificate = certificate, ClientCertificateRequired = true,
                                           RemoteCertificateValidationCallback = validate incoming,
                                           AllowTlsResume = false)
        let client endpoint =
            let pins =
                peers |> List.tryPick (fun (ep, pins) -> if ep.Equals(endpoint: EndPoint) then Some pins else None)
                |> Option.defaultWith (fun () -> invalidOp "Unconfigured TLS peer.")
            let ep = endpoint :?> IPEndPoint
            SslClientAuthenticationOptions(TargetHost = string ep.Address,
                                           ClientCertificates = X509CertificateCollection([| certificate :> X509Certificate |]),
                                           RemoteCertificateValidationCallback = validate pins,
                                           AllowTlsResume = false)
        let ssl =
            { new SslOptions(ServerOptions = server, ClientOptions = client advertised) with
                override _.CreateClientOptions(endpoint) = client endpoint }
        RaftCluster.TcpConfiguration(local, PublicEndPoint = advertised, SslOptions = ssl)
