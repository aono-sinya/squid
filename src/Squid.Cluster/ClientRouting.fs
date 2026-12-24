namespace Squid.Cluster

open System
open System.Net
open System.Threading
open System.Threading.Tasks
open Squid

/// A trusted, one-to-one mapping. Raft addresses identify voters and leader hints.
/// Only the application API address is used for client traffic.
type ClientEndpoint =
    { Raft: IPEndPoint
      Api: IPEndPoint }

    // Both IPEndPoint and IPv6 scope IDs are mutable.
    member internal this.Copy() =
        { Raft = Membership.endpoint this.Raft; Api = Membership.endpoint this.Api }

/// Obtain leader-confirmed membership over an authenticated application channel.
/// The supplied candidates are the last validated routes, not the whole allowlist.
type MembershipSource =
    ClientEndpoint list -> CancellationToken -> Task<Result<ClusterMembership, ClusterError>>

type internal ClientRoutes(configuration: ClusterMembership option, endpoints: ClientEndpoint[]) =
    // A late response may update the preference of its own generation only.
    let mutable preferred = 0
    member _.Endpoints = endpoints
    member _.Configuration = configuration
    member _.Preferred
        with get () = Volatile.Read(&preferred)
        and set value = Volatile.Write(&preferred, value)

type internal ClientRouting private (initial: ClientRoutes, allowed: ClientEndpoint list, source: MembershipSource option) =
    let gate = obj()
    let mutable current = initial
    let invalid message = Error (LocalError (InvalidUsage message))
    let copy (config: ClusterMembership) =
        { config with Members = List.map Membership.endpoint config.Members }

    static member private Resolve(allowed: ClientEndpoint list, config: ClusterMembership) =
        if isNull (box config) || String.IsNullOrWhiteSpace config.DatabaseId ||
           config.Version < 0L || config.Position < 0L || isNull (box config.Members) then
            invalidArg "config" "Invalid cluster membership."
        let snapshot = { config with Members = List.map Membership.endpoint config.Members }
        Membership.validate snapshot.Members
        let routes =
            snapshot.Members
            |> List.map (fun ep ->
                allowed |> List.tryFind (fun route -> route.Raft = ep)
                |> Option.defaultWith (fun () -> invalidArg "config" "Unapproved Raft endpoint."))
        ClientRoutes(Some snapshot, List.toArray routes)

    static member Fixed(members: IPEndPoint list) =
        Membership.validate members
        let routes = members |> List.map (fun ep -> { Raft = ep; Api = ep }.Copy())
        ClientRouting(ClientRoutes(None, List.toArray routes), routes, None)

    static member Dynamic(config, allowed: ClientEndpoint list, fetch: MembershipSource) =
        ArgumentNullException.ThrowIfNull(fetch)
        if isNull (box allowed) ||
           allowed |> List.exists (fun route -> isNull (box route) || not (Membership.valid route.Raft && Membership.valid route.Api)) then
            invalidArg "allowed" "Expected concrete Raft and API addresses."
        let routes = allowed |> List.map _.Copy()
        if (routes |> List.distinctBy _.Raft).Length <> routes.Length ||
           (routes |> List.distinctBy _.Api).Length <> routes.Length then
            invalidArg "allowed" "Each Raft and API address must be unique."
        ClientRouting(ClientRouting.Resolve(routes, config), routes, Some fetch)

    member _.Current = Volatile.Read(&current)
    member _.CanRefresh = source.IsSome
    member this.Membership = this.Current.Configuration |> Option.map copy

    member _.Update(config: ClusterMembership) =
        if source.IsNone then invalid "This client uses fixed endpoints."
        else
            try
                let candidate = ClientRouting.Resolve(allowed, config)
                let next = candidate.Configuration.Value
                // Compare with the latest installed version, even for overlapping fetches.
                lock gate (fun () ->
                    let previous = current.Configuration.Value
                    if next.DatabaseId <> previous.DatabaseId then invalid "Different database."
                    elif next.Version < previous.Version then invalid "Stale membership version."
                    elif next.Version = previous.Version then
                        if List.sortBy string next.Members <> List.sortBy string previous.Members then
                            invalid "Conflicting membership at the same version."
                        else Ok (copy previous)
                    else
                        Volatile.Write(&current, candidate)
                        Ok (copy next))
            with :? ArgumentException as e -> invalid e.Message

    member this.Refresh(token: CancellationToken) = task {
        match source with
        | None -> return invalid "This client uses fixed endpoints."
        | Some fetch ->
            let candidates = this.Current.Endpoints |> Array.map _.Copy() |> Array.toList
            try
                // A source that blocks or ignores cancellation must not extend the
                // operation deadline or publish a late result after WaitAsync exits.
                let pending = Task.Run<Result<ClusterMembership, ClusterError>>((fun () -> fetch candidates token), token)
                let! result = pending.WaitAsync(token)
                token.ThrowIfCancellationRequested()
                return Result.bind this.Update result
            with
            | :? OperationCanceledException | :? TimeoutException -> return Error DeadlineExceeded
            | ex -> return Error (LocalError (CallbackFailed ex))
    }
