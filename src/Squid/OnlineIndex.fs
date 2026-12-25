namespace Squid

open System
open System.Collections.Generic
open System.Threading

type internal IndexDelta =
    { Keys: HashSet<byte[]>
      Rows: Map<byte[],byte[]> }

/// Only the writer records and detaches keys. The builder owns the detached
/// set, the previous row snapshot and its unpublished tree.
type internal IndexBuild(owner, tables, table, name, projection: OnlineProjection, token: CancellationToken) =
    let mutable dirty = HashSet<byte[]>(HashIdentity.Structural)
    let mutable previous : Map<byte[],byte[]> = Map.empty
    let mutable tree : Ordered<Set<byte[]>> = Ordered.empty

    let project action =
        // Apply the normal callback re-entry rules even on a background thread.
        let session = Session(owner, tables, State.empty)
        let result = session.Run action
        token.ThrowIfCancellationRequested()
        match result with
        | Ok _ -> Ok ()
        | Error (CallbackFailed ex) -> Error (CodecError ex.Message)
        | Error error -> Error error

    let edit key value add =
        tree <- State.editBucket tree value key add |> fst

    member _.Record(changes: State.ChangeSet) =
        for KeyValue((target,key),_) in changes do
            if target = table then dirty.Add key |> ignore

    member _.Detach(root: State.Root) =
        let keys = dirty
        dirty <- HashSet<byte[]>(HashIdentity.Structural)
        { Keys = keys; Rows = State.rowsFor root.Rows table }

    member _.Scan(rows: Map<byte[],byte[]>) =
        project (fun () ->
            for KeyValue(key,row) in rows do
                token.ThrowIfCancellationRequested()
                edit key (projection.Project row) true
            previous <- rows)

    member _.CatchUp(delta: IndexDelta) =
        project (fun () ->
            for key in delta.Keys do
                token.ThrowIfCancellationRequested()
                let old = previous.TryFind key |> Option.map projection.Project
                let current = delta.Rows.TryFind key |> Option.map projection.Project
                if old <> current then
                    old |> Option.iter (fun value -> edit key value false)
                    current |> Option.iter (fun value -> edit key value true)
            previous <- delta.Rows)

    member _.Publish(root: State.Root, definitions: Map<string,Definition>) =
        let next = { root with Indexes = root.Indexes.Add((table,name), tree) }
        let active = definitions.Add(table, definitions[table].Activate(name,projection))
        next, active
