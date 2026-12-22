namespace Squid

open System
open System.Collections.Generic
open System.Collections.Immutable

// Indexed access lets a bounded read seek directly to its lower bound. The
// original F# Map<byte[],_> compares length first and remains the storage order.
type internal Ordered<'T> = ImmutableSortedSet<struct (byte[] * 'T)>

module internal Ordered =
    let private compareBytes (a: byte[]) (b: byte[]) =
        ReadOnlySpan<byte>(a).SequenceCompareTo(ReadOnlySpan<byte>(b))

    let empty<'T> : Ordered<'T> =
        ImmutableSortedSet.Create<struct (byte[] * 'T)>(
            Comparer<_>.Create(fun struct (a,_) struct (b,_) -> compareBytes a b))

    let private probe key = struct (key, Unchecked.defaultof<_>)

    let tryFind key (tree: Ordered<'T>) =
        match tree.TryGetValue(probe key) with
        | true, struct (_, value) -> Some value
        | _ -> None

    let replace key value (tree: Ordered<'T>) =
        let remaining = tree.Remove(probe key)
        match value with
        | Some v -> remaining.Add(struct (key,v))
        | None -> remaining

    let entries (codec: Codec<'K>) (bounds: KeyRange<'K>) (tree: Ordered<'T>) =
        let position key after =
            let i = tree.IndexOf(probe (codec.Encode key |> Array.copy))
            if i < 0 then ~~~i elif after then i + 1 else i
        let start =
            match bounds.Lower with
            | Bound.Unbounded -> 0
            | Bound.Inclusive k -> position k false
            | Bound.Exclusive k -> position k true
        let finish =
            match bounds.Upper with
            | Bound.Unbounded -> tree.Count
            | Bound.Inclusive k -> position k true
            | Bound.Exclusive k -> position k false
        if start = 0 then tree |> Seq.truncate finish
        else seq { for i in start .. finish - 1 do yield tree[i] }

    let range codec bounds tree =
        entries codec bounds tree |> Seq.map (fun struct (_,v) -> v)

module internal State =
    type Rows = Map<string, Map<byte[], byte[]>>
    type Indexes = Map<string * string, Ordered<Set<byte[]>>>
    type Root =
        { Rows: Rows
          OrderedRows: Map<string, Ordered<byte[]>>
          Indexes: Indexes
          Conflicts: Set<string * string * byte[]> }

    let empty = { Rows = Map.empty; OrderedRows = Map.empty; Indexes = Map.empty; Conflicts = Set.empty }

    // One entry per touched key. None is a deletion, distinct from an untouched key.
    type ChangeSet = Map<string * byte[], byte[] option>

    let rowsFor (rows: Rows) table =
        Map.tryFind table rows |> Option.defaultValue Map.empty

    let private editRows (rows: Rows) (table, key) value =
        let updated = (rowsFor rows table).Change(key, fun _ -> value)
        if updated.IsEmpty then rows.Remove table else rows.Add(table, updated)

    // Replay only the primary rows. Rebuild indexes once from the final live set.
    let apply (rows: Rows) (changes: ChangeSet) = Map.fold editRows rows changes

    let orderedRows root table =
        root.OrderedRows.TryFind table |> Option.defaultWith (fun () -> Ordered.empty)

    let private indexFor root bucket =
        root.Indexes.TryFind bucket |> Option.defaultWith (fun () -> Ordered.empty)

    let private editIndex root unique (table, name) value key add =
        let bucket = table, name
        let tree = indexFor root bucket
        let keys = Ordered.tryFind value tree |> Option.defaultValue Set.empty
        let updated = if add then keys.Add key else keys.Remove key
        let next = Ordered.replace value (if updated.IsEmpty then None else Some updated) tree
        let conflicts =
            if not unique then root.Conflicts
            elif updated.Count > 1 then root.Conflicts.Add(table, name, value)
            else root.Conflicts.Remove(table, name, value)
        { root with Indexes = root.Indexes.Add(bucket, next); Conflicts = conflicts }

    let validate root =
        if not root.Conflicts.IsEmpty then
            let table, name, _ = Set.minElement root.Conflicts
            raise (IO.InvalidDataException($"Duplicate value in unique index {table}.{name}."))
        root

    let rebuild (tables: Map<string, Definition>) (rows: Rows) =
        let mutable root = { empty with Rows = rows }
        for KeyValue(table, definition) in tables do
            let ordered = Ordered.empty<byte[]>.ToBuilder()
            for KeyValue(key, row) in rowsFor rows table do
                if definition.IsBag then definition.Validate key row
                ordered.Add(struct (key,row)) |> ignore
                for KeyValue(name, project) in definition.Indexes do
                    root <- editIndex root (definition.UniqueIndexes.Contains name) (table,name) (project row) key true
            root <- { root with OrderedRows = root.OrderedRows.Add(table,ordered.ToImmutable()) }
        validate root

    let update root (definition: Definition) table key value =
        if definition.IsBag then value |> Option.iter (definition.Validate key)
        let mutable next = root
        if not definition.Indexes.IsEmpty then
            let previous = Map.tryFind key (rowsFor root.Rows table)
            for KeyValue(name, project) in definition.Indexes do
                let oldKey = Option.map project previous
                let newKey = Option.map project value
                if oldKey <> newKey then
                    let unique = definition.UniqueIndexes.Contains name
                    match oldKey with
                    | Some old -> next <- editIndex next unique (table,name) old key false
                    | None -> ()
                    match newKey with
                    | Some current -> next <- editIndex next unique (table,name) current key true
                    | None -> ()
        let ordered = orderedRows root table |> Ordered.replace key value
        { next with Rows = editRows root.Rows (table, key) value
                    OrderedRows = root.OrderedRows.Add(table,ordered) }

    let find root table name encoded =
        let rows = rowsFor root.Rows table
        match Ordered.tryFind encoded (indexFor root (table,name)) with
        | None -> Seq.empty
        | Some keys -> keys |> Seq.map (fun key -> rows[key])

    let range root (table: Table<'K,'R>) bounds =
        orderedRows root table.Name |> Ordered.range table.KeyCodec bounds

    let bagEntries root (bag: BagTable<'K,'R>) key =
        // A pair prefix ends in 00 00. The exclusive successor 00 01
        // includes every suffix, even an empty row or a row of FF bytes.
        let prefix = Codec.pairPrefix (bag.KeyCodec.Encode key)
        let low = prefix.ToArray()
        prefix[prefix.Count - 1] <- 1uy
        let bounds = KeyRange.halfOpen low (prefix.ToArray())
        orderedRows root bag.Name |> Ordered.entries Codec.bytes bounds

    let indexRange root (index: SecondaryIndex<'K,'R,'V>) bounds =
        let table = index.Table.Name
        let rows = rowsFor root.Rows table
        indexFor root (table,index.Name)
        |> Ordered.range index.Codec bounds
        |> Seq.collect (fun keys -> keys |> Seq.map (fun key -> rows[key]))
