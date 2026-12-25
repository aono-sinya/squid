namespace Squid

open System
open System.Threading

/// A view is valid only on the callback's thread and only until the callback returns.
type internal Session(owner: obj, tables: Map<string, Definition>, snapshot: State.Root) =
    static let current = AsyncLocal<Session option>()
    let threadId = Environment.CurrentManagedThreadId
    let mutable active = true
    let mutable root = snapshot
    let mutable changes : State.ChangeSet = Map.empty
    let mutable failure : DbError option = None
    let mutable inOperation = false

    // Record the first failure even if the callback catches the operation's exception.
    member private _.Record(error) =
        Interlocked.CompareExchange(&failure, Some error, None) |> ignore

    member private this.Fail(error) =
        this.Record error
        invalidOp $"Database operation failed: {error}"

    member private _.Active = Volatile.Read(&active)

    static member CheckEntry() =
        match current.Value with
        | Some session when session.Active ->
            let error = InvalidUsage "Nested database calls are not supported."
            session.Record error
            Error error
        | _ -> Ok ()

    member private this.CheckAccess() =
        if not this.Active then invalidOp "The view has expired."
        if threadId <> Environment.CurrentManagedThreadId || inOperation then
            this.Fail(InvalidUsage "Parallel or recursive view access.")

    member private this.Operate(table: Table<'K, 'R>, operation: unit -> 'T) =
        this.CheckAccess()
        if isNull (box table) || not (obj.ReferenceEquals(owner, table.Owner)) then
            this.Fail InvalidTable

        inOperation <- true
        try
            try operation ()
            with
            | :? IO.IOException as ex when table.Storage = Disk ->
                this.Record(StorageError ex.Message)
                reraise ()
            | :? IO.InvalidDataException as ex when table.Storage = Disk ->
                this.Record(StorageError ex.Message)
                reraise ()
            | ex ->
                this.Record(CodecError ex.Message)
                reraise ()
        finally
            inOperation <- false

    member private this.Decode(table: Table<'K, 'R>) bytes =
        match table.RowCodec.Decode(Array.copy bytes) with
        | Ok row -> row
        | Error message -> this.Fail(CodecError message)

    member private this.Get(table: Table<'K, 'R>, key: 'K) =
        this.Operate(table, fun () ->
            let bytes = table.KeyCodec.Encode key |> Array.copy
            State.tryGet root table.Name bytes |> Option.map (this.Decode table))

    member private this.BagRows(bag: BagTable<'K,'R>) =
        if isNull (box bag) then this.Fail InvalidTable
        bag.Rows

    member private this.GetAll(bag: BagTable<'K,'R>, key) =
        let table = this.BagRows bag
        this.Operate(table, fun () ->
            State.bagEntries root bag key
            |> Seq.map (fun struct (_,bytes) -> this.Decode table bytes)
            |> Seq.toArray)

    member private this.CheckLimit limit =
        if limit <= 0 then this.Fail(InvalidUsage "Limit must be positive.")

    member private this.CheckScan(table: Table<'K,'R>) =
        if table.Storage = Disk then this.Fail(InvalidUsage "Disk supports primary-key lookups only.")

    member private this.UserCode(callback) =
        try callback ()
        with ex ->
            this.Record(CallbackFailed ex)
            reraise ()

    member private this.Take(table: Table<'K,'R>, limit, rows) =
        rows |> Seq.truncate limit |> Seq.map (this.Decode table) |> Seq.toArray

    member private this.Scan(table: Table<'K, 'R>, limit) =
        this.Operate(table, fun () ->
            this.CheckScan table
            this.CheckLimit limit
            let rows = State.rowsFor root.Rows table.Name
            this.Take(table, limit, rows.Values))

    member private this.Fold(table: Table<'K,'R>, seed, folder) =
        this.Operate(table, fun () ->
            this.CheckScan table
            (State.rowsFor root.Rows table.Name).Values
            |> Seq.fold (fun acc bytes ->
                let row = this.Decode table bytes
                this.UserCode(fun () -> folder acc row)) seed)

    member private this.Choose(table: Table<'K,'R>, limit, chooser) =
        this.Operate(table, fun () ->
            this.CheckScan table
            this.CheckLimit limit
            (State.rowsFor root.Rows table.Name).Values
            |> Seq.choose (fun bytes ->
                let row = this.Decode table bytes
                this.UserCode(fun () -> chooser row))
            |> Seq.truncate limit |> Seq.toArray)

    member private this.Range(table: Table<'K,'R>, bounds, limit) =
        this.Operate(table, fun () ->
            this.CheckScan table
            this.CheckLimit limit
            this.Take(table, limit, State.range root table bounds))

    member internal this.CheckIndex(index: SecondaryIndex<'K,'R,'V>) =
        this.CheckAccess()
        if isNull (box index) then this.Fail InvalidTable
        if not (obj.ReferenceEquals(owner, index.Table.Owner)) then this.Fail InvalidTable
        if index.IsOnline && not (root.Indexes.ContainsKey(index.Table.Name, index.Name)) then
            this.Fail(IndexNotReady(index.Table.Name, index.Name))

    member private this.FindRange(index: SecondaryIndex<'K,'R,'V>, bounds, limit) =
        this.CheckIndex index
        this.Operate(index.Table, fun () ->
            this.CheckLimit limit
            this.Take(index.Table, limit, State.indexRange root index bounds))

    member private this.Find(index: SecondaryIndex<'K, 'R, 'V>, value: 'V) =
        this.CheckIndex index
        let table = index.Table
        this.Operate(table, fun () ->
            let encoded = index.Codec.Encode value |> Array.copy
            State.find root table.Name index.Name encoded
            |> Seq.map (this.Decode table)
            |> Seq.toArray)

    member private _.Change(table, key, value) =
        let definition = tables[table]
        if definition.IsBag && (State.rowsFor root.Rows table).ContainsKey key = Option.isSome value then false
        else
            root <- State.update root definition table key value
            changes <- changes.Add((table, key), value)
            true

    member private this.EditObject(bag: BagTable<'K,'R>, row, add) =
        let table = this.BagRows bag
        this.Operate(table, fun () ->
            let key, bytes = bag.EncodeObject row
            this.Change(table.Name, key, if add then Some bytes else None))

    member private this.DeleteAll(bag: BagTable<'K,'R>, key) =
        this.Operate(this.BagRows bag, fun () ->
            // The immutable range remains valid while Change replaces the working root.
            let mutable count = 0
            for struct (physical, _) in State.bagEntries root bag key do
                if this.Change(bag.Name, physical, None) then count <- count + 1
            count)

    member private this.UpdateIf(table: Table<'K,'R>, key, predicate, update) =
        this.Operate(table, fun () ->
            let encoded = table.KeyCodec.Encode key |> Array.copy
            let current =
                State.tryGet root table.Name encoded |> Option.map (this.Decode table)
            if not (this.UserCode(fun () -> predicate current)) then false
            else
                match this.UserCode(fun () -> update current) with
                | None when current.IsNone -> ()
                | None -> this.Change(table.Name, encoded, None) |> ignore
                | Some row ->
                    if table.KeyCodec.Encode(table.KeyOf row) <> encoded then
                        this.Fail(InvalidUsage "A conditional update cannot change the primary key.")
                    let value = table.RowCodec.Encode row |> Array.copy
                    this.Change(table.Name, encoded, Some value) |> ignore
                true)

    member private this.Put(table: Table<'K, 'R>, row: 'R) =
        this.Operate(table, fun () ->
            let key = table.KeyOf row |> table.KeyCodec.Encode |> Array.copy
            let bytes = table.RowCodec.Encode row |> Array.copy
            this.Change(table.Name, key, Some bytes) |> ignore)

    member private this.Delete(table: Table<'K, 'R>, key: 'K) =
        this.Operate(table, fun () ->
            let bytes = table.KeyCodec.Encode key |> Array.copy
            this.Change(table.Name, bytes, None) |> ignore)

    member this.ReadView =
        { new IReadView with
            member _.GetAll(bag, key) = this.GetAll(bag, key)
            member _.Scan table = this.Scan(table, Int32.MaxValue)
            member _.Scan(table, limit) = this.Scan(table, limit)
            member _.Fold(table, seed, folder) = this.Fold(table, seed, folder)
            member _.Choose(table, limit, chooser) = this.Choose(table, limit, chooser)
            member _.Range(table, bounds, limit) = this.Range(table, bounds, limit)
            member _.FindRange(index, bounds, limit) = this.FindRange(index, bounds, limit)
            member _.Find(index, value) = this.Find(index, value)
            member _.TryGet(table, key) = this.Get(table, key) }

    member this.Transaction : ITransaction =
        { new ITransaction with
            member _.GetAll(bag, key) = this.GetAll(bag, key)
            member _.Scan table = this.Scan(table, Int32.MaxValue)
            member _.Scan(table, limit) = this.Scan(table, limit)
            member _.Fold(table, seed, folder) = this.Fold(table, seed, folder)
            member _.Choose(table, limit, chooser) = this.Choose(table, limit, chooser)
            member _.Range(table, bounds, limit) = this.Range(table, bounds, limit)
            member _.FindRange(index, bounds, limit) = this.FindRange(index, bounds, limit)
            member _.Find(index, value) = this.Find(index, value)
            member _.TryGet(table, key) = this.Get(table, key)
            member _.Add(bag, row) = this.EditObject(bag, row, true)
            member _.DeleteObject(bag, row) = this.EditObject(bag, row, false)
            member _.DeleteAll(bag, key) = this.DeleteAll(bag, key)
            member _.UpdateIf(table, key, predicate, update) = this.UpdateIf(table, key, predicate, update)
            member _.Savepoint callback = this.Savepoint callback
            member _.Put(table, row) = this.Put(table, row)
            member _.Delete(table, key) = this.Delete(table, key) }

    member this.Run(callback: unit -> 'T) =
        let previous = current.Value
        current.Value <- Some this
        try
            try
                let result = callback ()
                match Volatile.Read(&failure) with
                | Some error -> Error error
                | None -> Ok (result, changes, root)
            with ex ->
                Error (defaultArg failure (CallbackFailed ex))
        finally
            Volatile.Write(&active, false)
            current.Value <- previous
            // An escaped view must not keep an old database snapshot alive.
            root <- State.empty
            changes <- Map.empty

    member private this.Savepoint<'T,'E>(callback: ITransaction -> Result<'T,'E>) : Result<'T,'E> =
        this.CheckAccess()
        inOperation <- true
        try
            // Give the child its own lifetime. Only the outermost session may
            // check final uniqueness, append to the log or publish notifications.
            let child = Session(owner, tables, root)
            match child.Run(fun () -> callback child.Transaction) with
            | Error error -> this.Fail error
            | Ok (Error reason, _, _) -> Error reason
            | Ok (Ok value, delta, after) ->
                for KeyValue(key, row) in delta do changes <- changes.Add(key, row)
                root <- after
                Ok value
        finally inOperation <- false

    // Check the final state, so exchanges of two unique values work in either order.
    member this.RunTransaction(callback: ITransaction -> Result<'T,'E>) =
        match this.Run(fun () -> callback this.Transaction) with
        | Ok (Ok _, _, after) when not after.Conflicts.IsEmpty ->
            let table, index, _ = Set.minElement after.Conflicts
            Error (UniqueViolation(table,index))
        | result -> result
