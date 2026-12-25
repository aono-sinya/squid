namespace Squid

open System
open System.Collections.Generic
open System.Diagnostics
open System.Threading

// Only the pool owns enumerators. An escaped handle cannot pin the snapshot
// after exhaustion, expiry or shutdown, even if its caller forgets Dispose.
type private Position =
    { Rows: IEnumerator<byte[]>
      Start: int64
      Timer: Timer
      mutable Positioned: bool }

type internal CursorPool(owner, tables, options: CursorOptions) =
    let gate = obj()
    let positions = Dictionary<int64, Position>()
    let mutable nextId = 0L
    let mutable closed = false
    let lifetime = TimeSpan.FromMilliseconds(ceil options.Lifetime.TotalMilliseconds)

    let release id =
        lock gate (fun () ->
            let mutable position = Unchecked.defaultof<Position>
            if positions.Remove(id, &position) then
                position.Timer.Dispose()
                position.Rows.Dispose())

    let expired p = Stopwatch.GetElapsedTime p.Start >= options.Lifetime

    let prune () =
        // A busy thread pool may deliver the timer callback late.
        for id in positions.Keys |> Seq.filter (fun id -> expired positions[id]) |> Seq.toArray do
            release id

    // Advance by one encoded row for lookahead. Run user codecs outside the lock.
    let take id count =
        lock gate (fun () ->
            match positions.TryGetValue id with
            | _ when closed -> Error Closed
            | false, _ -> Error CursorExpired
            | true, p when expired p ->
                release id
                Error CursorExpired
            | _ when count < 1 -> Error (InvalidUsage "Page size must be positive.")
            | true, p ->
                if not p.Positioned then p.Positioned <- p.Rows.MoveNext()
                let page = ResizeArray<byte[]>()
                while p.Positioned && page.Count < count do
                    page.Add p.Rows.Current
                    p.Positioned <- p.Rows.MoveNext()
                if not p.Positioned then release id
                Ok (page, p.Positioned))

    let handle id (codec: Codec<'R>) =
        let mutable reading = 0
        { new IReadCursor<'R> with
            member _.Dispose() = release id
            member _.ReadPage(count) =
                match Session.CheckEntry() with
                | Error error -> Error error
                | Ok () when Interlocked.CompareExchange(&reading, 1, 0) <> 0 -> Error Busy
                | Ok () ->
                    try
                        try
                            match take id count with
                            | Error error -> Error error
                            | Ok (page, more) ->
                                let items = Array.init page.Count (fun i ->
                                    match codec.Decode(Array.copy page[i]) with
                                    | Ok row -> row
                                    | Error message -> invalidOp message)
                                Ok { Items = items; HasMore = more }
                        with ex ->
                            release id
                            Error (CodecError ex.Message)
                    finally Volatile.Write(&reading, 0) }

    let register (codec: Codec<'R>) (rows: seq<byte[]>) =
        lock gate (fun () ->
            if positions.Count >= options.Capacity then prune ()
            if closed then Error Closed
            elif positions.Count >= options.Capacity then Error CursorLimitReached
            else
                nextId <- nextId + 1L
                let id = nextId
                let start = Stopwatch.GetTimestamp()
                let timer = new Timer((fun _ -> release id), null, lifetime, Timeout.InfiniteTimeSpan)
                positions.Add(id, { Rows = rows.GetEnumerator(); Positioned = false
                                    Start = start; Timer = timer })
                Ok (handle id codec))

    let capture snapshot (table: Table<'K,'R>) query =
        match Session.CheckEntry() with
        | Error error -> Error error
        | Ok () when lock gate (fun () -> closed) -> Error Closed
        | Ok () when isNull (box table) || not (obj.ReferenceEquals(owner, table.Owner)) -> Error InvalidTable
        | Ok () when table.Storage = Disk -> Error (InvalidUsage "Disk does not support cursors.")
        | Ok () ->
            let session = Session(owner, tables, snapshot)
            match session.Run(fun () -> query session) with
            | Error (CallbackFailed ex) -> Error (CodecError ex.Message)
            | Error error -> Error error
            | Ok (rows, _, _) -> register table.RowCodec rows

    static member Validate(options: CursorOptions) =
        if options.Capacity < 1 then invalidArg "options" "Cursor capacity must be positive."
        if options.Lifetime.TotalMilliseconds < 1. || options.Lifetime.TotalMilliseconds > 4294967294. then
            invalidArg "options" "Cursor lifetime must be between 1 and 4294967294 milliseconds."

    member _.Open(snapshot, table, bounds) =
        capture snapshot table (fun _ -> State.range snapshot table bounds)

    member _.OpenIndex(snapshot, index: SecondaryIndex<'K,'R,'V>, bounds) =
        if isNull (box index) then Error InvalidTable
        else capture snapshot index.Table (fun session ->
            session.CheckIndex index
            State.indexRange snapshot index bounds)

    member _.Count = lock gate (fun () -> positions.Count)

    member _.Close() =
        lock gate (fun () ->
            closed <- true
            for id in positions.Keys |> Seq.toArray do release id)
