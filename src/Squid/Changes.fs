namespace Squid

open System
open System.Collections.Generic
open System.Threading
open System.Threading.Channels

// Each reader has its own bounded queue. The publisher never runs a consumer
// continuation. An ordered terminal event stays readable after Close.
type internal SystemHub<'T>() =
    let gate = obj()
    let feeds = HashSet<Channel<int64 * DateTimeOffset * 'T>>()
    let mutable closed = false
    let mutable sequence = 0L

    let publish event =
        sequence <- sequence + 1L
        if feeds.Count > 0 then
            let item = sequence,DateTimeOffset.UtcNow,event
            for feed in feeds do feed.Writer.TryWrite item |> ignore

    member _.Publish event = lock gate (fun () -> if not closed then publish event)

    member _.Close event =
        lock gate (fun () ->
            if not closed then
                closed <- true
                publish event
                for feed in feeds do feed.Writer.TryComplete() |> ignore
                feeds.Clear())

    member _.Subscribe(capacity) =
        let size = defaultArg capacity 64
        match Session.CheckEntry() with
        | Error e -> Error e
        | Ok () when size < 1 -> Error (InvalidUsage "Subscription capacity must be positive.")
        | Ok () ->
            lock gate (fun () ->
                if closed then Error Closed
                else
                    let settings = BoundedChannelOptions(size, FullMode = BoundedChannelFullMode.DropOldest,
                                                         SingleWriter = true, AllowSynchronousContinuations = false)
                    let feed = Channel.CreateBounded<int64 * DateTimeOffset * 'T>(settings)
                    feeds.Add feed |> ignore
                    let first = sequence
                    let mutable last = first
                    let mutable reading = 0
                    let enter () =
                        match Session.CheckEntry() with
                        | Error e -> Error e
                        | Ok () when Interlocked.CompareExchange(&reading, 1, 0) <> 0 -> Error Busy
                        | Ok () -> Ok ()
                    let convert (n,utc,event) =
                        let missed = n - last - 1L
                        last <- n
                        { Sequence = n - first; OccurredAtUtc = utc; Missed = missed; Event = event }
                    Ok { new ISystemSubscription<'T> with
                            member _.Dispose() =
                                lock gate (fun () ->
                                    feeds.Remove feed |> ignore
                                    feed.Writer.TryComplete() |> ignore)
                                let mutable item = Unchecked.defaultof<_>
                                while feed.Reader.TryRead(&item) do ()
                            member _.TryRead() =
                                match enter () with
                                | Error e -> Error e
                                | Ok () ->
                                    try
                                        let mutable item = Unchecked.defaultof<_>
                                        if feed.Reader.TryRead(&item) then Ok (Some (convert item))
                                        elif feed.Reader.Completion.IsCompleted then Error Closed
                                        else Ok None
                                    finally Volatile.Write(&reading,0)
                            member _.ReadAsync(token) = task {
                                match enter () with
                                | Error e -> return Error e
                                | Ok () ->
                                    try
                                        try
                                            let! item = feed.Reader.ReadAsync(defaultArg token CancellationToken.None)
                                            return Ok (convert item)
                                        with :? ChannelClosedException -> return Error Closed
                                    finally Volatile.Write(&reading,0)
                            } })

// Only immutable storage bytes cross the writer boundary. None signals a Raft
// snapshot replacement, for which individual row changes aren't available.
type private EncodedChanges = (byte[] * byte[] option)[] option

type private Feed(capacity) =
    let options =
        BoundedChannelOptions(capacity, FullMode = BoundedChannelFullMode.DropOldest,
                              AllowSynchronousContinuations = false, SingleWriter = true)
    let channel = Channel.CreateBounded<int64 * EncodedChanges>(options)
    let mutable sequence = 0L

    member _.Publish changes =
        sequence <- sequence + 1L
        channel.Writer.TryWrite((sequence, changes)) |> ignore

    member _.ReadAsync(token) = channel.Reader.ReadAsync(token)

    member _.Close(discard) =
        channel.Writer.TryComplete() |> ignore
        if discard then
            let mutable item = Unchecked.defaultof<_>
            while channel.Reader.TryRead(&item) do ()

type internal ChangeHub() =
    let gate = obj()
    let feeds = Dictionary<string, HashSet<Feed>>()
    let mutable closed = false

    let unsubscribe name (feed: Feed) =
        lock gate (fun () ->
            match feeds.TryGetValue name with
            | true, active ->
                active.Remove feed |> ignore
                if active.Count = 0 then feeds.Remove name |> ignore
            | _ -> ())
        feed.Close(true)

    let decode (codec: Codec<'T>) bytes =
        match codec.Decode(Array.copy bytes) with
        | Ok value -> value
        | Error message -> invalidOp message

    let subscription (table: Table<'K,'R>) (feed: Feed) =
        let mutable last = 0L
        let mutable reading = 0
        let convert (key, value) =
            let k = decode table.KeyCodec key
            match value with
            | None -> RowChange.Delete k
            | Some row -> RowChange.Upsert(k, decode table.RowCodec row)
        { new IChangeSubscription<'K,'R> with
            member _.Dispose() = unsubscribe table.Name feed
            member _.ReadAsync(token) = task {
                match Session.CheckEntry() with
                | Error error -> return Error error
                | Ok () when Interlocked.CompareExchange(&reading, 1, 0) <> 0 -> return Error Busy
                | Ok () ->
                    try
                        try
                            let! sequence, encoded = feed.ReadAsync(defaultArg token CancellationToken.None)
                            try
                                let changes = encoded |> Option.map (Array.map convert) |> Option.defaultValue [||]
                                let missed = sequence - last - 1L
                                last <- sequence
                                return Ok { Sequence = sequence; Missed = missed; Changes = changes
                                            ResyncRequired = missed > 0L || encoded.IsNone }
                            with ex -> return Error (CodecError ex.Message)
                        with :? ChannelClosedException -> return Error Closed
                    finally Volatile.Write(&reading, 0)
            } }

    member _.Subscribe(owner, table: Table<'K,'R>, capacity) =
        let capacity = defaultArg capacity 64
        match Session.CheckEntry() with
        | Error error -> Error error
        | Ok () when capacity < 1 -> Error (InvalidUsage "Subscription capacity must be positive.")
        | Ok () when isNull (box table) || not (obj.ReferenceEquals(owner, table.Owner)) -> Error InvalidTable
        | Ok () when table.Storage = Disk -> Error (InvalidUsage "Disk does not support change feeds.")
        | Ok () ->
            lock gate (fun () ->
                if closed then Error Closed
                else
                    let feed = Feed capacity
                    match feeds.TryGetValue table.Name with
                    | true, active -> active.Add feed |> ignore
                    | _ -> feeds.Add(table.Name, HashSet<Feed>([feed]))
                    Ok (subscription table feed))

    // Serialize registration with publication. No application code or waiting
    // for consumers on this path. Repeated writes already share one change slot.
    member _.Commit(before: State.Root, changes: State.ChangeSet, publish) =
        lock gate (fun () ->
            publish ()
            if feeds.Count > 0 && not changes.IsEmpty then
                let batches = Dictionary<string, ResizeArray<byte[] * byte[] option>>()
                for KeyValue((name,key), value) in changes do
                    if feeds.ContainsKey name && (State.rowsFor before.Rows name).TryFind key <> value then
                        match batches.TryGetValue name with
                        | true, rows -> rows.Add(key, value)
                        | _ -> batches.Add(name, ResizeArray([key, value]))
                for KeyValue(name, rows) in batches do
                    let batch = Some (rows.ToArray())
                    for feed in feeds[name] do feed.Publish batch)

    member _.Replace(publish) =
        lock gate (fun () ->
            publish ()
            for active in feeds.Values do
                for feed in active do feed.Publish None)

    member _.Close() =
        lock gate (fun () ->
            closed <- true
            for active in feeds.Values do
                for feed in active do feed.Close(false)
            feeds.Clear())
