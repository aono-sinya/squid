namespace Squid

open System
open System.Threading
open System.Threading.Tasks

/// EventId is stable across redelivery and backup restore. Position orders a single outbox.
type OutboxMessage<'Event> =
    { Position: int64
      EventId: Guid
      Payload: 'Event }

type internal OutboxRow<'Event> =
    | Watermark of int64
    | Pending of OutboxMessage<'Event>

module internal OutboxDelivery =
    // The read and each acknowledgement are short independent operations. Never
    // hold a database view, writer or Raft gate while calling the sender.
    let dispatch (token: CancellationToken)
                 (read: unit -> Task<Result<OutboxMessage<'T>[], 'Error>>)
                 (send: OutboxMessage<'T> -> CancellationToken -> Task<unit>)
                 (ack: OutboxMessage<'T> -> Task<Result<unit,'Error>>) = task {
        token.ThrowIfCancellationRequested()
        let! batch = read ()
        match batch with
        | Error error -> return Error error
        | Ok messages ->
            let mutable count = 0
            let mutable failure = None
            while count < messages.Length && failure.IsNone do
                token.ThrowIfCancellationRequested()
                let message = messages[count]
                do! send message token
                token.ThrowIfCancellationRequested()
                let! result = ack message
                match result with
                | Ok () -> count <- count + 1
                | Error error -> failure <- Some error
            return match failure with Some error -> Error error | None -> Ok count
    }

[<Sealed>]
type Outbox<'Event> internal (table: Table<int64, OutboxRow<'Event>>) =
    member internal _.Table = table
    member _.Name = table.Name
    member _.Version = table.Version

    /// Reserve the position and persist the event in this business transaction.
    member _.Enqueue(tx: ITransaction, payload: 'Event) =
        let position =
            match tx.TryGet(table, 0L) with
            | None -> 1L
            | Some (Watermark n) when n < Int64.MaxValue -> n + 1L
            | _ -> invalidOp "Invalid or exhausted outbox position."
        let message = { Position = position; EventId = Guid.NewGuid(); Payload = payload }
        tx.Put(table, Watermark position)
        tx.Put(table, Pending message)
        message.EventId

    member _.Pending(view: IReadView, limit: int) =
        view.Range(table, { KeyRange.all with Lower = Bound.Exclusive 0L }, limit)
        |> Array.map (function Pending message -> message | Watermark _ -> invalidOp "Invalid outbox entry.")

    /// Match both fields so a stale acknowledgement cannot delete an unrelated event.
    member _.Acknowledge(tx: ITransaction, position: int64, eventId: Guid) =
        match tx.TryGet(table, position) with
        | Some (Pending message) when message.EventId = eventId ->
            tx.Delete(table, position)
            true
        | _ -> false

    /// Deliver at most limit events. Sender exceptions and cancellation propagate
    /// without acknowledging the current message. Retry with the same outbox.
    member this.DispatchAsync(db: IDatabase, limit: int,
                              send: OutboxMessage<'Event> -> CancellationToken -> Task<unit>,
                              ?cancellationToken: CancellationToken) =
        let read () =
            db.Read(fun view -> this.Pending(view, limit))
            |> Result.mapError Failed |> Task.FromResult
        let ack message =
            db.Transact(fun tx ->
                this.Acknowledge(tx, message.Position, message.EventId) |> ignore
                Ok () : Result<unit,unit>)
        OutboxDelivery.dispatch (defaultArg cancellationToken CancellationToken.None) read send ack

[<AutoOpen>]
module OutboxSchema =
    // Key zero holds the high-water mark even when the queue has been drained.
    // Its eight-byte row is distinct from the 24-byte event header plus payload.
    let private rowCodec (codec: Codec<'T>) : Codec<OutboxRow<'T>> =
        let number = Codec.orderedInt64
        let decode (bytes: byte[]) =
            if bytes.Length <> 8 && bytes.Length < 24 then Error "Truncated outbox row."
            else
                match number.Decode bytes[..7] with
                | Error error -> Error error
                | Ok n when n < 1L -> Error "Invalid outbox position."
                | Ok n when bytes.Length = 8 -> Ok (Watermark n)
                | Ok n ->
                    let id = Guid(bytes[8..23])
                    if id = Guid.Empty then Error "Invalid outbox event ID."
                    else
                        codec.Decode bytes[24..]
                        |> Result.map (fun payload -> Pending { Position = n; EventId = id; Payload = payload })
        { FormatId = $"squid/outbox/v1/{codec.FormatId}"
          Encode = function
            | Watermark n -> number.Encode n
            | Pending message ->
                Array.concat [number.Encode message.Position; message.EventId.ToByteArray(); codec.Encode message.Payload]
          Decode = decode }

    type Schema with
        /// Each outbox is a dedicated Durable table with a versioned payload contract.
        member this.DefineOutbox(name, version, codec: Codec<'Event>) =
            ArgumentException.ThrowIfNullOrWhiteSpace codec.FormatId
            let key = function Watermark _ -> 0L | Pending message -> message.Position
            Outbox(this.DefineSet(name, Durable, version, key, Codec.orderedInt64, rowCodec codec))
