module Squid.Drill.RecoveryJournal

open System
open System.IO
open System.Security.Cryptography
open System.Text.Json
open System.Threading.Tasks
open Squid
open Squid.Cluster
open Squid.Reservations.Program
open Squid.Drill.Protocol

let wait (t: Task<'T>) = t.GetAwaiter().GetResult()
let require = function Ok v -> v | Error e -> failwithf "Drill operation failed: %A" e
let check ok message = if not ok then raise (InvalidDataException message)

let append (file: FileStream) value =
    file.Write(JsonSerializer.SerializeToUtf8Bytes value)
    file.WriteByte 10uy
    file.Flush true

// The drill has a closed set of test inputs. Never guess arbitrary application
// payloads from the journal hash or store credentials or payment details.
let order id variant : Reservation =
    let amount =
        match variant with
        | "reserve" -> quantity
        | "overstock" -> initial + 1
        | "changed" -> quantity + 1
        | _ -> raise (InvalidDataException "Unknown drill command.")
    { Id = id; Sku = sku; Quantity = amount }

let digest command = commands.Command.Encode command |> SHA256.HashData |> Convert.ToHexString

type Entry =
    { Sequence: int
      Sent: DateTimeOffset
      Order: Reservation
      Key: SessionRequest option
      Digest: string
      Attempts: int
      Reply: string }

let read (path: string) recovery =
    let mutable run = Guid.Empty
    let mutable finished = false
    let mutable active = None
    let entries = Collections.Generic.Dictionary<int,Entry>()
    for line in File.ReadLines path do
        use doc = JsonDocument.Parse line
        let root = doc.RootElement
        let data = root.GetProperty "data"
        let id = root.GetProperty("run").GetGuid()
        let kind = root.GetProperty("kind").GetString()
        if run = Guid.Empty then
            check (kind = "setup" && id <> Guid.Empty) "Missing journal header."
            run <- id
            let mode = data.GetProperty("mode").GetString()
            check (if recovery then mode = "recovery" else mode = "local" || mode = "ssh") "Wrong journal type."
        else check (not finished && id = run && kind <> "setup") "Mixed or trailing journal records."
        match kind with
        | "send" ->
            check active.IsNone "Unpaired send."
            let n = data.GetProperty("sequence").GetInt32()
            let request = data.GetProperty("request").GetGuid()
            let variant = if recovery then data.GetProperty("variant").GetString() else "reserve"
            let command = order request variant
            let hash = data.GetProperty("input").GetString()
            check (request <> Guid.Empty && hash = digest command) "Request input does not match journal digest."
            let key =
                if not recovery then None
                else
                    let session = data.GetProperty("session").GetGuid()
                    let serial = data.GetProperty("serial").GetInt64()
                    check ((session = Guid.Empty && serial = 0L) || (session <> Guid.Empty && serial > 0L)) "Invalid session key."
                    if session = Guid.Empty then None else Some { SessionId = session; Sequence = serial }
            let entry =
                { Sequence = n; Sent = root.GetProperty("utc").GetDateTimeOffset()
                  Order = command; Key = key; Digest = hash; Attempts = 1; Reply = "unanswered" }
            match entries.TryGetValue n with
            | true, prior ->
                check (prior.Digest = hash && prior.Key = key && prior.Order = command) "Changed retry."
                entries[n] <- { prior with Attempts = prior.Attempts + 1 }
            | _ ->
                check (n = entries.Count + 1) "Nonconsecutive sequence."
                entries.Add(n, entry)
            active <- Some (n,request)
        | "reply" ->
            let n = data.GetProperty("sequence").GetInt32()
            check (active = Some(n,data.GetProperty("request").GetGuid())) "Unmatched reply."
            entries[n] <- { entries[n] with Reply = data.GetProperty("result").GetString() }
            active <- None
        | "summary" ->
            check (not recovery && data.GetProperty("passed").GetBoolean()) "Incomplete drill."
            finished <- true
        | "fault" when recovery -> finished <- true
        | _ -> ()
    check (finished && active.IsNone && entries.Count > 0) "Truncated journal."
    run, entries.Values |> Seq.sortBy _.Sequence |> Seq.toArray

let classify = function
    | BackupRequest.Accepted -> "success"
    | BackupRequest.Rejected -> "rejected"
    | BackupRequest.Conflict -> "conflict"
    | BackupRequest.NotRecorded | BackupRequest.Acknowledged | BackupRequest.Expired -> "unverifiable"

let reconcile schema commands backup (run, entries: Entry[]) =
    let info = Backup.verifyAsync schema backup |> wait
    check (info.SourceClusterId = Some run) "Backup and journal belong to different runs."
    // Each API accepts one input per key. Check deliberately conflicting
    // attempts independently rather than replacing the original command.
    let results = Array.zeroCreate entries.Length
    for _,batch in entries |> Array.groupBy (fun e -> e.Order.Quantity) do
        let legacy = batch |> Array.choose (fun e -> if e.Key.IsNone then Some(e.Order.Id,e.Order) else None)
        let sessions = batch |> Array.choose (fun e -> e.Key |> Option.map (fun key -> key,e.Order))
        let byId =
            if legacy.Length = 0 then Map.empty
            else Cluster.checkRequestsAsync schema commands backup legacy |> wait
        let byKey =
            if sessions.Length = 0 then Map.empty
            else Cluster.checkSessionRequestsAsync schema commands backup sessions |> wait
        for entry in batch do
            results[entry.Sequence-1] <-
                match entry.Key with
                | Some key -> byKey[key]
                | None -> byId[entry.Order.Id]
    info, results

let local journal backup =
    let run,entries = read journal false
    let info,statuses = reconcile schema commands backup (run,entries)
    check (entries.Length = 6 && (entries |> Array.sumBy _.Attempts) = 8) "Unexpected Phase 14 request count."
    let rows =
        Array.map2 (fun entry status ->
            {| request = entry.Order.Id; attempts = entry.Attempts; reply = entry.Reply
               category = classify status; status = string status |}) entries statuses
    printfn "%s" (JsonSerializer.Serialize {| run = run; position = info.Position; requests = rows |})
    check ((statuses |> Array.filter ((=) BackupRequest.Accepted)).Length = 5 &&
           Array.forall2 (fun entry status ->
               match entry.Reply, status with
               | "ok", BackupRequest.Accepted
               | ("not-leader" | "no-quorum"), BackupRequest.NotRecorded -> true
               | _ -> false) entries statuses) "Phase 14 receipts differ from the journal."
