#r "../src/Squid/bin/Debug/net10.0/Squid.dll"

open Squid

type Membership = { Team: string; User: string }
type Seats = { Team: string; Free: int }

let schema = Schema()
let members =
    schema.DefineBag("members", Memory, 1, (fun (m: Membership) -> m.Team),
                     Codec.string, Codec.json<Membership>)
let byUser = schema.DefineIndex(members.Rows, "user", (fun m -> m.User), Codec.string, 1)
let seats =
    schema.DefineSet("seats", Memory, 1, (fun (s: Seats) -> s.Team), Codec.string, Codec.json<Seats>)

let join (tx: ITransaction) user =
    tx.Savepoint(fun part ->
        let entry = { Team = "blue"; User = user }
        if not (part.Add(members, entry)) then Error "already a member"
        else
            match part.Increment(seats, "blue", -1, (fun s -> s.Free), (fun s n -> { s with Free = n })) with
            | Some free when free >= 0 -> Ok free
            | _ -> Error "team full")

let require = function Ok value -> value | Error error -> failwithf "%A" error

let run (db: IDatabase) = task {
    let! result = db.Transact(fun tx ->
        tx.UpdateIf(seats, "blue", Option.isNone, fun _ -> Some { Team = "blue"; Free = 2 }) |> ignore
        let attempts = ["Aki"; "Aki"; "Ren"; "Mei"] |> List.map (join tx)
        Ok attempts : Result<_,unit>)
    printfn "Free seats after each attempt %A" (require result)

    let users, remaining, rejected =
        db.Read(fun v ->
            v.GetAll(members, "blue") |> Array.map _.User,
            v.TryGet(seats, "blue") |> Option.map _.Free,
            v.Find(byUser, "Mei")) |> require
    if users <> [|"Aki";"Ren"|] || remaining <> Some 0 || rejected.Length <> 0 then
        failwith "Unexpected membership or capacity after rollback"
    printfn "Members %A, free seats %A" users remaining
}

let db = Db.openMemory schema
try (run db).GetAwaiter().GetResult()
finally db.DisposeAsync().AsTask().GetAwaiter().GetResult()
