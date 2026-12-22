module Squid.Tests.BagTests

open System
open System.IO
open System.Threading
open System.Threading.Tasks
open Squid
open Squid.Cluster
open Squid.Tests.PersistenceTests
open Xunit

type Member = { Group: string; User: string }
let private row group user = { Group = group; User = user }
let private a,b,c = row "team" "a", row "team" "b", row "other" "a"

let private equal expected actual =
    if expected <> actual then failwithf "Expected %A, got %A" expected actual

let private require = function
    | Ok x -> x
    | Error e -> failwithf "Unexpected error %A" e

let private define storage =
    let schema = Schema()
    let bag = schema.DefineBag("members", storage, 1, (fun r -> r.Group), Codec.string, Codec.json<Member>)
    let users = schema.DefineIndex(bag.Rows, "user", (fun r -> r.User), Codec.string, 1)
    schema, bag, users

[<Fact>]
let ``bag prefix bounds separate empty NUL and longer keys while preserving distinct rows`` () = task {
    let schema, bag, users = define Memory
    let bytes = schema.DefineBag("bytes", Memory, 1, (fun _ -> ""), Codec.string, Codec.bytes)
    use db = Db.openMemory schema
    let keys = [| ""; "\000"; "x"; "x\000"; "xy"; "日本語" |]
    do! commit db (fun tx ->
        for key in keys do
            Assert.True(tx.Add(bag,row key "b"))
            Assert.True(tx.Add(bag,row key "a"))
            Assert.False(tx.Add(bag,row key "b"))
        for key in keys do equal [|row key "a";row key "b"|] (tx.GetAll(bag,key))
        equal 2 (tx.DeleteAll(bag,"x"))
        equal 0 (tx.DeleteAll(bag,"x"))
        equal 2 (tx.GetAll(bag,"x\000")).Length
        Assert.True(tx.DeleteObject(bag,row "xy" "a"))
        Assert.False(tx.DeleteObject(bag,row "xy" "a"))
        let data = [|255uy;255uy|]
        Assert.True(tx.Add(bytes,data))
        data[0] <- 0uy
        Assert.True(tx.Add(bytes,[||]))
        equal [|[||];[|255uy;255uy|]|] (tx.GetAll(bytes,"")))
    equal 9 db.Status.TableRows["members"]
    equal (Ok [|row "xy" "b"|]) (db.Read(fun v -> v.GetAll(bag,"xy")))
    equal (Ok 4) (db.Read(fun v -> (v.Find(users,"a")).Length))
    use cursor = db.OpenCursor(bag.Rows,KeyRange.all) |> require
    equal 9 (cursor.ReadPage 10 |> require).Items.Length
}

[<Fact>]
let ``random edits and partial rollback agree with a set of complete rows and both indexes`` () = task {
    let schema, bag, users = define Memory
    use db = Db.openMemory schema
    let rng = Random 1101
    let mutable model = Set.empty<Member>
    let edit (tx: ITransaction) (before: Set<Member>) =
        let r = row (string (rng.Next 5)) (string (rng.Next 8))
        match rng.Next 5 with
        | 0 ->
            let next = before |> Set.filter (fun x -> x.Group <> r.Group)
            equal (before.Count - next.Count) (tx.DeleteAll(bag,r.Group))
            next
        | 1 ->
            equal (before.Contains r) (tx.DeleteObject(bag,r))
            before.Remove r
        | _ ->
            equal (not (before.Contains r)) (tx.Add(bag,r))
            before.Add r
    for _ in 1..120 do
        do! commit db (fun tx ->
            model <- edit tx model
            let result = tx.Savepoint(fun child ->
                let next = edit child model |> edit child
                if rng.Next 2 = 0 then Ok next else Error ())
            model <- Result.defaultValue model result)
        db.Read(fun v ->
            equal model (v.Scan bag.Rows |> Set.ofArray)
            for n in 0..4 do
                equal (model |> Set.filter (fun x -> x.Group = string n)) (v.GetAll(bag,string n) |> Set.ofArray)
            for n in 0..7 do
                equal (model |> Set.filter (fun x -> x.User = string n)) (v.Find(users,string n) |> Set.ofArray))
        |> require
}

[<Fact>]
let ``savepoints merge only successful changes into one WAL frame and one notification`` () = task {
    use dir = new TempDb()
    let schema, bag, users = define Durable
    let outbox = schema.DefineOutbox("events",1,Codec.string)
    let! db = Db.openAsync schema dir.Path
    use sub = db.Subscribe bag.Rows |> require
    let pending = sub.ReadAsync()
    use ready = new ManualResetEventSlim()
    use resume = new ManualResetEventSlim()
    let writing = commit db (fun tx ->
        Assert.True(tx.Add(bag,a))
        let reverted = tx.Savepoint(fun child ->
            child.DeleteAll(bag,"team") |> ignore
            let nested = child.Savepoint(fun inner ->
                inner.Add(bag,c) |> ignore
                outbox.Enqueue(inner,"reverted") |> ignore
                Ok 7 : Result<int,unit>)
            equal (Ok 7) nested
            equal [|c|] (child.Find(users,"a"))
            Error "skip" : Result<unit,_>)
        equal (Error "skip") reverted
        equal [|a|] (tx.Find(users,"a"))
        let ok = tx.Savepoint(fun child ->
            child.Add(bag,b) |> ignore
            outbox.Enqueue(child,"kept") |> ignore
            Ok "done" : Result<string,unit>)
        equal (Ok "done") ok
        equal [|a;b|] (tx.GetAll(bag,"team"))
        ready.Set()
        Assert.True(resume.Wait(TimeSpan.FromSeconds 10.)))
    try
        Assert.True(ready.Wait(TimeSpan.FromSeconds 10.))
        Assert.False pending.IsCompleted
        equal (Ok [||]) (db.Read(fun v -> v.GetAll(bag,"team")))
        equal 0L db.Status.Durability.Value.Sequence
    finally resume.Set()
    do! writing
    let! result = pending.WaitAsync(TimeSpan.FromSeconds 5.)
    equal [|RowChange.Upsert(("team",a),a);RowChange.Upsert(("team",b),b)|] (require result).Changes
    do! commit db (fun tx -> Assert.False(tx.Add(bag,a)); Assert.False(tx.DeleteObject(bag,c)))
    equal 1L db.Status.Durability.Value.Sequence
    let! checkpoint = db.CheckpointAsync()
    require checkpoint
    do! commit db (fun tx ->
        tx.Savepoint(fun child ->
            child.DeleteObject(bag,a) |> ignore
            child.Add(bag,c) |> ignore
            Ok () : Result<unit,unit>) |> require)
    let! delta = sub.ReadAsync()
    equal (set [RowChange.Delete("team",a); RowChange.Upsert(("other",c),c)]) ((require delta).Changes |> Set.ofArray)
    do! db.DisposeAsync()
    use! restarted = Db.openAsync schema dir.Path
    equal (Ok ([|b|],[|c|],[|c|],[|b|])) (restarted.Read(fun v ->
        v.GetAll(bag,"team"),v.GetAll(bag,"other"),v.Find(users,"a"),v.Find(users,"b")))
    equal (Ok [|1L,"kept"|]) (restarted.Read(fun v -> outbox.Pending(v,10) |> Array.map (fun m -> m.Position,m.Payload)))
}

[<Fact>]
let ``outer rejection and caught child operation failures cannot commit partial writes`` () = task {
    let schema, bag, _ = define Memory
    let _, foreign, _ = define Memory
    use db = Db.openMemory schema
    let mutable escaped = None
    let! rejected = db.Transact(fun tx ->
        tx.Savepoint(fun child ->
            escaped <- Some child
            child.Add(bag,a) |> ignore
            Ok () : Result<unit,unit>) |> require
        Assert.Throws<InvalidOperationException>(fun () -> escaped.Value.GetAll(bag,"team") |> ignore) |> ignore
        Error "cancel" : Result<unit,_>)
    equal (Error (Aborted "cancel")) rejected
    let! failed = db.Transact(fun tx ->
        tx.Add(bag,b) |> ignore
        try
            tx.Savepoint(fun child ->
                try child.Add(foreign,c) |> ignore with _ -> ()
                Error "ignored" : Result<unit,_>) |> ignore
        with _ -> ()
        Ok () : Result<unit,unit>)
    equal (Error (Failed InvalidTable)) failed
    let! recursive = db.Transact(fun tx ->
        tx.Savepoint(fun child ->
            child.Add(bag,c) |> ignore
            try tx.Add(bag,a) |> ignore with _ -> ()
            Ok () : Result<unit,unit>))
    match recursive with
    | Error (Failed (InvalidUsage _)) -> ()
    | r -> failwithf "%A" r
    equal (Ok [||]) (db.Read(fun v -> v.Scan bag.Rows))
}

[<Fact>]
let ``unique bag constraints apply at the outer boundary and revert with child changes`` () = task {
    let schema, bag, _ = define Memory
    schema.DefineUniqueIndex(bag.Rows,"one-team",(fun r -> r.User),Codec.string,1) |> ignore
    use db = Db.openMemory schema
    do! commit db (fun tx -> tx.Add(bag,a) |> ignore)
    let! violation = db.Transact(fun tx ->
        tx.Savepoint(fun child -> child.Add(bag,c) |> ignore; Ok () : Result<unit,unit>))
    equal (Error (Failed (UniqueViolation("members","one-team")))) violation
    do! commit db (fun tx ->
        let skip = tx.Savepoint(fun child -> child.Add(bag,c) |> ignore; Error () : Result<unit,unit>)
        equal (Error ()) skip
        equal [|a|] (tx.Scan bag.Rows)
        tx.Savepoint(fun child -> child.Add(bag,c) |> ignore; Ok () : Result<unit,unit>) |> require
        Assert.True(tx.DeleteObject(bag,a)))
    equal (Ok [|c|]) (db.Read(fun v -> v.Scan bag.Rows))
}

type Counter = { Id: string; Count: int64 }

let private counter n = { Id = "x"; Count = n }
let private counterTable (schema: Schema) storage =
    schema.DefineSet("counter", storage, 1, (fun r -> r.Id), Codec.string, Codec.json<Counter>)
let private add (tx: ITransaction) table delta =
    tx.Increment(table, "x", delta, (fun r -> r.Count), (fun r n -> { r with Count = n }))

[<Fact>]
let ``conditional insert has one winner and concurrent increments do not lose updates`` () = task {
    let schema = Schema()
    let table = counterTable schema Memory
    let index = schema.DefineIndex(table, "count", (fun r -> r.Count), Codec.orderedInt64)
    use db = Db.openMemory schema
    do! commit db (fun tx -> equal None (add tx table 1L))
    let insert () = db.Transact(fun tx ->
        let inserted = tx.UpdateIf(table,"x",Option.isNone,fun _ -> Some (counter 0L))
        Ok inserted : Result<bool,unit>)
    let! results = Array.init 50 (fun _ -> insert ()) |> Task.WhenAll
    equal 1 (results |> Array.map require |> Array.filter id |> Array.length)
    let! updated =
        Array.init 100 (fun _ -> db.Transact(fun tx -> Ok (add tx table 1L) : Result<_,unit>))
        |> Task.WhenAll
    equal [|1L..100L|] (updated |> Array.map (require >> Option.get) |> Array.sort)
    do! commit db (fun tx ->
        Assert.False(tx.UpdateIf(table,"x",Option.isNone,fun _ -> failwith "must skip"))
        let skip = tx.Savepoint(fun child -> add child table 1L |> ignore; Error () : Result<unit,unit>)
        equal (Error ()) skip
        equal [|counter 100L|] (tx.Find(index,100L))
        equal (Some 99L) (add tx table -1L)
        Assert.True(tx.UpdateIf(table,"x",Option.exists (fun r -> r.Count = 99L),fun _ -> None)))
    equal (Ok [||]) (db.Read(fun v -> v.Scan table))
}

[<Fact>]
let ``overflow or attempted key change fails even when the exception is caught`` () = task {
    let schema = Schema()
    let table = counterTable schema Memory
    use db = Db.openMemory schema
    let! overflow = db.Transact(fun tx ->
        tx.Put(table,counter Int64.MaxValue)
        try add tx table 1L |> ignore with _ -> ()
        Ok () : Result<unit,unit>)
    match overflow with
    | Error (Failed (CallbackFailed (:? OverflowException))) -> ()
    | r -> failwithf "%A" r
    let! mismatch = db.Transact(fun tx ->
        try tx.UpdateIf(table,"x",Option.isNone,fun _ -> Some { Id = "y"; Count = 1L }) |> ignore
        with _ -> ()
        Ok () : Result<unit,unit>)
    match mismatch with
    | Error (Failed (InvalidUsage _)) -> ()
    | r -> failwithf "%A" r
    equal (Ok [||]) (db.Read(fun v -> v.Scan table))
}

type private Workspace() =
    let root = Directory.CreateTempSubdirectory("squid-bag-")
    member _.Path name = Path.Combine(root.FullName, name)
    interface IDisposable with
        member _.Dispose() =
            if root.Parent.FullName = DirectoryInfo(Path.GetTempPath()).FullName.TrimEnd(Path.DirectorySeparatorChar)
               && root.Name.StartsWith("squid-bag-") then root.Delete(true)

[<Fact>]
let ``table kind distinguishes an otherwise identical set and migration preserves bag indexes`` () = task {
    use work = new Workspace()
    let old = Schema()
    let items = old.DefineSet("members", Durable, 1, (fun r -> r.Group,r),
                              Codec.pair Codec.string Codec.json<Member>, Codec.json<Member>)
    old.DefineIndex(items,"user",(fun r -> r.User),Codec.string,1) |> ignore
    let schema,bag,users = define Durable
    let commands = { Command = Codec.int32; Reply = Codec.int32; Handle = fun _ n -> Ok n }
    equal (UpgradeCompatibility.StopAll ["tables"])
        (Cluster.compareContracts (Cluster.contract old commands) (Cluster.contract schema commands))
    let! db = Db.openAsync old (work.Path "source")
    do! commit db (fun tx -> for item in [a;b;c] do tx.Put(items,item))
    let! saved = db.BackupAsync(work.Path "saved")
    require saved |> ignore
    do! db.DisposeAsync()
    let! _ = Assert.ThrowsAsync<InvalidDataException>(Func<Task>(fun () -> Db.openAsync schema (work.Path "source")))
    let! missing = MigrationPlan(old,schema,"no-rule").ValidateAsync(work.Path "saved")
    equal (Error [MigrationIssue.MissingRule "members"]) missing
    let plan = MigrationPlan(old,schema,"bag-v1")
    plan.Transform(items,bag.Rows,id)
    let! migrated = plan.MigrateAsync(work.Path "saved",work.Path "work",work.Path "bag")
    require migrated |> ignore
    let! _ = Db.restoreAsync schema (work.Path "bag") (work.Path "restored")
    use! restored = Db.openAsync schema (work.Path "restored")
    equal (Ok [|a;b|]) (restored.Read(fun v -> v.GetAll(bag,"team")))
    equal (Ok (set [a;c])) (restored.Read(fun v -> v.Find(users,"a") |> Set.ofArray))
    let target = Schema()
    let unique = target.DefineSet("single",Durable,1,(fun r -> r.Group),Codec.string,Codec.json<Member>)
    let collapse = MigrationPlan(schema,target,"collapse")
    collapse.Transform(bag.Rows,unique,id)
    let! conflict = collapse.ValidateAsync(work.Path "bag")
    match conflict with
    | Error [MigrationIssue.DuplicateKey("single",_)] -> ()
    | result -> failwithf "Expected duplicate key, got %A" result
}

[<Fact>]
let ``bag identity requires stable canonical bytes and invalid rows poison savepoints`` () = task {
    let schema = Schema()
    let codec = { Codec.string with Decode = Codec.string.Decode >> Result.map (fun s -> s.ToLowerInvariant()) }
    let bag = schema.DefineBag("bad",Memory,1,(fun _ -> 1),Codec.int32,codec)
    use db = Db.openMemory schema
    let! result = db.Transact(fun tx ->
        tx.Add(bag,"good") |> ignore
        try
            tx.Savepoint(fun child ->
                child.Add(bag,"UPPER") |> ignore
                Ok () : Result<unit,unit>) |> ignore
        with _ -> ()
        Ok () : Result<unit,unit>)
    match result with
    | Error (Failed (CodecError _)) -> ()
    | r -> failwithf "%A" r
    equal (Ok [||]) (db.Read(fun v -> v.GetAll(bag,1)))
}

[<Fact>]
let ``replicated savepoints and counter updates survive replay restart and request retries`` () = task {
    use work = new Workspace()
    let schema,bag,users = define Durable
    let counts = counterTable schema Durable
    let commands =
        { Command = Codec.int32; Reply = Codec.orderedInt64
          Handle = fun tx n ->
            tx.UpdateIf(counts,"x",Option.isNone,fun _ -> Some (counter 0L)) |> ignore
            let skipped = tx.Savepoint(fun child ->
                child.Add(bag,c) |> ignore
                add child counts 100L |> ignore
                Error "skip" : Result<unit,string>)
            equal (Error "skip") skipped
            let result = tx.Savepoint(fun child ->
                if n = 0 then child.DeleteObject(bag,a) |> ignore
                else child.Add(bag, if n = 1 then a else b) |> ignore
                Ok (add child counts 1L |> Option.get) : Result<int64,string>)
            if n < 0 then Error "reject" else result }
    let id = Guid.NewGuid()
    let peers = ClusterTests.endpoints () |> List.ofArray
    let start i =
        let options = Cluster.options id (work.Path (string i)) peers[i] peers
        ClusterTests.startReplica { options with SnapshotEvery = 2 } schema commands
    let request = Guid.NewGuid()
    do! ClusterTests.withReplicas start (fun node _ -> task {
        let! first = node.ExecuteAsync(request,1)
        equal (Ok 1L) first
        let! rejected = node.ExecuteAsync(Guid.NewGuid(),-1)
        equal (Error (Rejected "reject")) rejected
        let! second = node.ExecuteAsync(Guid.NewGuid(),2)
        equal (Ok 2L) second
        let! removed = node.ExecuteAsync(Guid.NewGuid(),0)
        equal (Ok 3L) removed
    })
    do! ClusterTests.withReplicas start (fun node _ -> task {
        let! retry = node.ExecuteAsync(request,1)
        equal (Ok 1L) retry
        let! observed = node.ReadAsync(fun v ->
            v.GetAll(bag,"team"),v.GetAll(bag,"other"),v.Find(users,"a"),v.Find(users,"b"),v.TryGet(counts,"x"))
        equal (Ok ([|b|],[||],[||],[|b|],Some (counter 3L))) observed
    })
}
