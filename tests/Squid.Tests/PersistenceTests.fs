module Squid.Tests.PersistenceTests

open System
open System.Diagnostics
open System.IO
open System.Reflection
open System.Threading
open System.Threading.Tasks
open Xunit
open Squid

type internal TempDb() =
    let dir = Directory.CreateTempSubdirectory("squid-tests-")
    member _.Path = dir.FullName
    member _.File pattern = (dir.GetFiles pattern |> Array.exactlyOne).FullName
    interface IDisposable with
        member _.Dispose() =
            for file in dir.GetFiles() do file.Delete()
            dir.Delete()

let private equal expected actual =
    if expected <> actual then failwithf "Expected %A, got %A" expected actual

let tables () =
    let schema = Schema()
    let numbers = schema.DefineSet("numbers", Durable, 1, id, Codec.int32, Codec.int32)
    let labels = schema.DefineSet("名前", Durable, 1, id, Codec.string, Codec.string)
    let cache = schema.DefineSet("cache", Memory, 1, id, Codec.int32, Codec.int32)
    schema, numbers, labels, cache

let commit (db: IDatabase) action = task {
    let! result = db.Transact(fun tx -> action tx; Ok () : Result<unit, unit>)
    equal (Ok ()) result
}

let private checkpoint (db: IDatabase) = task {
    let! result = db.CheckpointAsync()
    equal (Ok ()) result
}

let private refuses<'T when 'T :> exn> schema path = task {
    let! _ = Assert.ThrowsAsync<'T>(Func<Task>(fun () ->
        (task {
            use! _db = Db.openAsync schema path
            ()
        } :> Task)))
    return ()
}

[<Fact>]
let ``WAL replays atomic durable transactions but never memory or aborted changes`` () = task {
    use dir = new TempDb()
    let schema, numbers, labels, cache = tables ()
    let! db = Db.openAsync schema dir.Path
    do! commit db (fun tx -> tx.Put(cache, 5))
    do! commit db (fun tx ->
        equal (Some 5) (tx.TryGet(cache, 5))
        tx.Put(numbers, 3)
        tx.Put(labels, "りんご"))
    let! mixed = db.Transact(fun tx ->
        tx.Delete(numbers, 3)
        tx.Put(cache, 6)
        Ok () : Result<unit, unit>)
    equal (Error (Failed MixedStorage)) mixed
    equal (Ok None) (db.Read(fun v -> v.TryGet(cache, 6)))
    let! aborted = db.Transact(fun tx -> tx.Delete(labels, "りんご"); Error 1 : Result<unit, _>)
    equal (Error (Aborted 1)) aborted
    do! db.DisposeAsync()
    let schema, numbers, labels, cache = tables ()
    use! reopened = Db.openAsync schema dir.Path
    equal (Ok (Some 3, Some "りんご", None))
        (reopened.Read(fun v -> v.TryGet(numbers, 3), v.TryGet(labels, "りんご"), v.TryGet(cache, 5)))
}

[<Fact>]
let ``checkpoint rotates the WAL and recovery applies subsequent updates and deletes`` () = task {
    use dir = new TempDb()
    let schema, numbers, labels, cache = tables ()
    let! db = Db.openAsync schema dir.Path
    let old = dir.File "*.wal"
    let headerSize = FileInfo(old).Length
    do! commit db (fun tx -> tx.Put(cache, 1))
    do! commit db (fun tx -> tx.Put(numbers, 1); tx.Put(labels, "a"))
    do! checkpoint db
    Assert.False(File.Exists old)
    equal headerSize (FileInfo(dir.File "*.wal").Length)
    do! commit db (fun tx -> tx.Delete(numbers, 1); tx.Put(numbers, 2))
    do! db.DisposeAsync()
    let verify () = task {
        use! reopened = Db.openAsync schema dir.Path
        equal (Ok (None, Some 2, Some "a", None)) (reopened.Read(fun v ->
            v.TryGet(numbers, 1), v.TryGet(numbers, 2), v.TryGet(labels, "a"), v.TryGet(cache, 1)))
        do! checkpoint reopened
    }
    do! verify ()
    do! verify ()
}

[<Fact>]
let ``queued checkpoint separates two durable writes without blocking snapshot readers`` () = task {
    use dir = new TempDb()
    let schema, numbers, _, _ = tables ()
    use paused = new ManualResetEventSlim()
    use resume = new ManualResetEventSlim()
    let observe = function
        | BeforeSwitch ->
            paused.Set()
            if not (resume.Wait(TimeSpan.FromSeconds 10.)) then failwith "Checkpoint timeout."
        | _ -> ()
    let! db = Db.openWith observe 4 schema dir.Path
    let first = commit db (fun tx -> tx.Put(numbers, 3))
    let rotating = checkpoint db
    Assert.True(paused.Wait(TimeSpan.FromSeconds 10.))
    let second = commit db (fun tx -> tx.Put(numbers, 4))
    let read (v: IReadView) = v.TryGet(numbers, 3), v.TryGet(numbers, 4)
    let during = db.Read read
    resume.Set()
    do! first
    do! rotating
    do! second
    do! db.DisposeAsync()
    equal (Ok (Some 3, None)) during
    use! reopened = Db.openAsync schema dir.Path
    equal (Ok (Some 3, Some 4)) (reopened.Read read)
}

[<Fact>]
let ``random batches match the model across repeated checkpoint and restart cycles`` () = task {
    use dir = new TempDb()
    let schema = Schema()
    let rows = schema.DefineSet("rows", Durable, 1, fst, Codec.int32, Codec.json<int * string>)
    let random = Random 128
    let mutable expected = Map.empty
    let verify (db: IDatabase) =
        let actual = db.Read(fun v -> [0..15] |> List.choose (fun key -> v.TryGet(rows, key)) |> Map.ofList)
        equal (Ok expected) actual
    for _ in 1..4 do
        use! db = Db.openAsync schema dir.Path
        verify db
        for batch in 1..10 do
            let mutable next = expected
            let! result = db.Transact(fun tx ->
                for _ in 1..6 do
                    let key = random.Next 16
                    if random.Next(3) = 0 then
                        tx.Delete(rows, key)
                        next <- Map.remove key next
                    else
                        let value = String('x', random.Next(5000))
                        tx.Put(rows, (key, value))
                        next <- Map.add key value next
                if batch % 4 = 0 then Error () else Ok ())
            if batch % 4 = 0 then equal (Error (Aborted ())) result
            else
                equal (Ok ()) result
                expected <- next
            if batch = 6 then do! checkpoint db
    use! finalDb = Db.openAsync schema dir.Path
    verify finalDb
}

[<Fact>]
let ``every incomplete prefix of the last frame rolls back both tables and repairs the tail`` () = task {
    use dir = new TempDb()
    let schema, numbers, labels, _ = tables ()
    let! db = Db.openAsync schema dir.Path
    let path = dir.File "*.wal"
    do! commit db (fun tx -> tx.Put(numbers, 7))
    let boundary = int (FileInfo(path).Length)
    do! commit db (fun tx -> tx.Delete(numbers, 7); tx.Put(labels, "test"))
    do! db.DisposeAsync()
    let complete = File.ReadAllBytes path
    Assert.True(complete.Length > boundary)
    for length in boundary .. complete.Length - 1 do
        File.WriteAllBytes(path, complete[..length-1])
        use! reopened = Db.openAsync schema dir.Path
        equal (Ok (Some 7, None)) (reopened.Read(fun v -> v.TryGet(numbers, 7), v.TryGet(labels, "test")))
        equal (int64 boundary) (FileInfo(path).Length)
        if length = complete.Length - 1 then
            do! commit reopened (fun tx -> tx.Put(labels, "new"))
    use! repaired = Db.openAsync schema dir.Path
    equal (Ok (Some "new")) (repaired.Read(fun v -> v.TryGet(labels, "new")))
}

[<Fact>]
let ``corrupt frames and missing sequences fail closed without modifying the WAL`` () = task {
    use dir = new TempDb()
    let schema, numbers, _, _ = tables ()
    let! db = Db.openAsync schema dir.Path
    let path = dir.File "*.wal"
    let start = int (FileInfo(path).Length)
    do! commit db (fun tx -> tx.Put(numbers, 1))
    let middle = int (FileInfo(path).Length)
    do! commit db (fun tx -> tx.Put(numbers, 2))
    do! db.DisposeAsync()
    let bytes = File.ReadAllBytes path
    let damage index =
        let copy = Array.copy bytes
        copy[index] <- copy[index] ^^^ 1uy
        copy
    for corrupt in [ damage start; damage (start + 12); damage (middle - 33)
                     damage (bytes.Length - 1); Array.append bytes[..start-1] bytes[middle..] ] do
        File.WriteAllBytes(path, corrupt)
        do! refuses<InvalidDataException> schema dir.Path
        equal corrupt (File.ReadAllBytes path)
}

[<Theory>]
[<InlineData("*.snapshot")>]
[<InlineData("squid.manifest")>]
[<InlineData("*.wal")>]
let ``damaged and missing generation files never initialize an empty database`` pattern = task {
    use dir = new TempDb()
    let schema, numbers, _, _ = tables ()
    let! db = Db.openAsync schema dir.Path
    do! commit db (fun tx -> tx.Put(numbers, 3))
    do! checkpoint db
    do! db.DisposeAsync()
    let path = dir.File pattern
    let bytes = File.ReadAllBytes path
    bytes[0] <- bytes[0] ^^^ 1uy
    File.WriteAllBytes(path, bytes)
    do! refuses<InvalidDataException> schema dir.Path
    File.Delete(path)
    if pattern = "squid.manifest" then do! refuses<InvalidDataException> schema dir.Path
    else do! refuses<FileNotFoundException> schema dir.Path
}

[<Fact>]
let ``directory lease is exclusive and schema must match independently of declaration order`` () = task {
    use dir = new TempDb()
    let make version storage format =
        let schema = Schema()
        schema.DefineSet("rows", storage, version, id, Codec.int32, { Codec.int32 with FormatId = format }) |> ignore
        schema.DefineSet("more", Memory, 1, id, Codec.int32, Codec.int32) |> ignore
        schema
    let schema = make 1 Durable "v1"
    let! db = Db.openAsync schema dir.Path
    do! refuses<IOException> schema dir.Path
    do! db.DisposeAsync()
    for changed in [ make 2 Durable "v1"; make 1 Memory "v1"; make 1 Durable "v2"; Schema() ] do
        do! refuses<InvalidDataException> changed dir.Path
    let reordered = Schema()
    reordered.DefineSet("more", Memory, 1, id, Codec.int32, Codec.int32) |> ignore
    reordered.DefineSet("rows", Durable, 1, id, Codec.int32, { Codec.int32 with FormatId = "v1" }) |> ignore
    use! reopened = Db.openAsync reordered dir.Path
    equal (Ok 1) (reopened.Read(fun _ -> 1))
}

[<Fact>]
let ``I-O failure after append returns unknown and stops queued writes`` () = task {
    use dir = new TempDb()
    let schema, numbers, _, _ = tables ()
    use started = new ManualResetEventSlim()
    use resume = new ManualResetEventSlim()
    let fail = function
        | AfterFlush ->
            started.Set()
            resume.Wait(TimeSpan.FromSeconds 10.) |> ignore
            raise (IOException "lost response")
        | _ -> ()
    let! db = Db.openWith fail 10 schema dir.Path
    let insert n = db.Transact(fun tx -> tx.Put(numbers, n); Ok () : Result<unit, unit>)
    let first = insert 1
    Assert.True(started.Wait(TimeSpan.FromSeconds 10.))
    let pending = insert 2
    let before = db.Read(fun v -> v.TryGet(numbers, 1))
    resume.Set()
    let! result = first
    let! rejected = pending
    equal (Ok None) before
    equal (Error CommitUnknown) result
    equal (Error (Failed (StorageError "lost response"))) rejected
    equal (Error Closed) (db.Read id)
    do! db.DisposeAsync()
    use! recovered = Db.openAsync schema dir.Path
    equal (Ok (Some 1, None)) (recovered.Read(fun v -> v.TryGet(numbers, 1), v.TryGet(numbers, 2)))
}

[<Theory>]
[<InlineData("AfterFlush")>]
[<InlineData("BeforeSwitch")>]
[<InlineData("AfterSwitch")>]
[<InlineData("AutoBeforeSwitch")>]
[<InlineData("AutoAfterSwitch")>]
let ``abrupt process exit around flush and manifest switch preserves committed data`` (point: string) = task {
    use dir = new TempDb()
    let info = ProcessStartInfo("dotnet", UseShellExecute = false, CreateNoWindow = true)
    for arg in [ Assembly.GetExecutingAssembly().Location; point; dir.Path ] do info.ArgumentList.Add arg
    use child = Process.Start info
    do! child.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds 30.)
    equal 42 child.ExitCode
    let schema, numbers, labels, _ = tables ()
    use! db = Db.openAsync schema dir.Path
    equal (Ok (Some 9, Some "saved")) (db.Read(fun v -> v.TryGet(numbers, 9), v.TryGet(labels, "saved")))
    if point.StartsWith "Auto" then
        equal (Ok [|7; 8; 9|]) (db.Read(fun v -> v.Scan numbers |> Array.sort))
    do! commit db (fun tx -> tx.Put(numbers, 10))
}
