# Squid

F# / .NET 10 で使う組み込み型DBです。型付きテーブルと、複数テーブルにまたがるトランザクションを提供します。全行をメモリに置き、テーブルごとに再起動後も残す `Durable` と、起動時に空になる `Memory` を選べます。

複数ノードを使う場合は、[Squid.Cluster](src/Squid.Cluster/Squid.Cluster.fsproj) で3台または5台でRaftクラスタを起動できます。稼働中の[ノード交換と構成変更](docs/membership.md)にも対応します。[クラスタの起動手順](docs/cluster.md)では、HTTPで在庫を予約し、リーダー交代後に同じ要求を再送します。

[Mnesiaとの機能比較とPhase 5〜15の実装状況](docs/roadmap.md) · [Phase 14〜21の開発計画と完了条件](docs/roadmap-14.md)

## 動かし方

.NET 10 SDK を使い、プロジェクトのルートで実行します。

```powershell
dotnet test squid.slnx -m:1
dotnet fsi samples/Reservation.fsx
dotnet fsi samples/Durable.fsx
dotnet fsi samples/Indexes.fsx
dotnet fsi samples/Queries.fsx
dotnet fsi samples/Changes.fsx
dotnet fsi samples/Bag.fsx
```

クラスタ障害試験は `dotnet run --project tools/Squid.Drill -c Release -- --local` で実行できます。試験専用の一時DBと証明書を使い、リーダー停止、分断、証明書更新、交換中の過半数喪失、全台再起動を検証します。[CI・障害試験の手順と測定結果](docs/drill.md)に、記録の検査と別ホストでの実行方法をまとめています。

[予約のサンプル](samples/Reservation.fsx) は、在庫1個から予約を登録します。同じ予約IDでの再送は最初の結果を返し、別IDでの予約は `Error (Aborted OutOfStock)` になります。最後の在庫は0個です。

[永続化サンプル](samples/Durable.fsx) は `.squid-sample` に実行回数を保存します。更新後にDBを閉じ、開き直してログから値を復元し、チェックポイントを作成します。同じディレクトリで再実行すると、前回の値に1が加算されます。

## 基本操作

アプリケーションから [Squid.fsproj](src/Squid/Squid.fsproj) を参照し、テーブルの主キーを取り出す関数と、キー・行のコーデックを指定します。

```fsharp
open Squid

type Stock = { Sku: string; Available: int }

let schema = Schema()
let stocks =
    schema.DefineSet("stocks", Memory, 1, (fun s -> s.Sku), Codec.string, Codec.json<Stock>)

let example (db: IDatabase) = task {
    let! result = db.Transact(fun tx ->
        tx.Put(stocks, { Sku = "apple"; Available = 1 })
        Ok () : Result<unit, unit>)
    match result with
    | Ok () -> printfn "%A" (db.Read(fun v -> v.TryGet(stocks, "apple")))
    | Error error -> printfn "%A" error
}

let db = Db.openMemory schema
try
    (example db).GetAwaiter().GetResult()
finally
    db.DisposeAsync().AsTask().GetAwaiter().GetResult()
```

- `Db.openMemory` はスキーマを凍結し、空のDBを開きます。同じスキーマから開いた複数のDBはデータを共有しません。`Durable` を含む場合は `Db.openAsync` で保存先を指定します。
- `Read` 内のすべての検索は同一時点の確定済みデータを参照します。`TryGet` は該当行がないときに `None` を返します。
- `Transact` 内では `Put` で追加・置換、`Delete` で削除します。自分の更新は即座に再読できます。`Ok` で一括確定し、`Error e` は全件破棄して `Error (Aborted e)` を返します。DB操作の失敗や例外は `Error (Failed ...)` になります。
- コールバックは短い同期処理に限定してください。入れ子のDB呼び出し、別スレッドからの操作、終了後のビュー利用は拒否されます。コーデックは複数の読み手が同時に使うため、スレッドセーフなものを指定してください。キーの同一性は符号化後のバイト列で決まります。
- 更新は1件ずつ実行します。待ち行列の上限は既定で1,024件です。`Db.openMemoryWithCapacity 128 schema` のように変更できます。満杯のときはコールバックを実行せず `Error (Failed Busy)` を返します。
- `DisposeAsync` は新規受付を止め、受理済みの読み取りと更新を待ちます。上の例ではスクリプトの終了前に完了を待ちます。.NET 10 のF#プロジェクトでは `task` 内で `use db = Db.openMemory schema` と書けます。

## 複数行テーブルとセーブポイント

同じキーに複数の行を持たせるには `schema.DefineBag` を使います。たとえば、チーム名からメンバー全員を取得できます。

- `tx.Add(members, row)` で行を追加します。キーと行の符号化結果が同じなら重複登録を防ぎます。`view.GetAll(members, team)` でそのチームの全行を取得できます。
- `tx.DeleteObject(members, row)` は1行、`tx.DeleteAll(members, team)` は同じチームの全行を削除します。索引、走査、カーソル、変更通知には `members.Rows` を渡します。
- `tx.Savepoint(fun part -> ...)` の中で `Error` を返すと、その範囲の更新を取り消して外側を続行できます。DB操作の失敗は全体を中止します。
- `tx.UpdateIf` で条件付き更新、`tx.Increment` でカウンターの加減算を行えます。通常のトランザクションとクラスタのコマンドの両方で使えます。

[実行サンプル](samples/Bag.fsx)は定員2人のチームへの参加申し込みを一括処理します。[操作と保存形式の説明](docs/bag.md)に、取り消しの範囲、同一行の判定、既存データの移行方法をまとめました。

## 二次索引と全件走査

同じ値に複数の行が対応する場合は、DBを開く前に `DefineIndex` で等価検索用の索引を登録します。例えば上の `stocks` に対して、在庫数が0の商品をまとめて取得できます。

```fsharp
let byAvailable = schema.DefineIndex(stocks, "available", (fun s -> s.Available), Codec.int32)

let soldOut (db: IDatabase) =
    db.Read(fun view -> view.Find(byAvailable, 0))

let lowStock (db: IDatabase) =
    db.Read(fun view -> view.Scan stocks |> Array.filter (fun s -> s.Available < 5))
```

- `Find` は値が一致する行、`Scan` は全行を配列で返します。該当なしは空配列です。符号化した主キーの短い順、同じ長さではバイト列の辞書順になります。
- `Transact` 内でも使えます。[検索サンプル](samples/Indexes.fsx)では、商品を別のカテゴリに移した直後に索引を検索し、確定後に全件走査と照合します。
- 索引名はテーブル内で一意にします。索引値の抽出関数とコーデックは、同じ入力に対して常に同じバイト列を返すようにしてください。索引作成に失敗した更新は `Failed (CodecError ...)` で破棄されます。
- 永続DBでは起動時に復旧済みの行から索引を再構築します。版を指定しない索引は次回起動時に追加・変更・削除できます。版付き索引や一意制約の変更には[移行](docs/migration.md)が必要です。

## 範囲検索と分割読み取り、一意制約

[実行サンプル](samples/Queries.fsx)では、部門と価格の複合索引を使って価格帯を絞り、途中で商品価格が変わっても同じ時点の結果をページ単位で読み取ります。

- `Scan(table, limit)`、`Choose`、`Fold` で件数制限、絞り込みと射影、集計ができます。
- `Range` は主キー、`FindRange` は二次索引のバイト列の辞書順で検索します。整数の大小順には `Codec.orderedInt32` または `Codec.orderedInt64`、複合キーには `Codec.pair` を使います。従来の `Codec.int32` の保存形式は維持しています。
- `OpenCursor` と `OpenIndexCursor` は確定済みの版を保持します。既定で同時64件、開始から1分です。`DefineUniqueIndex` で一意制約を設定すると、確定時に重複が残る更新をログへの記録前に中止します。

[検索APIと制約の使い方](docs/queries.md)に、境界の指定、カーソルの解放、クラスタでの動作、既存データへの適用方法をまとめています。

## 変更通知と外部連携

画面更新には `db.Subscribe(table)` または `node.Subscribe(table)` を使います。`ReadAsync()` で確定済みの変更を1バッチずつ受け取ります。購読ごとに既定で64バッチを保持し、遅れた場合は古いものから破棄します。`ResyncRequired` が真なら最新状態を読み直してください。

停止中の送信予定も残したいときは `schema.DefineOutbox("orders-created", 1, Codec.int32)` で永続テーブルを定義し、業務更新と同じトランザクションで `events.Enqueue(tx, orderId)` を呼びます。アプリが `DispatchAsync` で配信し、受信側では `EventId` を使って二重処理を防ぎます。

[実行サンプル](samples/Changes.fsx)は受信先で確定した直後に応答が失われた場合の再送を実演します。[使い方と配信の保証](docs/changes.md)にクラスタでの確認コマンド、バックアップ復元時の注意点、イベント形式の移行をまとめました。

## 永続DBの運用

以下は .NET 10 のF#プロジェクトで上の `Stock` 型を使う例です。F# Interactive では [Durable.fsx](samples/Durable.fsx) を参照してください。

```fsharp
let persistent = Schema()
let inventory =
    persistent.DefineSet("stocks", Durable, 1, (fun (s: Stock) -> s.Sku), Codec.string, Codec.json<Stock>)

let saveStock directory (row: Stock) = task {
    use! db = Db.openAsync persistent directory
    return! db.Transact(fun tx ->
        tx.Put(inventory, row)
        Ok () : Result<unit, unit>)
}
```

実際のアプリケーションでは起動時に一度開き、終了まで同じDBを使い回します。

- **保存先** — ローカルの専用ディレクトリを指定します。新規作成時は空の場所を使います。同じ保存先を同時には開けません。オープン失敗はタスクの例外になります。スキーマの照合対象は全テーブルの名前、種類、保存方式、版、キーと行の `FormatId`、明示的に版を指定した索引の定義です。行型やキー抽出規則を非互換に変更するときは版を上げ、[移行手順](docs/migration.md)に従ってください。
- **コミット** — `Durable` の更新はトランザクションごとにログ（WAL）を追記し、`Flush(true)` 後に公開します。符号化後の変更集合は最大64 MiBです。`Memory` と `Durable` を一緒に読めますが、両方を同時に更新すると `Error (Failed MixedStorage)` で全件破棄します。
- **チェックポイント** — 既定ではWALが64 MiBに達するか、スナップショットに未反映の最初の永続更新から5分経つと実行します。永続テーブルを保存し、新しいWALに切り替える間は後続の更新が待機し、読み取りは続行できます。手動の `let! result = db.CheckpointAsync()` も同じ更新キューで直列に処理します。未反映の更新がなければ保存を省略し、手動要求は `Ok ()` を返します。
- **結果不明** — 追記・同期中の障害で `Error CommitUnknown` になるとDBは受付を停止します。受理済みの後続処理も失敗します。`DisposeAsync` の完了後に開き直し、同じトランザクションに記録した要求IDなどで結果を確認してから再試行してください。チェックポイントのI/O障害でもDBは停止します。
- **復旧** — 起動時は `squid.manifest` が指すスナップショットとWALを読み込み、最後の未完フレームだけを切り詰めます。チェックサム不一致や連番の欠落などは起動エラーになります。世代切り替え中に異常終了すると、参照されない世代のファイルが残ることがあります。

検証対象はプロセスの異常終了です。電源断、媒体故障、外部からのファイル改変に対する復旧保証はありません。

### グループコミット

単体版で永続更新が重なる場合、`MaxGroupCommitSize` を指定すると複数のトランザクションが1回の `Flush(true)` を共有できます。既定値は `1` です。たとえば8件を上限にするには次のように設定します。

```fsharp
let openGrouped schema directory =
    let options = { DatabaseOptions.Default with MaxGroupCommitSize = 8 }
    Db.openAsyncWithOptions options schema directory
```

キューが空なら1件でもすぐに同期します。グループ内の更新関数は直前の変更を参照できるため、外部への送信や他の要求の完了待ちは避けてください。読み取りへの反映、変更通知、成功応答は同期後にトランザクション単位で行います。障害時には複数件が `CommitUnknown` になり得ます。再起動後は各要求の結果を個別に照合してください。

[設定の選び方と比較結果](docs/group-commit.md)も参照してください。従来の `DatabaseOptions` を全フィールド指定で作成していた場合は、`MaxGroupCommitSize = 1` を追加します。

### 自動実行の設定と状態確認

```fsharp
let options =
    { DatabaseOptions.Default with
        QueueCapacity = 256
        CheckpointWalBytes = Some (32L * 1024L * 1024L)
        CheckpointInterval = Some (System.TimeSpan.FromMinutes 2.) }

let inspect schema directory = task {
    use! db = Db.openAsyncWithOptions options schema directory
    let s = db.Status
    printfn "%A 待機 %d/%d 行数 %A 永続化 %A" s.State s.PendingWrites s.QueueCapacity s.TableRows s.Durability
}
```

サイズと時間にはそれぞれ `None` を指定でき、両方を無効にすると手動のみになります。再起動で未反映のWALを復元した場合は、起動時にサイズを確認し、そこから時間を計ります。更新の成功を通知した後に自動実行するため、閾値はディスク使用量の上限ではありません。新旧の世代が両方入る空き容量を確保してください。

`db.Status` は終了後も参照できます。`PendingWrites` はキュー内の待機数で、実行中の要求と同期を待つ処理済みの要求は含みません。`ActiveReaders` は実行中の読み取り数です。`State` が `DatabaseState.Faulted error` なら停止原因を確認し、保存先の問題を解消してから開き直してください。自動処理の失敗で先に成功した更新が取り消されることはありません。

`Durability` はメモリ専用DBでは `None` です。永続DBでは次の値を確認できます。

| 項目 | 意味 |
| --- | --- |
| `WalBytes` / `AppendedWalBytes` | ヘッダー込みの現世代のWAL長と、今回の起動後に同期した更新フレームの累計バイト数 |
| `Sequence` / `CheckpointSequence` | 最後に公開した永続更新とスナップショットの連番 |
| `LastCheckpointUtc` | 最終成功時刻。再起動時はマニフェストの更新時刻から推定。初期状態は `None` |
| `LastCheckpointDuration` / `AutomaticCheckpoints` | 今回の起動後に最後に成功した処理の所要時間と、自動実行の成功回数 |

## オンラインバックアップ

`let! result = db.BackupAsync(path)` で稼働中の単体版から永続表を分割出力できます。`Backup.verifyAsync schema path` で検証し、`Db.restoreAsync schema path target` で別の空の保存先に復元します。`Memory` の行は保存しません。

複製版はリーダーの `node.BackupAsync(path)` で成功・拒否の履歴も保存します。`Cluster.restoreAsync` は新しいクラスタIDで3台または5台分の初期データを作成します。単体版のバックアップからも初期投入できます。

**取得後の要求は、再送前に照合してください。** [取得・復元・照合の手順](docs/backup.md)と[バックアップ試験](tests/Squid.Tests/BackupTests.fs)に具体例があります。

## スキーマ移行

`MigrationPlan` で旧版の論理バックアップを事前検証し、型付きの変換関数で新版のバックアップを別の場所に生成できます。作業を中断したときは完了済みのバッチから再開できます。複製版は `Cluster.compareContracts` で宣言済みの版を比較し、`Cluster.migrationPlan` または `Cluster.migrationWithReplies` を使います。

```powershell
dotnet build squid.slnx -m:1
dotnet fsi samples/Migration.fsx ./migration-demo
```

[移行サンプル](samples/Migration.fsx)はPhase 7のバックアップを使い、行型の変換、別の保存先への復元、二次索引の確認を行います。[移行・再開・切り戻しの手順](docs/migration.md)も参照してください。

## Raftクラスタでの複製

クラスタでは全テーブルを `Durable` にします。各ノードに同じスキーマとコマンド処理を登録し、別々のディレクトリを使います。単体版のDBとクラスタの保存先は共有できません。

- リーダーの `ExecuteAsync(requestId, command)` は、変更集合と要求ID、応答をまとめて複製します。過半数の確定とローカル適用後に結果を返します。
- `ReadAsync` は過半数への確認と適用待ちを行います。フォロワーや通信が途切れたリーダーから、古いデータを成功として返すことを防ぎます。
- `ClusterClient` がリーダー探索、期限付きの再試行、結果照会を提供します。従来のGUID要求は履歴を全件保持します。セッション方式では連番順に更新し、受領済みの応答を `AcknowledgeAsync` で整理できます。
- [セッションと認証の手順](docs/sessions.md)に、再送保証、Raft相互TLS、アプリケーションの認証と監査をまとめています。予約サンプルは読み取り用と更新用のトークンが必要です。
- [ノード交換の手順](docs/membership.md)では、3台のうち1台を停止し、4台目を追加して追従を確認してから旧ノードを除外します。ビルド後に `dotnet fsi samples/Membership.fsx` で[交換例](samples/Membership.fsx)を実行できます。
- `node.LocalStatus` で役割、適用位置、待機数、表別行数、要求履歴件数と応答サイズを確認できます。[受付上限とエラー別の再送手順](docs/cluster.md#受付制御と状態確認)も参照してください。
- [診断とシステムイベント](docs/diagnostics.md)では `db.SubscribeSystem()` と `node.SubscribeSystem()` の使い方を説明しています。予約サンプルの `/health/live` はプロセスの応答、`/health/local` はローカル状態、`/health/ready` は過半数を確認できるリーダーかどうかを返します。いずれも認証が必要です。

[3プロセスの予約サンプル](samples/Squid.Reservations/Program.fs) · [クラスタのテスト](tests/Squid.Tests/ClusterTests.fs)

## 性能計測

```powershell
dotnet run --project benchmarks/Squid.Benchmarks -c Release
dotnet run --project benchmarks/Squid.Benchmarks -c Release -- --no-metrics
dotnet run --project benchmarks/Squid.Benchmarks -c Release -- --group-commit
dotnet run --project benchmarks/Squid.Benchmarks -c Release -- --diagnostics
dotnet run --project benchmarks/Squid.Benchmarks -c Release -- --soak 3600
```

[計測プロジェクト](benchmarks/Squid.Benchmarks/Program.fs)は1万行を100グループに均等に分け、主キー検索、100件を返す索引検索、同じ条件の全件走査を計測します。更新は8つのタスクから同一キー（hot）と異なるキー（distinct）に対して行い、`Memory` と `Durable` を分けて集計します。永続化には専用の一時ディレクトリを使います。

| 出力 | 意味 |
| --- | --- |
| Ops/s、p95、p99 | 毎秒処理件数と、呼び出しから完了までの遅延の95・99パーセンタイル（ミリ秒） |
| Queue、WAL sync | 更新キューの平均待ち時間と、WALの `Flush(true)` の平均所要時間（ミリ秒）。対象外は `-` |
| Syncs、Sync % | WALの同期回数と、各負荷の計測時間に占める同期時間の割合。購読なしや同期のない負荷では `-` |
| Bytes/op | プロセス全体のマネージド割り当て量の差分を処理件数で割った概算値 |
| Recovery | スナップショット読み込み、WAL再生、索引再構築を含む再オープン5回の中央値（ミリ秒） |

.NET の `Meter` 名 `Squid` でキュー待ち、ログ同期、グループ件数、合意待ち、エラー件数などを購読できます。メトリクスは容量制限付きのキューから非同期で配信します。`--diagnostics` で購読の有無を比較できます。[指標一覧と計測例](docs/diagnostics.md)も参照してください。

[継続負荷試験](benchmarks/Squid.Benchmarks/Soak.fs)の `--soak 秒数` は、単体版と同一プロセスのローカルTCP 3ノードで各1行を更新し、毎回新しい要求IDを使います。単体の閾値は64 KiBです。5秒または1万組ごとに区間のp95・p99、WALの現在長と累計追記量、自動実行回数、履歴件数と応答バイト数、プロセス全体の最大ワーキングセットを出力します。最後に両方を再起動し、値と履歴を照合して復旧時間を出力します。複製版の復旧時間にはリーダー選出と過半数確認を含みます。長時間の実行では履歴が増えるため空き容量を監視してください。

`--soak` では負荷試験後、再起動前に両方のバックアップを64 KiB単位で分割出力して検証します。取得時の状態を保持した時間、出力スレッドの割り当て量、プロセス全体のマネージドメモリの観測最大値も表示します。

[設計と拡張計画](docs/design.md) · [基本操作のテスト](tests/Squid.Tests/DatabaseTests.fs) · [永続化のテスト](tests/Squid.Tests/PersistenceTests.fs) · [索引のテスト](tests/Squid.Tests/IndexTests.fs)
