# Squid

Squid は F# / .NET 10 のアプリケーションに組み込んで使うデータベースです。Erlang/OTP の Mnesia を参考に、F# のレコードを型付きテーブルに保存し、複数のテーブルを1つのトランザクションで更新できます。単体で使う場合、アプリケーションを起動するとそのプロセス内でDBが動きます。

たとえば在庫予約なら、在庫の減算と注文の登録をまとめて確定できます。途中で在庫不足が判明したら両方を取り消します。[最初のサンプル](#最初のサンプル)では、同じ予約を2回送ったときの在庫も確認できます。

**利用する構成を選ぶ**

| やりたいこと | 使うもの | 再起動時の動作 |
| --- | --- | --- |
| テスト用データや再生成できるキャッシュを扱う | `Memory` と `Db.openMemory` | 空の状態から開始 |
| 注文や在庫をローカルに残す | `Durable` と `Db.openAsync` | スナップショットと更新ログ（WAL）から復旧 |
| 大きな行を主キーで読み書きし、メモリ常駐量を抑える | [`Disk`](docs/disk.md) と `Db.openAsyncWithOptions` | 永続データからディスク上の主キー索引を再構築 |
| 1台が停止しても他のノードで処理を続ける | `Squid.Cluster` と Raft、初期構成は3台または5台 | 各ノードが復旧し、過半数を確保してリーダーが受付を再開 |
| テナントごとに更新先を分ける | [`PartitionSchema` と `PartitionClient`](docs/partitions.md) | 各Raftグループで復旧し、中断した移動は `ResumeAsync` で再開 |

`Memory` と `Durable` は全行と索引をメモリに保持します。単体版の `Disk` はディスク上の行と主キー索引、メモリ内の変更キーとキャッシュを使います。クラスタでは各ノードに所属グループの全データのコピーが必要です。容量を見積もる際は、要求履歴やカーソルが保持する旧版も考慮してください。

**目次**

- [最初のサンプル](#最初のサンプル) · [自分のF#プロジェクトに組み込む](#自分のプロジェクトに組み込む)
- [基本操作とエラー処理](#基本操作とエラー処理) · [サンプル一覧](#サンプル一覧) · [複数行テーブル](#複数行テーブルとセーブポイント) · [索引と検索](#二次索引と全件走査) · [変更通知](#変更通知と外部連携)
- [永続DBの運用](#永続dbの運用) · [バックアップと復元](#オンラインバックアップ) · [スキーマ移行](#スキーマ移行)
- [Raftクラスタ](#raftクラスタでの複製) · [テナント単位の分割配置](#テナント単位の分割配置) · [トラブルシューティング](#トラブルシューティング) · [テストと障害試験](#テストと障害試験) · [性能計測](#性能計測)
- [設計](docs/design.md) · [Mnesiaとの機能比較](docs/roadmap.md) · [開発計画](docs/roadmap-14.md)

## 最初のサンプル

Git と .NET 10 SDK を用意します。`dotnet --list-sdks` の出力に `10.0.xxx` があることを確認してください。対応するSDKの選択規則は [global.json](global.json) にあります。初回の復元時には NuGet パッケージの取得が必要です。

```powershell
git clone https://github.com/aono-sinya/squid.git
cd squid
dotnet --version
dotnet restore squid.slnx
dotnet build squid.slnx -c Debug --no-restore -m:1
dotnet fsi samples/Reservation.fsx
```

すでにクローン済みなら、リポジトリのルートで `dotnet --version` から実行します。以下も特に指定がなければこのディレクトリから実行します。`.fsx` はビルド済みの **Debug** DLLを参照するため、Releaseだけを作成した場合も先に上記のビルドを実行してください。

[Reservation.fsx](samples/Reservation.fsx) は在庫1個の `apple` を予約します。出力のGUIDは実行ごとに変わります。

| 出力 | 確認する内容 |
| --- | --- |
| `First` | 1回目の予約が `Ok` になる |
| `Replay` | 同じIDで再送すると最初と同じ予約が返る |
| `Second` | 別IDで予約すると `Error (Aborted OutOfStock)` になる |
| `Stock` | `Available = 0`。同じ注文で2回引き落とされていない |

続いて、[Durable.fsx](samples/Durable.fsx) を同じ場所で2回実行します。

```powershell
dotnet fsi samples/Durable.fsx
dotnet fsi samples/Durable.fsx
```

新規の保存先なら、1回目は `Committed: 1`、2回目は `Committed: 2` になります。各回で一度DBを閉じ、開き直した値を `Recovered from WAL` に表示してからチェックポイントを作ります。既定の保存先は `.squid-sample` です。別の場所で試すには `dotnet fsi samples/Durable.fsx ./counter-demo` のように未使用のディレクトリを指定します。

## 自分のプロジェクトに組み込む

### 1. プロジェクトを参照する

以下は `squid` と同じ親ディレクトリに `InventoryApp` を作る例です。既存の .NET 10 のF#プロジェクトを使う場合は、2行目の `../InventoryApp/InventoryApp.fsproj` を既存の `.fsproj` のパスに置き換え、参照の追加だけを実行します。

```powershell
dotnet new console -lang F# -f net10.0 -o ../InventoryApp --no-restore
dotnet add ../InventoryApp/InventoryApp.fsproj reference src/Squid/Squid.fsproj
```

### 2. 在庫と注文を保存する

`../InventoryApp/Program.fs` の内容を次のコードで置き換えます。`stocks` の主キーは商品コード、`orders` の主キーは注文番号です。注文番号を記録することで、再送時は注文内容を照合してから在庫を減らすかどうかを判断できます。

```fsharp
open System.IO
open Squid

type Stock = { Sku: string; Available: int }
type Order = { Id: int; Sku: string; Quantity: int }
type Rejection = InvalidQuantity | UnknownSku | OutOfStock | IdConflict

let schema = Schema()
let stocks =
    schema.DefineSet("stocks", Durable, 1, (fun (s: Stock) -> s.Sku),
                     Codec.string, Codec.json<Stock>)
let orders =
    schema.DefineSet("orders", Durable, 1, (fun (o: Order) -> o.Id),
                     Codec.orderedInt32, Codec.json<Order>)
let bySku = schema.DefineIndex(orders, "sku", (fun o -> o.Sku), Codec.string)

let reserve (db: IDatabase) (order: Order) =
    db.Transact(fun tx ->
        match tx.TryGet(orders, order.Id) with
        | Some prior when prior = order -> Ok "replay"
        | Some _ -> Error IdConflict
        | None when order.Quantity <= 0 -> Error InvalidQuantity
        | None ->
            match tx.TryGet(stocks, order.Sku) with
            | None -> Error UnknownSku
            | Some s when s.Available < order.Quantity -> Error OutOfStock
            | Some s ->
                tx.Put(stocks, { s with Available = s.Available - order.Quantity })
                tx.Put(orders, order)
                Ok "created")

let run directory = task {
    use! db = Db.openAsync schema directory
    let! seed = db.Transact(fun tx ->
        if tx.TryGet(stocks, "apple").IsNone then
            tx.Put(stocks, { Sku = "apple"; Available = 3 })
        Ok () : Result<unit, unit>)
    match seed with
    | Error e -> failwithf "seed failed: %A" e
    | Ok () -> ()

    let order = { Id = 100; Sku = "apple"; Quantity = 2 }
    for request in [order; order; { order with Id = 101 }] do
        let! result = reserve db request
        match result with
        | Ok status -> printfn "%d %s" request.Id status
        | Error (Aborted reason) -> printfn "%d rejected %A" request.Id reason
        | Error (Failed e) -> failwithf "database error: %A" e
        | Error CommitUnknown -> failwithf "reopen and check order %d" request.Id

    let summary = db.Read(fun view ->
        let row = view.TryGet(stocks, "apple")
        let count = view.Find(bySku, "apple").Length
        row, count)
    match summary with
    | Ok (Some s, count) -> printfn "stock=%d orders=%d" s.Available count
    | Ok (None, _) -> failwith "missing apple"
    | Error e -> failwithf "read failed: %A" e
}

[<EntryPoint>]
let main args =
    match args with
    | [| directory |] ->
        run (Path.GetFullPath directory) |> fun work -> work.GetAwaiter().GetResult()
        0
    | _ ->
        eprintfn "Pass a directory for the database."
        1
```

### 3. 実行して再起動する

```powershell
dotnet run --project ../InventoryApp -- ../InventoryApp/data
dotnet run --project ../InventoryApp -- ../InventoryApp/data
```

初回は次の結果になります。

```text
100 created
100 replay
101 rejected OutOfStock
stock=1 orders=1
```

2回目は最初の行も `100 replay` となり、最終行は同じです。初期在庫は未登録時だけ書き込むため、再起動しても3個に戻りません。`{ order with Id = 101 }` を `{ order with Id = 101; Quantity = 1 }` に変えて再実行すると、残りの1個が予約されて `stock=0 orders=2` になります。

この例では**成功した注文だけ**を記録します。在庫不足で拒否された注文は入荷後に再評価できます。成功した注文と同じIDで数量や商品を変えると `IdConflict` になります。単体版ではこの再送規則をアプリケーション側で定義しています。

## 基本操作とエラー処理

`DefineSet("stocks", Durable, 1, keyOf, Codec.string, Codec.json<Stock>)` の引数は順に、テーブル名、保存方式、スキーマの版、行から主キーを取り出す関数、キーのコーデック、行のコーデックです。コーデックは値とバイト列の相互変換を担当します。テーブルと通常の索引はDBを開く前に定義します。単体版の非一意二次索引は[稼働中に追加](docs/online-index.md)することもできます。

| 操作 | 上の例での書き方 | 動作 |
| --- | --- | --- |
| 主キーで1行取得 | `view.TryGet(stocks, "apple")` | 登録済みなら `Some row`、未登録なら `None` |
| 追加・置換 | `tx.Put(stocks, row)` | 同じ主キーがあれば行全体を置換 |
| 削除 | `tx.Delete(stocks, "apple")` | 指定したキーの行を削除。他の表の行は自動で消えない |
| 二次索引で取得 | `view.Find(bySku, "apple")` | 商品コードが一致する注文を配列で取得 |
| 集計 | `view.Fold(orders, 0, fun n o -> n + o.Quantity)` | 全注文の数量を合計 |

`db.Read` 内の検索は同じ時点の確定データを参照します。`Ok None` は検索に成功して該当行がなかったことを表します。更新には `db.Transact` を使います。コールバック内では自分の変更がすぐに見え、戻り値に応じて全体の結果が決まります。

| `Transact` の結果 | 意味と呼び出し側の対応 |
| --- | --- |
| `Ok value` | コールバックが `Ok value` を返し、すべての更新が確定した |
| `Error (Aborted reason)` | コールバックが `Error reason` を返した。変更は破棄されるので業務エラーを利用者に伝える |
| `Error (Failed Busy)` | 更新キューが満杯でコールバックは未実行。並列数を下げるか、間隔を空けて再試行する |
| `Error (Failed e)` | 制約違反、コーデックの失敗、コールバックの例外など。原因を確認する |
| `Error CommitUnknown` | 永続更新が確定したか不明。DBを閉じて復旧後、同じ注文番号で照合する |

### 接続の寿命と並行処理

- 起動時に一度開いたDBをアプリケーション全体で共有します。`use! db = Db.openAsync schema directory` は `task` の終了時に非同期の破棄を待ちます。明示的に閉じる場合は `do! db.DisposeAsync()` で受理済みの処理が終わるまで待ちます。
- メモリだけで試すには例の両テーブルを `Memory` に変更し、`use! db = ...` を `use db = Db.openMemory schema` に変えます。同じスキーマから開いたDB同士はデータを共有しません。
- 更新は順番に実行されます。更新キューの上限は既定1,024件で、メモリ版では `Db.openMemoryWithCapacity 128 schema` などと指定できます。
- コールバックは短い同期処理とし、別のDB呼び出しの入れ子、別スレッドでの操作、終了後のビュー利用は避けてください。外部への送信には[変更通知とOutbox](#変更通知と外部連携)を使えます。
- キーの同一性は符号化後のバイト列で決まります。コーデックは複数の読み手が同時に呼び出せるようにします。

## サンプル一覧

`dotnet fsi` に続けて表のパスを指定します。たとえば範囲検索なら `dotnet fsi samples/Queries.fsx` です。

| 実行するファイル | 確認できること |
| --- | --- |
| [samples/Reservation.fsx](samples/Reservation.fsx) | 在庫と予約の一括更新、同じ予約IDの再送 |
| [samples/Durable.fsx](samples/Durable.fsx) | カウンターの永続化、復旧、チェックポイント |
| [samples/Disk.fsx](samples/Disk.fsx) | ディスク主体の表でキャッシュのヒット、上書き、WAL再生後の値を確認する |
| [samples/Bag.fsx](samples/Bag.fsx) | 定員2名のチームで重複と定員超過だけを取り消す |
| [samples/Indexes.fsx](samples/Indexes.fsx) | 商品カテゴリの変更直後に索引から商品が移動する |
| [samples/OnlineIndex.fsx](samples/OnlineIndex.fsx) | 永続化した5万行を更新しながら二次索引を追加し、再起動後にも全件走査と照合する |
| [samples/Queries.fsx](samples/Queries.fsx) | 2ページ目も変更前の価格256円が見える。一意制約違反は拒否される |
| [samples/Changes.fsx](samples/Changes.fsx) | 配信を2回試みても受信側の業務更新は1回になる |
| [samples/Migration.fsx](samples/Migration.fsx) | 旧形式の3行を変換する。末尾に未使用の作業先を指定する（例 `./migration-demo`） |
| [samples/Membership.fsx](samples/Membership.fsx) | 3→4→3のノード交換中にクライアントの接続先を更新し、同じ要求IDの再送結果を確認する |
| [samples/Partitions.fsx](samples/Partitions.fsx) | 3台ずつの2グループ間でテナントを移動し、同じ要求を再送する |

## 複数行テーブルとセーブポイント

同じキーに複数の行を持たせるには `schema.DefineBag` を使います。たとえば、チーム名からメンバー全員を取得できます。

- `tx.Add(members, row)` で行を追加します。キーと行の符号化結果が同じなら重複登録を防ぎます。`view.GetAll(members, team)` でそのチームの全行を取得できます。
- `tx.DeleteObject(members, row)` は1行、`tx.DeleteAll(members, team)` は同じチームの全行を削除します。索引、走査、カーソル、変更通知には `members.Rows` を渡します。
- `tx.Savepoint(fun part -> ...)` の中で `Error` を返すと、その範囲の更新を取り消して外側を続行できます。DB操作の失敗は全体を中止します。
- `tx.UpdateIf` で条件付き更新、`tx.Increment` でカウンターの加減算を行えます。通常のトランザクションとクラスタのコマンドの両方で使えます。

[実行サンプル](samples/Bag.fsx)は定員2人のチームへの参加申し込みを一括処理します。[操作と保存形式の説明](docs/bag.md)に、取り消しの範囲、同一行の判定、既存データの移行方法をまとめました。

## 二次索引と全件走査

同じ値に複数の行が対応する場合は、DBを開く前に `DefineIndex` で等価検索用の索引を登録します。上の例で在庫数が0の商品を検索するには、次の定義を `let reserve` の前に追加します。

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
- 永続DBでは起動時に復旧済みの行から索引を再構築します。版を指定しない索引は次回起動時に追加・変更・削除できます。既存の版付き索引の変更や一意制約の追加には[移行](docs/migration.md)が必要です。

### 稼働中に非一意索引を追加する

単体版では `schema.DefineOnlineIndex` で版を指定し、`db.BuildIndexAsync` で構築します。上の在庫表で初めて追加する場合は、DBを開いた後にも宣言できます。次回起動時は同じ定義を開く前に登録してください。

```fsharp
let byStock = schema.DefineOnlineIndex(stocks, "by-stock", (fun s -> s.Available), Codec.orderedInt32, 1)
let findEmpty (db: IDatabase) = task {
    let! built = db.BuildIndexAsync byStock
    return built |> Result.bind (fun () -> db.Read(fun v -> v.Find(byStock, 0)))
}
```

構築中も読み書きできます。公開前の索引を検索すると `IndexNotReady` が返ります。公開済みの索引に再度構築を要求すると `Ok ()` が返ります。[取り消し・復旧・運用上の制約](docs/online-index.md)も参照してください。

## 範囲検索と分割読み取り、一意制約

[実行サンプル](samples/Queries.fsx)では、部門と価格の複合索引を使って価格帯を絞り、途中で商品価格が変わっても同じ時点の結果をページ単位で読み取ります。

たとえば InventoryApp で注文番号100以上200未満を最大20件取得するには、`run` 内で `let page = db.Read(fun v -> v.Range(orders, KeyRange.halfOpen 100 200, 20))` と書きます。注文番号に `Codec.orderedInt32` を使っているため、数値の順に検索できます。

- `Scan(table, limit)`、`Choose`、`Fold` で件数制限、絞り込みと射影、集計ができます。
- `Range` は主キー、`FindRange` は二次索引のバイト列の辞書順で検索します。整数の大小順には `Codec.orderedInt32` または `Codec.orderedInt64`、複合キーには `Codec.pair` を使います。従来の `Codec.int32` の保存形式は維持しています。
- `OpenCursor` と `OpenIndexCursor` は確定済みの版を保持します。既定で同時64件、開始から1分です。`DefineUniqueIndex` で一意制約を設定すると、確定時に重複が残る更新をログへの記録前に中止します。

[検索APIと制約の使い方](docs/queries.md)に、境界の指定、カーソルの解放、クラスタでの動作、既存データへの適用方法をまとめています。

## 変更通知と外部連携

画面更新には `db.Subscribe(table)` または `node.Subscribe(table)` を使います。`ReadAsync()` で確定済みの変更を1バッチずつ受け取ります。購読ごとに既定で64バッチを保持し、遅れた場合は古いものから破棄します。`ResyncRequired` が真なら最新状態を読み直してください。

停止中の送信予定も残したいときは `schema.DefineOutbox("orders-created", 1, Codec.int32)` で永続テーブルを定義し、業務更新と同じトランザクションで `events.Enqueue(tx, orderId)` を呼びます。アプリが `DispatchAsync` で配信し、受信側では `EventId` を使って二重処理を防ぎます。

[実行サンプル](samples/Changes.fsx)は受信先で確定した直後に応答が失われた場合の再送を実演します。[使い方と配信の保証](docs/changes.md)にクラスタでの確認コマンド、バックアップ復元時の注意点、イベント形式の移行をまとめました。

## 永続DBの運用

[InventoryApp](#自分のプロジェクトに組み込む) では `Db.openAsync schema directory` で永続DBを開いています。アプリケーションの再起動で保存先が変わらないよう、運用時は専用の絶対パスを設定します。

- **保存先** — ローカルの専用ディレクトリを指定します。新規作成時は空の場所を使います。同じ保存先を同時には開けません。オープン失敗はタスクの例外になります。スキーマの照合対象は全テーブルの名前、種類、永続化の有無、版、キーと行の `FormatId`、明示的に版を指定した索引の定義です。行型やキー抽出規則を非互換に変更するときは版を上げ、[移行手順](docs/migration.md)に従ってください。
- **コミット** — `Durable` と `Disk` の更新はトランザクションごとにログ（WAL）を追記し、`Flush(true)` 後に公開します。符号化後の変更集合は最大64 MiBです。この2方式は一緒に更新できます。`Memory` 表と永続表を同時に更新すると `Error (Failed MixedStorage)` で全件破棄します。
- **チェックポイント** — 既定ではWALが64 MiBに達するか、スナップショットに未反映の最初の永続更新から5分経つと実行します。永続テーブルを保存し、新しいWALに切り替える間は後続の更新が待機し、読み取りは続行できます。手動の `let! result = db.CheckpointAsync()` も同じ更新キューで直列に処理します。未反映の更新がなければ保存を省略し、手動要求は `Ok ()` を返します。
- **結果不明** — 追記・同期中の障害で `Error CommitUnknown` になるとDBは受付を停止します。受理済みの後続処理も失敗します。`DisposeAsync` の完了後に開き直し、同じトランザクションに記録した要求IDなどで結果を確認してから再試行してください。チェックポイントのI/O障害でもDBは停止します。
- **復旧** — 起動時は `squid.manifest` が指すスナップショットとWALを読み込み、最後の未完フレームだけを切り詰めます。チェックサム不一致や連番の欠落などは起動エラーになります。世代切り替え中に異常終了すると、参照されない世代のファイルが残ることがあります。

検証対象はプロセスの異常終了です。電源断、媒体故障、外部からのファイル改変に対する復旧保証はありません。

### ディスク主体の表

大きな行を主キーで取得する単体版の `set` 表には `Disk` を指定できます。次の例では、読み取りキャッシュの予算をDB全体で1 MiBに設定します。

```fsharp
let schema = Schema()
let blobs = schema.DefineSet("blobs", Disk, 1, fst, Codec.string, Codec.pair Codec.string Codec.bytes)
let options = { DatabaseOptions.Default with DiskCacheBytes = 1024L * 1024L }
let openBlobs directory = Db.openAsyncWithOptions options schema directory
```

`TryGet`、`Put`、`Delete`、`UpdateIf` が使えます。二次索引、全件走査、範囲検索、カーソル、変更購読には対応していません。`db.Status.DiskCache` でキャッシュ使用量を確認できます。変更キーとトランザクションのメモリ、一時ファイル用の空き容量も見積もってください。[切り替え方法と実測結果](docs/disk.md)を参照してください。

### グループコミット

単体版で永続更新が重なる場合、`MaxGroupCommitSize` を指定すると複数のトランザクションが1回の `Flush(true)` を共有できます。既定値は `1` です。たとえば8件を上限にするには次のように設定します。

```fsharp
let openGrouped schema directory =
    let options = { DatabaseOptions.Default with MaxGroupCommitSize = 8 }
    Db.openAsyncWithOptions options schema directory
```

InventoryApp で試す場合は `openGrouped` を `let run directory` の前に追加し、`use! db = Db.openAsync schema directory` を `use! db = openGrouped schema directory` に置き換えます。例のように1件ずつ完了を待つとグループ化されません。並行更新での違いは[性能計測](#性能計測)の `--group-commit` で確認できます。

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

上の `options` を使うには、`run` で開く行を `use! db = Db.openAsyncWithOptions options schema directory` に変更します。`inspect` を別途呼ぶ場合は、同じ保存先を開いているDBを先に閉じます。稼働中の値は開いているDBの `db.Status` から直接取得できます。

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

チェックポイントは同じDBの再起動を速くします。別の保存先に復元できるコピーを作るには `BackupAsync` を使います。`Memory` の行は含まれません。

次の関数を InventoryApp の `let run directory` の前に追加すると、稼働中のDBからバックアップを取得し、検証して別のDBとして開けます。

```fsharp
let backupAndCheck (db: IDatabase) (folder: string) = task {
    let root = Path.Combine(folder, System.Guid.NewGuid().ToString("N"))
    Directory.CreateDirectory(root) |> ignore
    let backup = Path.Combine(root, "backup")
    let target = Path.Combine(root, "restored")
    let! result = db.BackupAsync(backup)
    match result with
    | Error e -> failwithf "backup failed: %A" e
    | Ok report ->
        let! verified = Backup.verifyAsync schema backup
        if verified <> report.Info then failwith "backup mismatch"
        let! _ = Db.restoreAsync schema backup target
        use! copy = Db.openAsync schema target
        match copy.Read(fun v -> v.TryGet(orders, 100)) with
        | Ok (Some order) -> printfn "restored order=%d backup=%s" order.Id backup
        | other -> failwithf "order check failed: %A" other
}
```

`run` の末尾、閉じ波括弧の直前に次の1行を追加して、先ほどと同じ `dotnet run` コマンドを実行します。

```fsharp
    do! backupAndCheck db (Path.Combine(directory, "..", "copies") |> Path.GetFullPath)
```

`restored order=100` が出れば復元先から注文を取得できています。実行ごとに `InventoryApp/copies` の下に別のフォルダーを作ります。保管時には `backup.manifest` とすべての `part-*.bin` をまとめてください。復元先には元のDBと異なる空の場所を指定します。検証・復元の失敗はタスクの例外になります。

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

### 1台のWindows PCで3ノードを試す

[予約サンプル](samples/Squid.Reservations/Program.fs)に対し、HTTPで在庫を確認してから同じ注文を2回送ります。Debugビルドの後、`SQUID_*` 環境変数を設定していない新しいWindows PowerShellで以下をまとめて実行してください。Raft用のTCPポート18300〜18302とHTTP用の18400〜18402を使用します。

この例はローカルの動作確認用です。読み取り用と更新用のトークンを生成し、選挙が終わるまで待ちます。最後に起動したサンプルの3プロセスを停止します。実行ごとに `.squid-cluster/demo-...` の下に3台分のデータが残ります。

```powershell
$dll = "samples/Squid.Reservations/bin/Debug/net10.0/Squid.Reservations.dll"
$dir = ".squid-cluster/demo-$([Guid]::NewGuid().ToString('N'))"
$nodes = @()
$rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
$bytes = New-Object byte[] 32
try {
    $rng.GetBytes($bytes)
    $env:SQUID_READ_TOKEN = [Convert]::ToBase64String($bytes)
    $rng.GetBytes($bytes)
    $env:SQUID_WRITE_TOKEN = [Convert]::ToBase64String($bytes)
    $read = @{ Authorization = "Bearer $env:SQUID_READ_TOKEN" }
    $write = @{ Authorization = "Bearer $env:SQUID_WRITE_TOKEN" }

    foreach ($i in 0..2) {
        $nodes += Start-Process dotnet -ArgumentList $dll,$i,$dir -PassThru -WindowStyle Hidden
    }

    $leader = $null
    :election foreach ($attempt in 1..20) {
        foreach ($port in 18400..18402) {
            $url = "http://127.0.0.1:$port"
            try {
                $null = Invoke-RestMethod "$url/health/ready" -Headers $read -TimeoutSec 3 -ErrorAction Stop
                $leader = $url
                break election
            } catch { continue }
        }
        Start-Sleep -Milliseconds 300
    }
    if (-not $leader) { throw "Leader unavailable" }

    $id = [Guid]::NewGuid()
    Invoke-RestMethod "$leader/stock/apple" -Headers $read | ConvertTo-Json
    foreach ($attempt in 1..2) {
        Invoke-RestMethod -Method Post -Uri "$leader/reserve/$id/apple/2" -Headers $write | ConvertTo-Json
    }
    Invoke-RestMethod "$leader/stock/apple" -Headers $read | ConvertTo-Json
} finally {
    foreach ($node in $nodes) {
        if (-not $node.HasExited) { Stop-Process -InputObject $node }
    }
    $rng.Dispose()
    $env:SQUID_READ_TOKEN = $null
    $env:SQUID_WRITE_TOKEN = $null
    $read = $write = $null
}
```

最初の在庫照会では `stock=10`、`orders=0`、最後には **`stock=8`、`orders=1`** となります。同じGUIDと内容の再送では、最初の結果を再利用します。別の注文を作成するときは新しくGUIDを発行してください。

| HTTP操作 | 権限 | 用途 |
| --- | --- | --- |
| `GET /stock/{sku}` | 読み取り | 確定済みの残数と注文数を取得 |
| `POST /reserve/{id}/{sku}/{quantity}` | 更新 | GUIDで注文を識別し、指定数量を予約 |
| `GET /membership` | 読み取り | リーダーが過半数を確認してから、DB識別子、構成の版、適用位置、Raftアドレスを返す |
| `GET /health/live` | 読み取り | HTTPプロセスが応答できるかを確認 |
| `GET /health/local` | 読み取り | 接続先の役割とログの適用遅れを確認 |
| `GET /health/ready` | 読み取り | このノードが過半数を確認して業務を受け付けられる場合に200、それ以外は503 |

`/health/local` の遅れが0でも、分断中のノードが最新とは限りません。リーダー停止と再送を手動で試す場合は[フェイルオーバー手順](docs/cluster.md)を使います。複数ホストでは[相互TLSと認証の設定](docs/sessions.md)も確認してください。サンプルのHTTPはループバック専用です。

### アプリケーションから使う

クラスタ対応のプロジェクトには `dotnet add ../InventoryApp/InventoryApp.fsproj reference src/Squid.Cluster/Squid.Cluster.fsproj` のように参照を追加します。[ノードの起動例](docs/cluster.md#ライブラリとして使う)では `Cluster.options` にクラスタID、保存先、自ノードと全メンバーのエンドポイントを指定し、`Cluster.startAsync` にスキーマとコマンド処理を渡します。

- リーダーの `ExecuteAsync(requestId, command)` は、変更集合と要求ID、応答をまとめて複製します。過半数の確定とローカル適用後に結果を返します。
- `ReadAsync` は過半数への確認と適用待ちを行います。フォロワーや通信が途切れたリーダーから、古いデータを成功として返すことを防ぎます。
- `ClusterClient` がリーダー探索、期限付きの再試行、結果照会を提供します。従来のGUID要求は履歴を全件保持します。セッション方式では連番順に更新し、受領済みの応答を `AcknowledgeAsync` で整理できます。
- [クライアントの接続先更新](docs/client-routing.md)を使うと、交換候補のRaftアドレスと業務APIを事前に許可し、同じクライアントで構成変更に追従できます。追加・除外の確定後に `client.RefreshMembershipAsync()` を呼びます。通常の再試行で接続先を一巡した場合も、元の期限内で構成を再取得します。
- [セッションと認証の手順](docs/sessions.md)に、再送保証、Raft相互TLS、アプリケーションの認証と監査をまとめています。予約サンプルは読み取り用と更新用のトークンが必要です。
- [ノード交換の手順](docs/membership.md)では、3台のうち1台を停止し、4台目を追加して追従を確認してから旧ノードを除外します。ビルド後に `dotnet fsi samples/Membership.fsx` で[交換例](samples/Membership.fsx)を実行できます。
- `node.LocalStatus` で役割、適用位置、待機数、表別行数、要求履歴件数と応答サイズを確認できます。[受付上限とエラー別の再送手順](docs/cluster.md#受付制御と状態確認)も参照してください。
- [診断とシステムイベント](docs/diagnostics.md)では `db.SubscribeSystem()` と `node.SubscribeSystem()` でチェックポイント失敗やリーダー交代などを購読できます。通知が欠落して `ResyncRequired` が真になったら、`db.Status` や `node.LocalStatus` から現在の状態を取得します。

[3プロセスの予約サンプル](samples/Squid.Reservations/Program.fs) · [クラスタのテスト](tests/Squid.Tests/ClusterTests.fs)

## テナント単位の分割配置

独立した店舗や顧客ごとに更新を完結できる場合、`PartitionSchema` でテナントごとの状態と更新関数を定義できます。テナントの配置先は `AssignAsync` で指定します。毎回の更新は配置先のRaftグループだけで確定できます。

```sh
dotnet build squid.slnx -m:1
dotnet fsi samples/Partitions.fsx
```

[サンプル](samples/Partitions.fsx)は1台のPCで6ノードを起動します。`east` の移動中も `west` を更新でき、移動後に `east` への加算を同じ要求IDで再送しても残高は10のままです。

```fsharp
// サンプルの task 内で使用。app と admin は同じ配置台帳を参照する PartitionClient。
let! original = require (admin.AssignAsync("east", a))
let requestId = Guid.NewGuid()
let! first = require (app.ExecuteAsync("east", requestId, 10))
let! moved = require (admin.MoveAsync(original, b))
let! retry = require (app.ExecuteAsync("east", requestId, 10))
```

状態と再送用履歴を合わせた上限はテナントごとに16 MiBです。複数テナントを含む一括更新は実行前に `CrossPartition` で拒否します。[配置の設定、移動中断からの復旧、通信と容量の制約](docs/partitions.md)を確認してください。

## トラブルシューティング

| 症状 | 確認すること |
| --- | --- |
| `dotnet fsi` が `Squid.dll` を見つけられない | ルートで `dotnet build squid.slnx -c Debug -m:1` を実行する。`Membership.fsx` にはテストプロジェクトの出力も必要 |
| データが再起動で消えたように見える | `Memory` を使っていないか確認し、前回と今回の保存先を絶対パスで比較する |
| 永続DBが開けない | 別プロセスで開いていないか、保存先の権限、テーブル名・版・コーデックを確認する。破損時は元ファイルを保全してバックアップから別の場所に復元する |
| `InvalidTable` または `MixedStorage` | 開いたDBと同じ `Schema` から作ったテーブルを使う。まとめて更新する表の保存方式をそろえる |
| `UniqueViolation` | エラーに含まれる表名と索引名を確認し、確定時に重複する値を解消する |
| `Busy` やHTTP 429が増える | `db.Status.PendingWrites` や `node.LocalStatus.PendingRequests`、処理時間を確認する。長いコールバックや過剰な同時送信を減らす |
| HTTP 401 / 403 | 3ノードとクライアントでトークンが一致しているか、更新に書き込み用トークンを使っているか確認する |
| HTTP 503や更新中の通信断 | 過半数を確認できるリーダーを探す。処理結果が不明なら元の要求IDと内容を維持し、[再送手順](docs/cluster.md#受付制御と状態確認)に従う |

## テストと障害試験

冒頭のDebugビルド後、次のコマンドで自動テストを実行できます。障害試験は独立した試験用データと証明書で子プロセスを起動します。

```powershell
dotnet test squid.slnx -c Debug --no-build -m:1
dotnet run --project tools/Squid.Drill -c Release -- --local
```

障害試験ではリーダー停止、分断、証明書更新、ノード交換中の過半数喪失、全台再起動を検証します。終了コード0と、出力されたJSONLの `summary` にある `passed=true` を確認します。直近の記録をPowerShellで再検査するには次を実行します。

```powershell
$journal = Get-ChildItem -LiteralPath .squid-drill -Filter '*.jsonl' |
    Sort-Object LastWriteTimeUtc -Descending | Select-Object -First 1
./tools/Test-DrillJournal.ps1 -Path $journal.FullName
```

現行シナリオの期待値は `Attempts=8`、`Confirmed=5`、`Unresolved=0`、`DiagnosticsChecked=True` です。[CI・障害試験の手順と測定結果](docs/drill.md)に、記録の読み方と独立したホストでの試験手順をまとめています。

### バックアップからの復旧訓練

```powershell
dotnet run --project tools/Squid.Drill -c Release -- --recovery
```

試験用の3ノードでバックアップを取得し、破損したコピーの拒否と復元の強制中断を試します。注文テーブルとOutboxを移行し、別のクラスタIDで復元した後、GUID要求・セッション要求・模擬決済・配信記録を照合します。`.squid-drill/recovery-<実行ID>/report.json` の `reviewSequences` に、再開前に確認が必要な要求を表示します。未記録の要求は自動再送しません。

[復旧訓練の手順](docs/recovery.md)に、時間と件数の目標指定、報告書の見方、既存の障害試験で `--local --backup` を指定して `--reconcile` で照合する方法をまとめています。

## 性能計測

```powershell
dotnet run --project benchmarks/Squid.Benchmarks -c Release
dotnet run --project benchmarks/Squid.Benchmarks -c Release -- --no-metrics
dotnet run --project benchmarks/Squid.Benchmarks -c Release -- --group-commit
dotnet run --project benchmarks/Squid.Benchmarks -c Release -- --diagnostics
dotnet run --project benchmarks/Squid.Benchmarks -c Release -- --disk
dotnet run --project benchmarks/Squid.Benchmarks -c Release -- --soak 3600
dotnet run --project benchmarks/Squid.Benchmarks -c Release -- --capacity-case mixed session3 500
dotnet run --project benchmarks/Squid.Benchmarks -c Release -- --capacity capacity.csv
```

`--disk` は同じ32 MiB分の行を `Durable` と `Disk` で開き、主キー読み取りp99、GC後のヒープ量、再起動時間を比較します。[測定条件](docs/disk.md#測定結果と再現手順)も参照してください。

単体版と3・5ノードの比較には `--capacity` を使います。既存ファイルを上書きしないため、出力先に新しいCSV名を指定します。既定では10種類の負荷と5構成を各3回実行し、毎回データと索引、複製版の要求履歴を再起動の前後で照合します。試しに1件だけ実行するには `--capacity-case mixed session3 500` で、3ノードのセッション方式に読み取り400件と更新100件を送ります。すべて同一マシン上の試験です。

```powershell
./tools/Measure-Capacity.ps1 -Path capacity.csv |
    Format-Table profile, mode, ops_s, write_p99_ms, read_p99_ms, receipts, restart_ms
```

[測定条件・実測結果と改善の優先順位](docs/capacity.md)にCSVの読み方、繰り返し回数の変更方法、環境の制約をまとめました。

[計測プロジェクト](benchmarks/Squid.Benchmarks/Program.fs)の引数なしの実行では1万行を100グループに均等に分け、主キー検索、100件を返す索引検索、同じ条件の全件走査を計測します。更新は8つのタスクから同一キー（hot）と異なるキー（distinct）に対して行い、`Memory` と `Durable` を分けて集計します。永続化には専用の一時ディレクトリを使います。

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
