# Squid 設計案 — F# から使う組み込み型データベース

**最初に保証したいことは、複数のテーブルにまたがる変更が一度に見えること。** 例えば在庫が残り1個のとき、2人が同時に予約しても成功するのは1人だけとする。読み手が「在庫は減ったが、対応する予約がない」という途中の状態を見ることも防ぐ。

F# / .NET 10 のアプリケーションにライブラリとして組み込み、データと更新中の差分がメモリに収まる規模を仮定する。単一プロセスでの正しさを先に検証し、同じ更新単位を永続化と複製に使う。

**実装状況** — 第13段階の[グループコミット](group-commit.md)まで実装済み。[単体版の使用方法](../README.md)と[クラスタの起動手順](cluster.md)を参照。`Db.openMemory schema` はメモリ専用、`Db.openAsync schema directory` は永続テーブルも扱う。クラスタ版は別ライブラリの `Cluster.startAsync` から起動する。

実測に基づく採用判断と保留した機能は [Mnesiaとの機能比較と開発計画](roadmap.md) にまとめた。

## 1. Mnesia から取り入れる機能

[Mnesia のリファレンス](https://www.erlang.org/doc/apps/mnesia/mnesia.html)を基に、利用者から見た機能を次のように分ける。Erlang との通信互換性やファイル互換性は対象外とする。

| Mnesia の機能 | Squid での扱い | 導入時期 |
| --- | --- | --- |
| レコードと `set` | F# レコードから主キーを抽出する。1キーにつき0件か1件で、同じキーへの書き込みは置換する | 第1段階 |
| `bag` | 同じ論理キーの異なる行を保持し、同じ行の再追加を抑止する | 第11段階 |
| `transaction` | F# 関数に操作用の引数を渡す。複数テーブルの更新をまとめて確定または破棄する | 第1段階 |
| `ram_copies` 相当 | `Memory` は再起動で空になる。自動ダンプは行わない | 第1段階 |
| `disc_copies` 相当 | `Durable` は全件をメモリに置き、更新ログとスナップショットから復元する | 第2段階 |
| 検索と索引 | 主キーと二次索引の等価検索・範囲検索、複合索引、一意制約、ページ読み取りを提供する | 第1、3、9段階 |
| 複製と配置の透過性 | 最初の分散版はDB全体を1つの合意グループで複製する | 第4段階 |

範囲検索の順序はキーの符号化形式が決める。専用の `ordered_set` 型、ディスク専用テーブル、dirty write、独立したトランザクションの入れ子、動的なスキーマ変更、シャーディングは未対応。

## 2. アプリケーションからの使い方

次の例では、呼び出し側で予約IDを決めてからDBを呼ぶ。同じ要求が再送されても在庫を二重に減らさない。F# Interactive で型を確認するときは、次節のAPI定義、この例、テーブル定義の順に読み込む。

```fsharp
type Stock = { Sku: string; Available: int }
type Reservation = { Id: System.Guid; Sku: string; Quantity: int }
type ReserveError = InvalidQuantity | UnknownSku | OutOfStock | IdConflict

let reserve (db: IDatabase)
            (stocks: Table<string, Stock>)
            (reservations: Table<System.Guid, Reservation>)
            (request: Reservation) =
    db.Transact(fun tx ->
        match tx.TryGet(reservations, request.Id) with
        | Some prior when prior = request -> Ok prior
        | Some _ -> Error IdConflict
        | None when request.Quantity <= 0 -> Error InvalidQuantity
        | None ->
            match tx.TryGet(stocks, request.Sku) with
            | None -> Error UnknownSku
            | Some s when s.Available < request.Quantity -> Error OutOfStock
            | Some s ->
                tx.Put(stocks, { s with Available = s.Available - request.Quantity })
                tx.Put(reservations, request)
                Ok request)

let checkReservation (db: IDatabase)
                     (stocks: Table<string, Stock>)
                     (reservations: Table<System.Guid, Reservation>) id =
    db.Read(fun view ->
        view.TryGet(reservations, id)
        |> Option.map (fun r -> r, view.TryGet(stocks, r.Sku)))
```

呼び出し側は `Task<Result<Reservation, TxError<ReserveError>>>` を受け取る。`Error (Aborted OutOfStock)` なら在庫不足が確定している。`Error CommitUnknown` なら再起動・復旧後に**同じ予約IDと内容**で再送する。この例の重複防止は予約行を保持している期間に限られる。予約を削除する運用では、要求IDと処理結果を別の永続テーブルに残す。

## 3. 公開APIの型案

以下は利用側から見える契約の抜粋。テーブルの実体と生成はライブラリが管理する。例では抽象型で表す。範囲指定、カーソル、設定を含む全定義は [Schema.fs](../src/Squid/Schema.fs) を参照。

```fsharp
open System.Threading.Tasks

type Storage = Memory | Durable

type Codec<'T> =
    { FormatId: string
      Encode: 'T -> byte[]
      Decode: byte[] -> Result<'T, string> }

[<AbstractClass>]
type Table<'Key, 'Row> internal () =
    abstract Name: string

[<AbstractClass>]
type SecondaryIndex<'Key, 'Row, 'Value> internal () =
    abstract Table: Table<'Key, 'Row>
    abstract Name: string

type ISchema =
    abstract DefineSet<'Key, 'Row> :
        name: string * storage: Storage * version: int *
        keyOf: ('Row -> 'Key) * keyCodec: Codec<'Key> * rowCodec: Codec<'Row>
            -> Table<'Key, 'Row>
    abstract DefineIndex<'Key, 'Row, 'Value> :
        table: Table<'Key, 'Row> * name: string * select: ('Row -> 'Value) * codec: Codec<'Value>
            -> SecondaryIndex<'Key, 'Row, 'Value>

type IReadView =
    abstract TryGet<'Key, 'Row> :
        Table<'Key, 'Row> * 'Key -> 'Row option
    abstract Find<'Key, 'Row, 'Value> : SecondaryIndex<'Key, 'Row, 'Value> * 'Value -> 'Row[]
    abstract Scan<'Key, 'Row> : Table<'Key, 'Row> -> 'Row[]

type ITransaction =
    inherit IReadView
    abstract Put<'Key, 'Row> : Table<'Key, 'Row> * 'Row -> unit
    abstract Delete<'Key, 'Row> : Table<'Key, 'Row> * 'Key -> unit

type DbError =
    | Closed | Busy | InvalidTable | MixedStorage
    | UniqueViolation of table: string * index: string
    | CursorExpired | CursorLimitReached
    | InvalidUsage of string
    | CodecError of string | StorageError of string | CallbackFailed of exn

type TxError<'E> =
    | Aborted of 'E
    | Failed of DbError
    | CommitUnknown

type IDatabase =
    inherit System.IAsyncDisposable
    abstract CheckpointAsync : unit -> Task<Result<unit, DbError>>
    abstract Read<'T> : (IReadView -> 'T) -> Result<'T, DbError>
    abstract Transact<'T, 'E> :
        (ITransaction -> Result<'T, 'E>) -> Task<Result<'T, TxError<'E>>>
```

テーブルは起動時に宣言する。例えば第2段階では、次の2テーブルに同じ永続性を指定する。

```fsharp
let defineTables (schema: ISchema) (skuCodec: Codec<string>)
                 (idCodec: Codec<System.Guid>) (stockCodec: Codec<Stock>)
                 (reservationCodec: Codec<Reservation>) =
    let stocks =
        schema.DefineSet("stocks", Durable, 1, (fun (s: Stock) -> s.Sku), skuCodec, stockCodec)
    let reservations =
        schema.DefineSet("reservations", Durable, 1, (fun r -> r.Id), idCodec, reservationCodec)
    stocks, reservations
```

- **開始と終了** — `Db.openAsync` にスキーマと保存先を渡し、定義を凍結する。永続DBはディレクトリの排他取得、スキーマ照合、復旧を終えてから利用可能にする。`DisposeAsync` で新規受付を止め、受理済み要求を完了してからファイルを閉じる。
- **型と識別子** — 別のスキーマ由来のハンドル、未登録テーブル、重複名は拒否する。永続メタデータにはテーブル名、種別、保存方式、版、両コーデックの `FormatId` を記録する。キー抽出規則の変更時も版を上げる。非互換なら起動を止め、明示的な移行を求める。
- **操作** — 主キーは `Put` が行から取得する。キーを変える場合は旧キーの `Delete` と新しい `Put` を同じ処理に含める。存在しないキーの削除は成功とする。途中の操作に失敗したら、その例外を利用者が捕捉しても当該トランザクションは確定できない。
- **保存方式の混在** — 1回の更新で `Memory` と `Durable` の両方に書いた場合は `Failed MixedStorage` として全件破棄する。両方の読み取りは可能。再起動後にも一緒に残る必要のあるデータは、両方を `Durable` にする。

## 4. 並行処理と状態管理

[Mnesia は二相ロックを使い、競合時に関数を再実行する場合がある](https://www.erlang.org/doc/apps/mnesia/mnesia_chap4.html)。Squid の単一ノード版では、DBごとに更新関数の実行を1本に絞る。これにより、複数テーブルにまたがるロック順序やデッドロックの解決が不要になる。

```text
Read     → 公開中の Root を取得 → その版だけを参照 → 結果

Transact → 有界キュー → 単一の実行ループで最新の Root から候補を作成
                         ├─ 中止    → 候補を破棄 → エラー
                         ├─ Memory  → 一括公開 → 成功
                         └─ Durable → WAL 追記・同期 → 一括公開 → 成功
```

### データ表現

- `Root` は全テーブルの行と二次索引をまとめた不変レコード。行は `Map<string, Map<byte[], byte[]>>` で保持する。[F# の Map](https://fsharp.github.io/fsharp-core-docs/reference/fsharp-collections-fsharpmap-2.html) は不変で、変更のない部分を共有できる。更新ごとに全行を複製する必要はない。
- キーは同じ値が必ず同じバイト列になり、異なるキーが同じバイト列にならないよう符号化する。内部の配列は外部に渡さず、エンコード結果を取り込む時とデコード関数へ渡す時にコピーする。これにより利用者が配列やレコード内の可変値を変更しても公開済みの状態を壊せない。
- 変更集合は `Put(tableId, keyBytes, rowBytes)` と `Delete(tableId, keyBytes)` の列。同一キーに対する変更は最終操作にまとめる。行の追加・置換・削除は通常更新とログ再生で同じ関数を使う。ログには利用者の関数を保存しない。

### 二次索引

`(テーブル名, 索引名)` ごとに符号化した索引値から主キーの集合を引く不変の木を持つ。例えば複数の予約が同じSKUに対応する場合、SKUで検索すると該当する予約IDの集合が得られる。`Find` はその集合に含まれる行だけを復号する。コールバックから遅延評価の列を返さず、配列や集計値をビュー内で確定する。

更新時は保存形式の旧行と新行から各索引値を算出する。値が変わった場合にだけ、旧集合から主キーを外し、新集合に加える。空になった集合は除去する。抽出関数が失敗した場合はWAL追記前にトランザクションを中止する。

一意索引で複数の主キーがある索引値を `Root.Conflicts` で追跡する。更新関数が成功を返した時点で重複が残っていれば、WAL追記やRaft提案の前に更新を破棄する。値の交換を可能にするため、Raftの適用側でも変更集合を全て反映してから検査する。

索引データは永続化せず、起動時にスナップショットとWALから復旧した最終状態を一度走査して構築する。一意制約違反などで再構築に失敗した場合は起動を中止し、ファイルとディレクトリの排他を解放する。版付き索引の契約は一意性も含めて照合する。

### 範囲検索と分割読み取り

従来の行マップの順序を維持しつつ、バイト列の辞書順に走査するために主キーと行の参照を `OrderedRows` にも保持する。主キーと二次索引の範囲は [State.fs](../src/Squid/State.fs) の `ImmutableSortedSet` で両端の位置を求める。先頭からは列挙子、途中からは位置指定で取り出す。行のバイト列を共有するが、追加の木のメモリと更新コストが発生する。

[カーソル](../src/Squid/Cursor.fs)は開始時の木を参照する列挙子をDBまたはノード単位で管理する。ページの末尾で1行先を確認し、列挙が終われば保持枠を解放する。読み手に渡すハンドルは列挙子を直接保持しない。タイマーで未使用のカーソルも解放し、各ページ開始時にも単調時計で期限を調べる。クラスタでは開始時に過半数を確認し、以降はそのノードの同一版を読み取る。

### 複数行テーブル

`BagTable` は論理キーと行全体の組を `Codec.pair` で符号化して物理主キーとする。論理キーの終端は `00 00` なので、その直後の `00 01` に終端を置き換えた上端を除く範囲を調べれば、空の行や0バイトを含むキーも区別できる。`GetAll` と `DeleteAll` はこの範囲を共用する。キーと行に同じデータを持つ分だけ記憶容量を要する。

行ごとに既存の変更集合を使い、二次索引、通知、WAL、複製、バックアップに同じ物理キーを渡す。テーブル種別はスキーマに記録し、書き込みと復旧時には行から再構成したキーと保存時のキーが一致することを検査する。

### セーブポイントと条件付き更新

`Savepoint` は親の作業状態を起点に子の `Session` を作り、その間は親の操作を禁止する。子の `Ok` で作業状態と変更集合を親に統合し、`Error` では子の作業を破棄する。子のDB操作失敗は親にも記録し、例外を捕捉しても確定できないようにする。最終的な一意制約の検査と公開は最も外側の更新で行う。

`UpdateIf` は同じ作業状態から取得した行を判定し、主キーを検査して更新する。`Increment` はこの処理を使って既存行の数値を加減算する。どちらも単体の書き込みキューまたは複製版のコマンド評価内で実行する。

### 読み取りと更新の順序

1. `Read` は `Volatile.Read` で取得した1つの `Root` をコールバック終了まで使う。他の更新が途中で完了しても、同じ `Read` 内のすべてのテーブルは同じ時点を示す。別々の `Read` 呼び出しでは時点が変わり得る。
2. `Transact` は [System.Threading.Channels](https://learn.microsoft.com/en-us/dotnet/core/extensions/channels) の有界キューに入れる。単一の読み手を設定し、満杯時は `TryWrite` で `Failed Busy` を返す。受理後の要求を黙って落とさない。
3. 実行ループが関数を順番に1回ずつ実行する。開始時点の `Root` は最新の公開状態を使い、グループ内では直前の検証済みの状態を使う。書き込みごとに作業用 `Root` 上の行と索引を更新し、永続化用の変更集合にも記録する。関数内の検索はこの作業状態を参照する。
4. 業務上の `Error e` は `Aborted e`、関数の例外は `Failed (CallbackFailed ex)` として作業状態を捨てる。例外で実行ループを停止させない。変更のない成功ではログも状態の差し替えも不要。
5. 全検証と候補状態の構築を終え、必要な場合はログを同期する。`Volatile.Write` で全テーブルを含む参照を一度だけ差し替えてから成功を返す。応答側の継続は実行ループ上で同期実行しない。

この順序なら、更新の確定点を参照の差し替え、読み取りの基準点を参照の取得に置ける。たとえば在庫1個に対する2件目の予約は、1件目を反映した在庫0個を読み、1件目の確定後に `OutOfStock` を返す。先行する永続更新の同期に失敗した場合、後続の予約にはストレージエラーを返す。

**制約** — コールバックは短い同期処理に限定する。外部I/O、別のトランザクションの開始、並列操作、ビューの持ち出しは禁止する。終了したビューの操作と再入は実行時にも拒否する。外部通知が必要な場合は、通知予定を同じトランザクションで記録し、別の処理が確定後に送信する。単一の長い処理は後続の更新をすべて待たせ、長い読み取りは古いデータをメモリに残す。

## 5. 永続化と障害復旧

第2段階で先行書き込みログ（WAL）を追加する。保護対象はプロセスの異常終了。電源断への耐性はファイルシステムと機器の同期保証を含む実機検証が必要になる。

**書き込み** — 永続テーブルの変更を1トランザクションにつき1フレームにまとめる。ヘッダーに形式版、連番、長さ、ヘッダー検査値を持たせ、本文に変更集合、末尾に全体のチェックサムを置く。長さの上限と各検査値を検証する。連番は永続更新だけで進める。追記後に [FileStream.Flush(true)](https://learn.microsoft.com/en-us/dotnet/api/system.io.filestream.flush?view=net-10.0) を実行し、成功後に状態を公開する。

**グループコミット** — `MaxGroupCommitSize` の既定値は1。複数件をまとめるときも、[書き手](../src/Squid/Database.fs)は個別のログ連番、適用後のルート、応答と通知用の差分を保持する。キューが空になったとき、上限件数、追記量1 MiB、チェックポイントの閾値のいずれかに達したときに同期する。手動チェックポイント、メモリ更新の公開、変更のない応答の前にも先行分を同期する。成功時はログ順にルートと対応する永続化位置を同時に公開し、トランザクションごとに通知と応答を返す。同期中の障害では未確定のフレーム全てに `CommitUnknown` を返す。

| 障害の発生箇所 | 復旧後の扱い |
| --- | --- |
| ログ追記前に検証が失敗 | 全件未反映。原因に応じて `Aborted` または `Failed` を返す |
| 追記または同期中にI/Oエラー | 確定有無が不明なので `CommitUnknown`。DBを停止状態にし、後続要求を失敗させ、再オープン時に復旧する |
| ログ同期後、公開または応答の前にプロセス終了 | 完全なフレームを復元する。呼び出し側は応答がなくても成功している可能性を考慮する |
| 成功応答後にプロセス終了 | `Durable` は復元される。`Memory` は空で始まる |

**再起動** — 最新の確定済みスナップショットとその連番を読み、以降のログを連番順に適用する。初回は空の状態から始める。末尾が書きかけと判別できる場合のみ、最後の完全なフレームまで切り詰めて同期する。連番の欠落、チェックサム不一致、未知のテーブルなどは起動エラーにする。破損を無視して空のDBで起動しない。

**チェックポイント** — `CheckpointAsync()` は更新と同じキューに入る。単一の書き手が起動時と各処理後にWALサイズと期限を確認し、待機中も期限が来たら起きて自動実行する。永続連番が前回の保存時から進んでいる場合に限り、確定済みの `Root` の永続テーブルだけを別世代に書く。新しいスナップショットを行単位で照合し、空のWALとマニフェストも同期・検証する。同一ディレクトリ内で `squid.manifest` を置き換えて新世代を確定してから、旧世代を削除する。後続の更新は新世代のWALに追記する。処理中も読み取りは継続できる。

## 6. Raftによる複製

全テーブルを `Durable` とし、3台または5台を初期構成として同一のDBを複製する。[Raft](https://raft.github.io/raft.pdf) の選挙・TCP通信・合意には [DotNext.Net.Cluster](https://dotnet.github.io/dotNext/features/cluster/raft.html) を採用した。DBごとに1本の複製ログを使うため、複数グループをまたぐ原子コミットは不要になる。

[構成の永続化](../src/Squid.Cluster/Membership.fs)では、アドレスに依存しないDBの識別情報と、投票メンバーの一覧と版を分離した。旧版のログとスナップショットは従来の識別子を引き継ぐ。再起動時は `cluster.members` から構成を読み、起動引数で確定済みの変更を上書きしない。

リーダーは過半数を確認して1台ずつ追加・除外する。3台からの交換では、追加後の4台で過半数の3台を確保し、残す全員が変更後の構成と確認位置まで追従してから旧メンバーを除外する。応答を失った場合は、新しいリーダーから構成を取得して再開する。

- アプリケーションは `Reserve(request)` のようなシリアライズ可能なコマンドをリーダーに送る。F# のクロージャをノード間で転送しない。ローカル版の `reserve` の本体はリーダー側のハンドラーに置く。
- リーダーは先行更新の確定と適用を待って次の関数を評価する。変更集合を合意ログへ提案し、過半数で確定してローカルに適用後に応答する。各ノードは確定済みの変更集合だけを同じ順序で適用する。単体版のWALと合意ログに独立した確定点を作らない。
- 最新の読み取りにはリーダーの権限確認と確定位置までの適用待ちを要求する。過半数と通信できない側は更新と最新読み取りを拒否する。リーダー交代時の再送には永続化した要求IDを使う。

実行前にリーダーの任期に結び付いた権限を取得し、強い読み取りバリアとログ適用待ちを通す。読み取り、コマンド評価、提案、応答の順序はノードごとのセマフォで直列化する。コールバックが作った作業状態は公開しない。[状態機械](../src/Squid.Cluster/Log.fs)が確定済みエントリから行・二次索引と要求履歴を1回の参照差し替えで公開する。業務上の拒否は変更集合を空にし、拒否結果を複製する。

複製版は [DotNextの永続ログとスナップショット](https://dotnet.github.io/dotNext/features/cluster/wal.html) を使う。履歴には要求ID、コマンドのダイジェスト、成否、応答を残す。既定では256件のコマンド適用ごとに行と履歴をスナップショットに含め、復旧時はそこから索引を作り直して後続ログを適用する。履歴の保管期限は設けていない。データと履歴は各ノードのメモリに収まる必要がある。

### セッション履歴

セッションの開始、要求と変更集合、累積受領確認、失効をRaftで複製する。最新連番を `L`、受領位置を `A` とすると、保持する応答は `A < n ≤ L`、新規要求として許可するのは `L + 1` のみとする。失効後もIDを残す。復元されたセッションでは未確認応答の再送を許可し、新規発行は拒否する。従来のGUID方式は別の履歴で維持する。

セッション履歴を含む場合のみ新しいログエントリとスナップショット形式を使用する。旧版との混在運用は対象外とし、セッションの使用前に全ノードを更新する。

### バックアップと初期状態

単体は更新公開と同じロックで行と永続連番を取得する。複製版は過半数確認・適用待ちの後、コマンドの実行権を保持している間に行、要求履歴、適用位置を取得する。どちらも不変のマップを参照し、ロック解放後に[共通の論理形式](../src/Squid/Backup.fs)に書き出す。出力先のエラーでは元DBを停止しない。

復元時は索引を再構築し、単体では保存した連番のチェックポイントを作成する。複製版では別IDで3台または5台分の初期状態をまとめて生成する。各ノードは起動時に `cluster.seed` のハッシュをメタデータと照合し、Raftのスナップショットがなければ初期状態に後続ログを適用する。スナップショットがある場合はそこから再開する。取得元のRaftログや任期は引き継がない。

### スキーマ移行

[移行処理](../src/Squid/Migration.fs)は旧版の論理バックアップを固定入力にする。再開用の作業先には入力のマニフェスト、移行先スキーマ、変換規則と処理版、バッチサイズを識別するハッシュを保存する。完了バッチには処理の識別子と通し番号を記録して同期し、検証済みの行だけを再利用する。出力先へ公開する前に新版の定義で全行と履歴を再読する。切替後の差分は新版の完全バックアップと移行時点の出力を比較して保全する。

### 確定後の通知と外部配信

[変更通知](../src/Squid/Changes.fs)は購読登録と状態の公開を同じロックで直列化する。単体版は永続化に成功した更新、複製版は状態機械に適用した更新から、購読対象のテーブルの差分を作る。購読ごとに容量を制限したチャネルを使い、書き手は読み手の空きを待たない。購読側でバイト列をコピーして復号する。購読ごとの連番で欠落を検出し、複製版のスナップショット適用時には明示的に再取得を求める。

[Outbox](../src/Squid/Outbox.fs)は専用の永続テーブルで、キー0に最後の採番位置、正のキーにイベントIDとペイロードを保存する。業務更新と同じ変更集合を使うため、WAL、Raft、バックアップで一緒に復旧できる。送信処理はビューの外で実行し、成功時に連番とイベントIDが一致する行を別の更新で削除する。外部処理の成功から削除の確定までの障害を考慮し、受信側でイベントIDを記録して重複を排除する。

## 7. 実装順と受け入れ条件

| 段階 | 作るもの | 合格条件 |
| --- | --- | --- |
| 1. メモリ版 | `Schema.fs`、`State.fs`、`Transaction.fs`、`Database.fs` | 在庫1個に異なる100件の予約を同時投入し、受付容量を十分に設定した条件で成功1件、在庫不足99件、残数0。更新途中の例外と業務エラーでは両テーブルが元のまま |
| 2. 永続版 | `Wal.fs`、`Recovery.fs`、`Checkpoint.fs` | 追記の各位置でログを切り詰めて復旧結果を検証。同期直後の強制終了、ログ破損、世代切替中の停止、スキーマ不一致も試験する |
| 3. 検索と計測 | 二次索引、計測用プロジェクト | 更新・削除・復旧後に索引検索と全件走査が一致。索引も同じ `Root` で公開する |
| 4. 複製版 | コマンド受付、合意ログへの接続、復旧 | 3台中1台の停止、ネットワーク分断、応答前のリーダー交代を再現し、成功した予約の消失と重複がないことを検証する |
| 5. 運用 | 状態取得、受付制御、自動チェックポイント、継続負荷試験 | 待機期限切れの要求を実行しない。世代切替中に停止しても確定済みの更新を復元できる。履歴増加と復旧時間を計測できる |
| 6. 災害復旧 | 分割バックアップ、検証、別環境への復元、要求照合 | 取得と更新が重なっても在庫、予約、索引、成功・拒否の履歴が同じ時点に戻る。破損・中断時に元DBを変更しない |
| 7. 再送と通信 | クライアント、ピア相互認証、セッション履歴 | 応答消失・受領確認・復元をまたいで二重更新を防ぎ、未承認の接続・操作を拒否する |
| 8. スキーマ移行 | 変換規則、契約比較、再開、切り戻し前の保全 | 旧版の保存データを使って衝突・復号エラーを検出し、強制終了からの再開と切替後の変更保全を検証する |
| 9. 検索と一意制約 | 順序付きキー、複合索引、範囲、カーソル、一意制約 | 境界の結果が参照モデルと一致する。ページ間に重複や欠落がなく、一意制約違反時に行・索引・ログを変更しない |
| 10. 変更通知と外部連携 | テーブル購読、欠落検出、Outbox、配信確認 | 中止した変更を配信しない。遅い購読者がいても書き込みが進み、未確認分は再起動後も同じIDで再送できる |
| 11. 複数行と部分取り消し | `bag`、セーブポイント、条件付き更新、加算 | 個別削除と一括削除を区別し、取り消しや復旧後も行と索引が一致する。内側の成功を外側の確定前に公開しない |
| 12. ノード交換と構成変更 | 構成の永続化、参加、追従確認、除外 | リーダー交代と再起動後も構成と確定済みデータを維持し、旧ノードの再接続で構成を戻さない |
| 13. 一括同期 | 単体版のグループコミット | 成功応答後の復旧とログの互換性を保ち、並列更新の処理量とp99を改善する |

第1段階から、読み取り中に更新を確定させて同じビュー内の「残数 + 予約数」が変わらないこと、書き込み直後の再読、削除後の再読、同一IDの再送、キュー満杯、処理終了後のビュー利用もテストする。ランダムな操作列を単純な逐次モデルと照合し、永続化後も同じ試験を再利用する。

性能目標は想定負荷を測って決める。[計測プロジェクト](../benchmarks/Squid.Benchmarks/Program.fs)は主キー検索、索引検索、全件走査、同一キーへの集中更新、独立キーへの更新を分け、毎秒処理件数、p95・p99遅延、キュー待ち、ログ同期時間、割り当て量、復旧時間を記録する。単体の並列更新ではログ同期に時間がかかるため、複数件の一括同期を選択可能にした。
