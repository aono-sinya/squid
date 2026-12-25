# オンラインバックアップと復元

稼働中のDBから確定済みのある時点を取り出し、別の保存先に復元します。単体版は永続テーブルだけ、複製版はその時点の要求履歴も保存します。チェックポイントやRaftのログを稼働中にコピーする必要はありません。

| 取得元 | 復元先 | 引き継ぐもの |
| --- | --- | --- |
| 単体版 | 単体版 | `Durable` と [`Disk`](disk.md) の行と永続連番。`Memory` は空で開始 |
| 単体版 | 新しい3台または5台 | 永続表の行。復元先は全表 `Durable`。Raftのログと要求履歴は新規 |
| クラスタのリーダー | 新しい3台または5台 | 行、要求ID、コマンドのダイジェスト、成功応答、業務上の拒否理由。Raftのログ位置は新規 |

複製版のバックアップを単体版に戻す操作は、要求履歴が失われるため拒否します。

## 1. 取得と検証

次の関数は、開いている単体版のDBと同じスキーマを使います。出力先にはDBの外にある未作成の専用ディレクトリを指定してください。例では1回ごとに別の名前を付けています。

```fsharp
open System
open System.IO
open Squid

let save (db: IDatabase) schema root cancellation = task {
    let path = Path.Combine(root, Guid.NewGuid().ToString("N"))
    let settings = { BackupOptions.Default with CancellationToken = cancellation }
    let! result = db.BackupAsync(path, settings)
    match result with
    | Error error -> return failwithf "バックアップ失敗 %A" error
    | Ok report ->
        let! verified = Backup.verifyAsync schema path
        if verified <> report.Info then failwith "取得結果が一致しません"
        printfn "取得位置 %d  保持時間 %O" verified.Position report.SnapshotDuration
        return path
}
```

複製版ではリーダーで `let! result = node.BackupAsync(path)` とします。通常の読み取りと同じ受付制御、過半数確認、適用待ちを行います。失敗は `ClusterError`、出力先のI/O障害は `LocalError (StorageError ...)` で返ります。出力時には更新キューやクラスタのセマフォを解放済みです。取得後の変更は含まれません。バックアップ処理の完了は呼び出し側で待ってください。

- `BackupOptions.PartBytes` は既定で4 MiBです。レコードを分断しないため、指定バイト数を超えたレコードの末尾で区切ります。空のDBではデータファイルが0個になります。
- `PartsWritten` に `IProgress<int>` を指定すると完了したファイル数が通知されます。`CancellationToken` はレコード間や公開前に確認し、キャンセル時はタスクがキャンセルされます。
- `BackupReport.Info` の `Position` は単体版では永続連番、複製版では元クラスタの適用済みログ位置です。`CapturedAtUtc` は取得時刻です。出力完了時刻や復元先のログ位置と区別します。
- `SnapshotDuration` は確定状態を保持して出力を終えるまでの時間です。`AllocatedBytes` は出力スレッドの累計割り当て、`PeakManagedBytes` は開始時・各分割ファイル完了時・終了時に採取したプロセス全体のマネージドメモリの最大値です。出力中に書き換えられた行は旧版もメモリに残り得ます。

`backup.manifest` とすべての `part-*.bin` をまとめて保管します。マニフェストには形式版、永続表の定義と版、取得位置、取得時刻、複製元のIDとコマンド・応答の形式ID、各ファイルのSHA-256を保存します。セッションを含む場合は `SQB2`、それ以外は従来の `SQB1` です。`Backup.verifyAsync` はマニフェストと各ファイルのチェックサム、スキーマ、重複、行の復号と主キーの一致、索引再構築を検証します。検証と単体版の復元では `Disk` 表をOSの一時ディレクトリに展開します。`Durable` の全行と履歴はメモリに読み込むため、空き容量と空きメモリの両方を確保してください。

検証と復元の失敗はタスクの例外になります。コピー後は保管先でも検証してください。チェックサムは偶発的な破損の検出用です。ファイルは平文であり、信頼できる保管先とアクセス制限が必要です。

## 2. 単体版への復元

```fsharp
let restoreLocal schema backup target = task {
    let! info = Db.restoreAsync schema backup target
    let! db = Db.openAsync schema target
    let rows = db.Status.TableRows
    do! db.DisposeAsync()
    printfn "復元した永続表 %A" info.TableRows
    printfn "復元後の全テーブル %A" rows
}
```

復元処理がバックアップを再検証し、スナップショットと新しいWALを作成します。索引は復元先で定義した関数から再構築します。永続表の名前、版、キーと行の形式ID、版を宣言した索引の名前・版・形式IDをそろえてください。異なる定義を使う場合は先に[スキーマ移行](migration.md)を行います。同じ形式IDで実装を変更した場合に意味の違いをすべて検出することはできません。

## 3. 新しいクラスタへの復元

災害復旧時は旧クラスタとクライアントの更新を止め、旧ノードが新しいノードへ接続できないよう隔離します。新しいクラスタIDを1回だけ生成して保存し、全ノードで同じ値を使います。元のIDによる復元は拒否されます。

```fsharp
open Squid.Cluster

let prepare newId members schema commands backup target = task {
    let! info = Cluster.restoreAsync newId members schema commands backup target
    printfn "復元した行 %A  要求履歴 %d件" info.TableRows info.ReceiptCount
}

let startRestored newId members schema commands target i =
    let directory = Path.Combine(target, string i)
    let options = Cluster.options newId directory (List.item i members) members
    Cluster.startAsync options schema commands
```

1. 全テーブルを `Durable` としたスキーマと、3つまたは5つの異なるエンドポイントのリスト `members` を用意します。単体版から移す場合は `Memory` の定義を除きます。
2. `prepare` を1回実行します。バックアップ全体を検証し、複製元のコマンド・応答の形式IDと保存済みの成功応答の復号も確認します。まだ通信は始まりません。
3. 出力された `0` から始まる連番のディレクトリを `members` の指定順でそれぞれのノードに割り当てます。別ホストへ配置するときは起動前に各ディレクトリを丸ごと転送してください。**全ノードで同じ復元処理から得たディレクトリを使います。** 空のノードや別時点の復元物を混ぜないでください。
4. 各ノードで対応する `i` を指定して `startRestored` を呼びます。再起動時も同じ設定と保存先を使います。`cluster.seed` は検証対象の初期状態です。スナップショット作成後も削除しないでください。復元後に[ノードを追加](membership.md)する際にも同じ `cluster.seed` が必要です。
5. リーダーの `ReadAsync` で在庫と予約数の合計、索引、想定する業務状態を確認します。要求履歴を照合してからクライアントを切り替えます。

## 4. 再送前の照合

**バックアップに存在しない要求が、旧クラスタで未実行だったとは限りません。** 取得後に成功した要求を無条件に再送すると、すでに完了した外部処理と矛盾する可能性があります。

```fsharp
let reconcile schema commands backup journal = task {
    let! statuses = Cluster.checkRequestsAsync schema commands backup journal
    for KeyValue(id, status) in statuses do
        printfn "%O  %A" id status
    return statuses
}
```

`journal` にはクライアントの記録から要求IDと元のコマンドの組をIDごとに1件渡します。照合はバックアップを読み取るだけで、ハンドラーは呼びません。

| 結果 | 対応 |
| --- | --- |
| `Accepted` / `Rejected` | 復元済みの成功・拒否。結果が必要なら同じIDと同じコマンドを再送 |
| `Conflict` | IDと内容が不一致。再送を止めて記録を確認 |
| `NotRecorded` | 自動再送を保留。元の受付記録、復元後の注文番号・在庫、決済などの外部記録と照合し、必要な差分だけを元の順序で反映 |

単体版から初期投入した場合、複製版の履歴は空です。元の業務テーブルに保存した注文番号などを使って照合してください。

### セッション方式の復元

`Cluster.checkSessionRequestsAsync schema commands backup journal` に `SessionRequest` とコマンドの組を渡します。未確認の応答は成功・拒否・内容不一致を照合できます。受領済みの連番は `Acknowledged`、失効済みのIDは `Expired` になります。両者は応答本体とダイジェストの削除後なので、内容まで一致したという意味ではありません。

**復元されたセッションは新規発行を停止します。** 保存済みの結果は元のキーで照会・再送できます。受領済みの連番は `AlreadyAcknowledged`、失効したIDは `SessionExpired`、取得時点より後の連番は `SessionSealed` として拒否します。旧クラスタの受付記録、復元した業務データ、外部記録の照合後、新しいセッションIDで必要な差分だけを処理します。バックアップ取得後に作成されたセッションはID自体がないため、同じIDを自動で再作成しないでください。

## 中断時の扱い

`Cluster.restoreWithOptionsAsync newId members schema commands backup target options` に `RestoreOptions` を渡すと、確認・復元中にキャンセルを要求できます。`Cluster.restoreAsync` は既定設定で同じ処理を行います。

```fsharp
open System
open System.Threading
open Squid.Cluster

let restoreWithProgress newId members schema commands backup target (token: CancellationToken) =
    let options =
        { RestoreOptions.Default with
            CancellationToken = token
            ReplicasWritten = Some { new IProgress<int> with
                                         member _.Report n = printfn "作業領域に%d台分を書き込みました" n } }
    Cluster.restoreWithOptionsAsync newId members schema commands backup target options
```

進捗は作業領域に書き込んだ台数です。最終台の通知でもまだ公開前です。キャンセルはバックアップ検証中、各台の処理開始時、シードのブロック書き込み時、公開直前などに確認します。同期I/Oの完了を待つ場合があります。正常完了を確認してからノードを起動します。[復旧訓練](recovery.md)は子プロセス終了による中断と、新しい保存先への再試行を実演します。

出力先と復元先はいずれも未作成または空の専用ディレクトリに限ります。既存の空ディレクトリは公開時に置き換わります。処理中は同じ親の `.squid-staging-*` に書き、完了時に名前を変更します。強制終了時に残った作業ディレクトリは復元に使わず、処理が終了済みであることを確認してから片付けます。元DBへの上書き復元、バックアップ取得後の差分の自動取り込み、任意時点への復元は対象外です。

[バックアップ試験](../tests/Squid.Tests/BackupTests.fs)では並行更新、強制終了、破損、再送前の照合、3ノードの再起動を検証しています。
