# Phase 20　ディスク主体の表

大きな行を主キーで読み書きし、全行をマネージドヒープに保持したくない場合は、単体版の `DefineSet` に `Disk` を指定します。表全体に分散した読み取りや起動時の復旧にかかる時間、作業用ディスクの容量との兼ね合いで選びます。

| 特性 | `Durable` | `Disk` |
| --- | --- | --- |
| 確定した行と主キーの配置 | メモリ内の不変マップ | ディスク上の行と主キー索引、メモリ内の変更キーと行キャッシュ |
| 対応する表 | `set`、`bag` | 単体版の `set` |
| 主キー操作 | `TryGet`、`Put`、`Delete`、`UpdateIf`、`Increment` | 同左 |
| 二次索引、全件走査、範囲、カーソル、変更購読 | 対応 | 非対応 |
| 永続化 | スナップショットとWAL | 同じ形式。相互に開き直せる |

## 使い方

```fsharp
open Squid

type Stock = { Sku: string; Available: int }

let schema = Schema()
let stocks = schema.DefineSet("stocks", Disk, 1, (fun s -> s.Sku),
                              Codec.string, Codec.json<Stock>)
let options =
    { DatabaseOptions.Default with
        DiskCacheBytes = 1024L * 1024L
        CheckpointWalBytes = Some (16L * 1024L * 1024L) }

let run directory = task {
    use! db = Db.openAsyncWithOptions options schema directory
    let! committed = db.Transact(fun tx ->
        tx.Put(stocks, { Sku = "apple"; Available = 5 })
        Ok () : Result<unit,unit>)
    match committed with
    | Ok () ->
        printfn "%A" (db.Read(fun v -> v.TryGet(stocks, "apple")))
        printfn "%A" db.Status.DiskCache
    | Error e -> printfn "Write failed %A" e
}
```

[サンプル](../samples/Disk.fsx)は専用の一時ディレクトリを使い、チェックポイント後のキャッシュヒット、上書き、WALからの復旧を確認します。

- `Disk` と `Durable` の複数表を同一トランザクションで更新できます。セーブポイント、[グループコミット](group-commit.md)、失敗時の `CommitUnknown` の扱いは既存の永続表と共通です。`Memory` 表と永続表の同時更新は `Failed MixedStorage` になります。
- `DefineBag`、通常・一意・オンラインの二次索引、`Db.openMemory`、クラスタの定義では `Disk` を拒否します。`Scan`、`Fold`、`Choose`、`Range`、`OpenCursor`、`Subscribe` は共通のテーブル型から呼び出せますが、`InvalidUsage` を返します。トランザクション中にこれらの読み取りを行うと更新も確定しません。
- `DatabaseOptions` に `DiskCacheBytes`、`DatabaseStatus` に `DiskCache`、`Storage` に `Disk` が加わりました。オプションは `DatabaseOptions.Default` のレコード更新で指定できます。全フィールドを明示するコードや保存方式のパターンマッチは見直してください。

## メモリと空き容量の見積もり

`DiskCacheBytes` は同一DBの全 `Disk` 表で共有するLRUキャッシュの予算です。既定は8 MiB、0で無効、負数は指定できません。予算を超える単一の行はキャッシュを通さず読みます。`db.Status.DiskCache` は `Disk` 表がある場合に `Some` になります。

| フィールド | 意味 |
| --- | --- |
| `CapacityBytes` / `UsedBytes` | 予算と計上済みのバイト数。符号化済みの行とキャッシュに保持するキーに、1件128バイトの管理費用を加算 |
| `Entries` | キャッシュ内の行数 |
| `Hits` / `Misses` | DBを開いてからのキャッシュ検索のヒット・ミス回数。バックアップとチェックポイントはキャッシュを経由しない |

**この予算はプロセス全体のメモリ上限ではありません。** 管理費用は概算です。OSのファイルキャッシュ、ランタイム、トランザクションの作業領域、WAL再生中のフレーム、デコード後の行、他の表などは別に見積もります。

チェックポイント後に変更した主キー、行の位置、削除記録をメモリに保持します。キーが大きい場合や、異なるキーを大量に更新する場合はこの部分が増えます。`CheckpointWalBytes` や `CheckpointInterval` で世代交代の頻度を調整してください。両方を無効にすると手動チェックポイントまで増え続けます。チェックポイント中は書き手が待機するため、メモリと更新待ち時間の両方を測定してください。

永続ファイルに加えて、DBディレクトリに `*.disk-data` と `*.disk-index` を作成します。作業用の行ファイルにはチェックポイント時点のキーと行、以降に追記した行が入ります。索引はチェックポイント時点の1行につき80バイトです。置換・削除した行の領域は世代交代時に回収します。チェックポイント中は新旧の永続ファイルと作業ファイルが重なります。古い読み取りやバックアップの終了までは旧作業ファイルも必要です。検証・復元中はOSの一時ディレクトリにも対象表を展開できる空き容量が必要です。作業ファイルにも業務データが含まれるので保存先のアクセス権を管理してください。

## 一貫性と復旧

1. 起動時に検証したスナップショットから、主キー順の作業ファイルと固定長の位置情報を作成します。WALは確定したフレームごとに再生します。起動コストは表の大きさとWAL量に依存します。
2. まず同じトランザクション内の変更と、チェックポイント以降の上書き・削除を確認します。変更がなければキャッシュを引き、ミス時はディスク上の主キーを二分探索します。キーと行の検査にはSHA-256を使います。
3. 更新は確定候補になった最終行を作業ファイルに追記し、WAL同期後に新しい参照を公開します。作業ファイルは復旧の根拠にしません。キャッシュの識別にはファイル世代と位置、または世代と主キーを使い、古い読み取りが新しい値を上書きしないようにします。
4. チェックポイントとバックアップでは、基準となる索引と変更キーを順に突き合わせて出力します。読み取りとバックアップは開始時の世代を保持し、更新・削除と世代交代が重なっても同一時点を参照します。
5. 作業ファイルは通常クローズ時に削除されます。プロセス異常終了後に残っても再利用しません。復旧に使うのは `squid.manifest` が指すスナップショットとWALです。運用時は[オンラインバックアップ](backup.md)を使ってください。

### 既存表からの切り替え

1. [バックアップを取得して検証](backup.md)します。対象は二次索引を必要としない `set` 表です。版付き索引の削除、`bag` からの変換などは先に[スキーマ移行](migration.md)を行います。
2. DBを閉じ、対象表の `Durable` だけを `Disk` に変更して同じディレクトリを開きます。表名・版・キー抽出規則・コーデックは維持します。保存契約では両方式を永続表として扱うため、保存方式だけを切り替える場合はデータ変換が不要です。
3. `db.Status.TableRows` と既知のキーで結果を照合します。逆方向の切り替えや、バックアップを別の保存方式で復元する場合も同じ契約を使えます。`Durable` や複製版に移す際は全データがメモリに収まることを確認します。

通常の `Backup.verifyAsync` と `Db.restoreAsync` は `Disk` 表を行単位で作業ファイルへ展開します。型変換を伴う `MigrationPlan` と切り戻し差分の計算は、従来どおり全行をメモリに展開するため、十分なメモリのある環境で実行してください。

## 測定結果と再現手順

```powershell
dotnet build squid.slnx -c Release -m:1
dotnet benchmarks/Squid.Benchmarks/bin/Release/net10.0/Squid.Benchmarks.dll --disk
dotnet test tests/Squid.Tests -c Release --no-build --filter FullyQualifiedName~DiskTests
```

2026年12月25日、Windows、.NET 10、Release。同一ディレクトリの16,384行 × 2,048バイト（行本体32 MiB）と、32行を更新したWAL 1フレームを使用しました。`Disk` のキャッシュ上限は1 MiBです。実行順を入れ替え、各3回の中央値を示します。

| 方式 | フルGC後ヒープ | 分散読み取りp99 | 反復読み取りp99 | 再オープン |
| --- | ---: | ---: | ---: | ---: |
| `Durable` | 34.83 MiB | 0.0063 ms | 0.0037 ms | 195.2 ms |
| `Disk` | 1.41 MiB | 0.3690 ms | 0.0049 ms | 536.2 ms |

[計測コード](../benchmarks/Squid.Benchmarks/DiskBench.fs)は1並列で全キーを順序を変えて各1回読み、次に128キーを予熱して1万回読みます。読み取り時間は `Read` の開始から行の取得までです。全結果のバイト列を照合し、各回で求めたp99を集計しました。ヒープは負荷終了後のプロセス全体のマネージドヒープから断片化分を除いた値です。最大ワーキングセットや復旧中のピークとは異なります。キャッシュ使用量は全3回で1,048,452バイトでした。

今回の条件では、主キーが広く分散したときの読み取りと再起動に時間を要しました。業務のメモリ上限、読み取りp99、復旧時間の目標は未指定です。本番相当のキー分布・行サイズ・WAL量・ストレージで目標に収まるか再測定してください。

[自動テスト](../tests/Squid.Tests/DiskTests.fs)では、キャッシュの上限と無効化、同一トランザクションでの混在更新、保留中の読み取りとバックアップ、保存方式の相互移行、WAL同期後および世代切り替え直前・直後のプロセス終了を検証します。
