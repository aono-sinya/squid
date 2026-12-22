# スキーマ移行とバージョン管理

Phase 8 では、[論理バックアップ](backup.md)を新版のバックアップに変換し、別の空の保存先に復元します。元DBや稼働中のRaftファイルは書き換えません。移行対象は `Durable` の行と、複製版で保持している要求履歴です。

## 旧版データで試す

プロジェクトのルートで、出力先に未使用のディレクトリを指定します。

```powershell
dotnet build squid.slnx -m:1
dotnet fsi samples/Migration.fsx ./migration-demo
```

[サンプル](../samples/Migration.fsx)は[Phase 7の単体バックアップ](../tests/Squid.Tests/Fixtures/phase7)を読み、整数3行を `Id` と `Label` を持つレコードに変換します。`work` は再開用の作業先、`converted` は検証済みの新しいバックアップ、`database` は復元先です。最後に `row-2` というラベルで索引検索します。

## 1. 移行の定義

```fsharp
open Squid

type Item = { Id: int; Label: string }

let old = Schema()
let numbers = old.DefineSet("items", Durable, 1, id, Codec.int32, Codec.int32)

let target = Schema()
let codec = Codec.versioned "inventory" 2 Codec.json<Item>
let items = target.DefineSet("inventory", Durable, 2, (fun row -> row.Id), Codec.int32, codec)
let byLabel = target.DefineIndex(items, "label", (fun row -> row.Label), Codec.string, 1)

let plan = MigrationPlan(old, target, "items-to-inventory-v1")
plan.Transform(numbers, items, fun n -> { Id = n; Label = $"row-{n}" })
```

- 旧スキーマには、入力を取得したときの定義・形式ID・版を指定します。両方のスキーマは計画の作成時に凍結します。
- 同名・同版でキーと行の形式IDが一致する永続表は自動でコピーします。新設した表は入力規則がなければ空です。削除する旧表は `plan.Drop(oldTable)` で明示します。
- `Transform` は旧表ごとに1つ登録できます。新しいキーは変換後の行から取り直します。複数の旧表を同じ新表へ送る場合も主キー衝突を検出します。非決定的な処理や外部への副作用を含めないでください。
- `Codec.versioned` は形式IDに契約名と正の版を含めます。行の意味やキーの抽出規則を変える場合はテーブル版も上げます。`DefineIndex` の第5引数は射影の版です。指定すると索引名・版・値の形式IDが永続メタデータ、バックアップ、クラスタ識別情報に含まれます。従来の4引数呼び出しは保存形式を維持します。
- `"items-to-inventory-v1"` は移行処理自体の版です。変換コードを変更したらこの文字列も変更し、新しい作業先を用意します。関数の実装変更は自動判別できません。

[Outbox](changes.md)のペイロードを変更するときは `plan.TransformOutbox(oldEvents, newEvents, convert)` を使います。未確認イベントのIDと採番位置は維持されます。切替中は旧環境と新環境の配信処理が重ならないようにします。

`set` と [`bag`](bag.md) の切替には明示的な変換が必要です。例えば `plan.Transform(oldTable, members.Rows, convert)` で複数行テーブルへ移行できます。逆方向の移行では同じキーの複数行が `DuplicateKey` にならないか事前検証します。クラスタの契約比較では種別変更も `StopAll ["tables"]` の対象です。

## 2. 事前検証と本番切替

```fsharp
let convert source work output = task {
    let! check = plan.ValidateAsync(source)
    match check with
    | Error issues -> return Error issues
    | Ok report ->
        printfn "移行後の件数 %A" report.TargetRows
        return! plan.MigrateAsync(source, work, output)
}
```

`ValidateAsync` はファイルを生成せず、行の復号、変換、主キーの衝突、索引の射影、一意制約、複製版の応答を検査します。旧スキーマの不一致や入力破損の場合は `InvalidSource`、変換指定の不足は `MissingRule`、行の問題は `InvalidRow`、`DuplicateKey`、`UniqueViolation` として返ります。行番号は入力のテーブル名と符号化キー順で全表を通して1から数えます。最初の検証または移行で計画を凍結します。

[一意索引](queries.md)は版の指定が必須です。同じ名前と版の通常索引から切り替える場合も契約が変わります。既存行で衝突すると `MigrationIssue.UniqueViolation(table, index, ordinal)` が返り、移行先を公開しません。再開時は保存済みのバッチからも索引を構築して検査します。

1. 先に試験用バックアップを検証し、件数と業務上の不変条件を確認します。
2. 本番切替時はアプリケーションからの更新・再送・受領確認を止め、実行中の処理を完了させます。最後のバックアップを取り、その入力で改めて検証します。取得後に旧DBで確定した変更は自動転送されません。
3. `MigrateAsync` で変換します。出力は別ディレクトリで作成し、新版で再読して全行・履歴を照合した後に公開します。入力、作業先、出力は互いに独立したディレクトリを使います。出力は未作成または空にします。
4. 単体版は `Db.restoreAsync target output newDirectory`、複製版は `Cluster.restoreAsync newId members target newCommands output newDirectory` で復元します。複製版では旧クラスタを隔離し、別のクラスタIDを使います。
5. 復元後の行数、主キー、索引、在庫と予約数の合計、保存済みの応答を検証し、アプリ側で接続先を切り替えます。元DB、旧バックアップと `output` は切り戻しに備えて保管します。

## 3. 中断と再開

`MigrationOptions` の `RowsPerBatch` は既定で1,024行です。`CancellationToken` と `BatchesCompleted` による中断と進捗通知に対応します。入力と処理版、規則、移行先定義、バッチサイズを変えず、同じ作業先で `MigrateAsync` を再実行してください。完了済みのバッチはチェックサムを確認して再利用し、未完了分は再変換します。結果の `ResumedBatches` で再利用数を確認できます。

入力の検証と応答変換は再開時にも行います。検証だけを行う `ValidateAsync` は常に全行を変換します。キャンセル、作業先の不一致、再開ファイルの破損、出力先の競合などはタスクの例外になります。変換済みの行が作業先に残るため、データ本体と同様に保護します。バッチは再開単位です。メモリには入力、変換結果、再検証用のデータと索引が同時に載り得ます。

## 4. 複製版の契約と更新方法

```fsharp
open Squid.Cluster

let policy oldSchema oldCommands newSchema newCommands =
    let before = Cluster.contract oldSchema oldCommands
    let after = Cluster.contract newSchema newCommands
    Cluster.compareContracts before after
```

`Commands.versioned "orders" 1 2 commands` でコマンド版1、応答版2を宣言します。ハンドラーの意味が変わるときはコマンド版を上げます。既存の版なし形式からこの宣言へ移る場合も形式IDが変わります。

| 判定 | 切替方針 |
| --- | --- |
| `Rolling` | テーブル、索引、要求、応答の宣言が全て一致。通信・ログ形式と実際の処理の互換性も確認したうえで1台ずつ更新可能 |
| `StopAll changes` | 表、索引、コマンド、応答のいずれかが変わる。混在を避けて全ノードを停止し、別環境へ移行 |

判定は配備前に両方の定義を渡して行います。通信相手のバイナリや関数の意味を自動で比較する機能はありません。旧版で未対応のセッションログ形式など、ライブラリ自体の互換性は別途確認します。

Phase 11 以前の複製版から Phase 12 への切替では、構成の保存方式と通信時の構成データが変わります。アプリケーションの判定が `Rolling` でも全台を停止し、[旧版からの切替手順](membership.md#旧版からの切替と検証範囲)に従います。

- `Cluster.migrationPlan revision old oldCommands target newCommands` は応答の形式IDが一致し、旧・新双方で復号できる場合に保存済みの応答を引き継ぎます。
- 応答形式を変更する場合は `Cluster.migrationWithReplies revision old oldCommands target newCommands convertReply` を使います。旧GUID方式と未受領のセッション方式の成功応答を変換します。拒否理由、ダイジェスト、受領位置、失効記録を維持します。復元後は[旧セッションの新規発行を停止](backup.md#セッション方式の復元)します。
- 要求履歴にはコマンド本体がありません。応答履歴が残っている状態でのコマンド形式ID変更は `UnsupportedCommand` で拒否します。旧GUID履歴を保持するシステムでは同じコマンド形式を維持してください。未対応の応答形式は `UnsupportedReply`、復号や変換の失敗は `InvalidReply` として返します。

## 5. 切り戻し前の保全

新版の更新受付を止め、処理を完了させます。切替時に使った `output` を基準に、現在の状態を別のバックアップへ保存します。

```fsharp
let preserve (db: IDatabase) output destination =
    Migration.prepareRollbackAsync target output destination (fun path -> db.BackupAsync path)
```

複製版は最後の引数でリーダーの `node.BackupAsync path` を呼びます。保存したバックアップを再検証し、`Changes` に表別の追加・変更・削除件数を返します。比較は符号化した主キーと行を使います。主キー変更は削除と追加になります。保存内容は履歴を含む完全な状態で、基準バックアップと合わせて差分を確認できます。途中の個々の操作履歴までは再現しません。

**保全が失敗した場合は切り戻しを中止します。** 成功後も新版で確定した変更、クライアントの要求記録、外部処理を照合し、旧版に必要な差分の反映方法を決めてから接続先を戻します。旧版への自動逆変換や接続先の自動変更は行いません。

[移行試験](../tests/Squid.Tests/MigrationTests.fs)ではPhase 7の実データを使い、世代の異なるバックアップ、強制終了からの再開、破損拒否、3ノードへの復元、再送と切り戻しを検証しています。
