# 範囲検索とページ読み取り、一意制約

[サンプル](../samples/Queries.fsx)は価格が255円と256円の商品を登録し、読み取りの途中で片方を350円に変更します。2ページ目には変更前の256円が返ります。新しい検索では200円以上300円未満の商品は1件になります。

```powershell
dotnet build src/Squid
dotnet fsi samples/Queries.fsx
```

## 1回の読み取りで完結する処理

`Read`、`ReadAsync`、`Transact`、クラスタのコマンド内で次の操作を使えます。更新中はその時点までの書き込みも見えます。件数は正の整数で、0以下は `InvalidUsage` になります。

| 操作 | 返すもの |
| --- | --- |
| `v.Scan(products, 20)` | 従来の `Scan` と同じ順序で先頭から最大20行 |
| `v.Fold(products, 0, fun sum p -> sum + p.Price)` | 全行を順に処理した集計値。全件の配列を作らずに集計できる |
| `v.Choose(products, 5, fun p -> if p.Price < 300 then Some p.Code else None)` | 条件を満たす最大5件の商品コード。5件集まった時点で処理を終える |
| `v.Range(products, KeyRange.closed -1 256, 50)` | 主キーが範囲内の最大50行 |
| `v.FindRange(prices, KeyRange.halfOpen ("fruit", 200) ("fruit", 300), 10)` | 部門と価格の複合索引で該当する最大10行 |

`Fold` と `Choose` の関数は同期的に実行します。関数内から同じビューを再操作すると `InvalidUsage`、関数自体が例外を送出すると `CallbackFailed` になります。条件に合う行が少ない場合、`Choose` は全行を調べることがあります。

## キーの並びと範囲

`Range` と `FindRange`、対応するカーソルは符号化したバイト列の辞書順を使います。索引値が等しい行の順序は `Find` と同じ主キー順です。従来の `Scan`、`Find` と、`Fold`、`Choose` の主キー順はキーのバイト数が短いものから始まり、同じ長さならバイト列の辞書順です。例えば文字列キーの `"b"` と `"aa"` では、`Scan` は `"b"`、`Range` は `"aa"` を先に返します。

- `KeyRange.all` は全範囲、`KeyRange.closed a b` は両端を含み、`KeyRange.halfOpen a b` は上端を除きます。下端が上端を超える場合は空配列を返します。
- `{ Lower = Bound.Exclusive 255; Upper = Bound.Unbounded }` のように両端を個別に指定できます。`Bound.Inclusive` は境界を含みます。
- `Codec.orderedInt32` と `Codec.orderedInt64` は符号ビットを反転し、上位バイトから保存します。負数も含めて整数の大小とバイト列順が一致します。`Codec.int32` は従来のリトルエンディアンのままです。既存の主キーを変更するときは[移行計画](migration.md)で `plan.Transform(oldTable, newTable, id)` を指定し、キーを再生成します。
- `Codec.pair Codec.string Codec.orderedInt32` は文字列と整数の組を順に比較します。先頭成分内の0バイトをエスケープして区切るため、接頭辞やNUL文字を含む文字列も使えます。文字列比較はUTF-8のバイト順です。入れ子にすると3項目以上の組も表現できます。

## 複数回に分ける場合

`db.OpenCursor(products, KeyRange.all)` または `db.OpenIndexCursor(prices, range)` は、開始時点の確定済みデータを保持する `IReadCursor<_>` を返します。`ReadPage 100` の結果が `Ok page` なら `page.Items` を処理し、`page.HasMore` が真の間だけ次のページを要求します。該当行がない場合は空配列と `HasMore = false` が返ります。次の1行は継続判定のために参照し、そのページを読むまで復号しません。

- `use` で保持し、途中で打ち切る場合も破棄します。最終ページ、破棄、期限切れ、復号エラーで保持枠を解放します。その後の読み取りは `CursorExpired`、DBやノードの終了後は `Closed` です。同じカーソルへの並行読み取りは `Busy`、0以下のページサイズは `InvalidUsage` となり、読み取り位置は進みません。
- `DatabaseOptions.Cursors` と `NodeOptions.Cursors` の既定値は1つのDBまたはノードあたり同時64件、開始から1分です。ページを読んでも延長しません。上限到達時は `CursorLimitReached` を返します。使用数は `db.Status.ActiveCursors` または `node.LocalStatus.ActiveCursors` で確認できます。
- 例えば `{ DatabaseOptions.Default with Cursors = { Capacity = 8; Lifetime = System.TimeSpan.FromSeconds 30. } }` を `Db.openMemoryWithOptions` または `Db.openAsyncWithOptions` に渡します。更新が多いと古い版の保持でメモリ消費が増えます。件数上限は保持バイト数を保証しません。
- 以前のコードで `DatabaseOptions` や `NodeOptions` の全フィールドを直接指定していた場合は、`Cursors = CursorOptions.Default` を加えます。`DatabaseOptions.Default` または `Cluster.options` からのレコード更新なら既定値が入ります。
- クラスタの `OpenCursorAsync` と `OpenIndexCursorAsync` は開始時にリーダーで過半数の確認とログ適用待ちを行います。その後は開いたノードのメモリ上にある同じ版を読み続けます。リーダー交代後もこの版は更新されません。ノード再起動後の継続や別ノードへの引き継ぎには対応していません。

## 一意索引

`schema.DefineUniqueIndex(products, "code", (fun p -> p.Code), Codec.string, 1)` のように正の版を指定します。複合キーにも使えます。同じ索引値のバイト列を異なる主キーで共有できません。

トランザクション途中では一時的な重複を許すため、2行の値を1回のトランザクションで交換できます。成功を返す時点で重複が残ると単体版は `Failed (UniqueViolation(table, index))`、複製版は `LocalError (UniqueViolation(table, index))` になります。行と索引を公開せず、WALやRaftログに変更を書き込みません。複製版の要求履歴にも残りません。業務上の拒否として結果を記録したい場合はコマンド側で事前に `Find` し、理由を付けて `Error` を返します。

既存の永続データに一意索引を追加する場合は `MigrationPlan.ValidateAsync` で重複を調べます。競合した行は `MigrationIssue.UniqueViolation(table, index, ordinal)` で報告されます。稼働中の追加は単体版の[非一意二次索引](online-index.md)に限ります。
