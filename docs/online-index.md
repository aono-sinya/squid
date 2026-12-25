# 単体版で稼働中に二次索引を追加する

`DefineOnlineIndex` で非一意の二次索引を宣言し、`BuildIndexAsync` で既存行を走査します。構築中も通常の読み取りと更新を続けられます。対象は単体版の `Memory` と `Durable` です。`DefineSet` の表と `DefineBag` の `Rows` に使えます。

## 最初の追加と次回起動

次の例では、既存の `items` 表に在庫数の索引を追加します。テーブル名・版・コーデックは既存のものに合わせてください。

```fsharp
open System
open System.Threading
open Squid

let schema = Schema()
let items =
    schema.DefineSet("items", Durable, 1, fst, Codec.orderedInt32,
                     Codec.pair Codec.int32 Codec.int32)
let byStock = schema.DefineOnlineIndex(items, "stock", snd, Codec.orderedInt32, 1)

let run directory = task {
    use! db = Db.openAsync schema directory
    use timeout = new CancellationTokenSource(TimeSpan.FromMinutes 5.)
    let! result = db.BuildIndexAsync(byStock, cancellationToken = timeout.Token)
    match result with
    | Ok () ->
        return db.Read(fun view -> view.FindRange(byStock, KeyRange.halfOpen 0 10, 100))
    | Error error -> return Error error
}
```

- 最初の追加時は、開いているDBと同じ `Schema` に後から `DefineOnlineIndex` を呼び出すこともできます。通常の表・索引の宣言は従来どおり開く前に行います。索引名は表内で一意、版は1以上です。
- 宣言は同じ `Schema` につき1回です。構築はDBごとに実行します。公開済みの索引に対して再び `BuildIndexAsync` を呼ぶと `Ok ()` が返ります。空の表でも公開済みと未構築を区別します。
- アプリケーションの次回起動時には、同じ索引名、版、射影、コーデックで **DBを開く前に** 宣言してください。未公開なら従来のDBを開けます。公開済みなら復旧した行から起動中に索引を再構築します。宣言漏れや版・形式IDの違いは起動時に拒否します。射影関数の意味の一致はアプリケーション側で保証します。
- 公開後は同じ契約の5引数の `DefineIndex` に切り替えても開けます。この場合、公開前のDBやバックアップでは契約が一致しません。移行中は `DefineOnlineIndex` を使うと両方を扱えます。
- `Db.openMemory` は開くたびに空から始まるので、その都度構築してください。永続DB内の `Memory` 表は再起動で行を失います。バックアップの対象は永続表（`Durable` と `Disk`）です。`Disk` 表には索引を追加できません。

## 構築中の読み書き

`BuildIndexAsync` が返すタスクを保持して、他の要求の処理を続けられます。完了を待つ間に検索が必要なら、通常の読み取りで全件走査を使えます。

```fsharp
let findStock (db: IDatabase) count =
    match db.Read(fun view -> view.Find(byStock, count)) with
    | Error (IndexNotReady _) ->
        db.Read(fun view -> view.Scan items |> Array.filter (fun (_, n) -> n = count))
    | result -> result
```

この例の2回の `Read` は別の時点を参照します。単一のスナップショットが必要な処理では、開始前に構築完了を待つか、最初から全件走査を選びます。`Find`、`FindRange`、`OpenIndexCursor` は未公開の索引に `IndexNotReady(table, index)` を返します。公開前に開始した読み取りは、公開後も元のスナップショットを参照します。トランザクション内の未公開索引へのアクセスは `Failed (IndexNotReady ...)` になり、例外を捕捉してもその更新は確定しません。

| 結果 | 対応 |
| --- | --- |
| `Ok ()` | 通常の検索、範囲検索、カーソルで利用できます。以降の変更は既存の二次索引と同じ経路で反映します |
| `Error Busy` | 同じDBで別の構築が進行中です。DBごとに同時に1本までです |
| `Error InvalidTable` / `Error (InvalidUsage ...)` | スキーマの所有者を確認し、`DefineOnlineIndex` のハンドルをDBコールバックの外から渡します |
| `Error (CodecError ...)` | 射影や符号化に失敗しました。修正後に再試行できます。構築中に確定した行は残ります |
| `OperationCanceledException` | 未公開の作業を破棄しました。新しいトークンで同じハンドルを使って再構築できます |
| `Error Closed` / `Error (StorageError ...)` | 終了中または永続化の失敗です。DBを閉じて原因を解消し、同じ宣言で開き直して構築を再実行します |

## 公開と復旧の仕組み

1. 確定済みの行を取得すると同時に、対象表で変更された主キーの記録を開始します。WALに同期する前の変更、失敗・取り消しになった変更は含みません。
2. 別タスクで行を走査し、公開前の索引を構築します。差分は主キーごとにまとめ、前のスナップショットと新しい確定行から古い所属を外し、新しい所属に加えます。追加・削除・再挿入や同一キーの繰り返し更新に対応します。
3. 未反映の主キーが64件を超える間は、差分の取り込みも別タスクで繰り返します。最後は書き手が先行するグループコミットの同期、最大64件の差分反映、公開を順に実行します。この区間では後続の更新が待ちます。読み取りは従来の確定済み状態を参照できます。
4. 永続DBでは世代・スナップショット・WALを維持し、既存の版付き索引と同じ契約を記録する `squid.manifest` を同期して置き換えます。索引本体は行から再生成できるので、全行を保存し直す必要はありません。索引追加だけではWALの連番は進みません。バックアップは取得時点の確定行と公開済み定義を一緒に保存します。
5. 切り替え前に強制終了すると未公開のままです。切り替え後なら公表済みの定義を使って起動時に再構築します。中断した走査は先頭からやり直します。キャンセルは行や差分の処理中と公開開始前に確認します。公開処理の開始後は完了を優先します。

## 運用上の制約

- 索引本体に加え、走査中の旧スナップショットと変更された主キー集合のためにメモリを使用します。異なるキーへの変更が差分反映を上回り続けると完了が遅れます。タイムアウトを設定し、必要に応じて更新の少ない時間帯に再実行してください。
- 射影とコーデックには、同じ入力に同じ結果を返す短い処理を使います。内部でのDB呼び出しはできません。実行中のユーザー関数を強制終了できないため、長い外部I/Oや待機はキャンセルと終了処理も遅らせます。
- 公開済み索引の削除・置換、一意索引の追加には[移行](migration.md)を使います。複製版ではオンライン宣言を受け付けません。通常の版付き索引とクラスタの移行手順を使います。
- `ISchema` と `IDatabase` にメンバー、`DbError` に `IndexNotReady` が加わりました。独自の実装や網羅的なパターンマッチがある場合は更新してください。

## 再現手順

```powershell
dotnet build squid.slnx -c Release -m:1
dotnet fsi --define:RELEASE samples/OnlineIndex.fsx
dotnet test tests/Squid.Tests -c Release --no-build --filter FullyQualifiedName~OnlineIndexTests
```

[サンプル](../samples/OnlineIndex.fsx)は専用の一時ディレクトリに5万行を作り、索引の構築中に在庫数を更新します。公開後と再起動後に全32バケットを全件走査と照合します。[自動テスト](../tests/Squid.Tests/OnlineIndexTests.fs)では走査と差分反映を個別に停止して更新を挟み、別プロセスを管理ファイルの置き換え前後で停止して復旧を確認します。
