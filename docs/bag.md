# 複数行テーブルとセーブポイント

[サンプル](../samples/Bag.fsx)では定員2人のチームに4回の参加申し込みを処理します。Akiの1回目とRenの参加が成功し、Akiの重複申し込みと満員後のMeiの参加だけを取り消します。確定後のメンバーは2人、空席は0です。Meiはユーザー名の二次索引にも残りません。

```powershell
dotnet build src/Squid
dotnet fsi samples/Bag.fsx
```

## 同じキーに複数の行を持たせる

チーム名から所属メンバー全員を引くには `DefineBag` を使います。同じチーム内でも行の内容が違えば複数の行を保持できます。

```fsharp
open Squid

type Membership = { Team: string; User: string }

let schema = Schema()
let members =
    schema.DefineBag("members", Memory, 1, (fun m -> m.Team),
                     Codec.string, Codec.json<Membership>)
let byUser =
    schema.DefineIndex(members.Rows, "user", (fun m -> m.User), Codec.string, 1)
let aki = { Team = "blue"; User = "Aki" }
```

| 操作 | 結果 |
| --- | --- |
| `tx.Add(members, aki)` | 追加できれば `true`。同じ行が存在すれば `false` |
| `v.GetAll(members, "blue")` | チーム内の全行を、符号化した行のバイト列の辞書順で返す。該当なしは空配列 |
| `tx.DeleteObject(members, aki)` | 指定した行だけを削除。行が存在したときだけ `true` |
| `tx.DeleteAll(members, "blue")` | 同じチームの行を全て削除し、削除件数を返す |
| `v.Find(byUser, "Aki")` | Akiが所属するチームの行を取得 |

`BagTable<'Key,'Row>` の `Rows` は、論理キーと行全体を組にした `Table<'Key * 'Row,'Row>` です。`Scan`、`Range`、`OpenCursor`、`DefineIndex`、`DefineUniqueIndex`、`Subscribe`、`MigrationPlan.Transform` などではこのプロパティを渡します。例えば `v.TryGet(members.Rows, ("blue", aki))` で個別の行を検索できます。変更通知の削除キーにも組が含まれるため、どの行が消えたかを区別できます。`TableRows` は異なる行の数を表します。

同一性は論理キーと行全体の符号化結果で決まります。行に役職を追加した場合、同じ人でも役職の異なる行は別の行です。既存行を置き換えるには同じトランザクション内で旧行を `DeleteObject` してから新しい行を `Add` します。チームとユーザーの組だけを一意にしたいときは、その組の一意索引を登録できます。

### 保存形式と移行

- キーと行には決定的で異なる値を区別できるコーデックを使います。復号後に再符号化しても同じバイト列になることが必要です。プロパティ順、文字列の正規化、既定値の省略などが変わる場合は、形式IDやテーブル版を更新して[移行](migration.md)します。
- 主キーに行のバイト列が入るため、行データはキーと値の両方に含まれます。大きな行や一括削除では、メモリ使用量や1回の変更集合の64 MiB上限に注意してください。`GetAll` は該当する行を配列で返します。
- `set` と `bag` の種別を永続メタデータ、バックアップ、クラスタ契約で照合します。旧 `set` から移すときは `plan.Transform(oldTable, members.Rows, convert)` を使います。逆方向に移すときに複数の行が同じ移行先キーを持つ場合、事前検証で `DuplicateKey` を返します。

## セーブポイントで一部だけを取り消す

```fsharp
let tryJoin (tx: ITransaction) entry =
    tx.Savepoint(fun part ->
        if not (part.Add(members, entry)) then Error "already registered"
        elif part.GetAll(members, entry.Team).Length > 2 then Error "team full"
        else Ok ())
```

`Savepoint` は同期コールバックを受け取り、内部の `Result` を返します。外側で結果を確認し、続行するか全体を取り消すかを選べます。

| 内側の結果 | 外側への影響 |
| --- | --- |
| `Ok value` | 内側の変更を外側の作業状態に反映する。外側が中止すれば全て破棄される |
| `Error reason` | 内側と、その中で成功したセーブポイントの変更を破棄する。外側ではそれ以前の作業を続行できる |
| DB操作の失敗、コールバックから送出された例外 | 外側の更新全体が失敗する。DB操作の例外を捕捉しても失敗の記録は残る |

内側では引数の `part` を使います。外側の `tx` は内側の実行中には使えません。コールバックが終了したら `part` は失効します。セーブポイントの中でさらに `part.Savepoint` を呼べます。`db.Transact` を内側から直接呼ぶ操作は引き続き禁止です。

一意制約の判定、WALの追記、Raftへの提案、変更通知は一番外側の更新を確定する段階で行います。内側で一時的に一意制約に違反しても、外側が成功を返す前に解消できます。取り消した範囲のOutboxも破棄されます。外部への送信や通常の変数の書き換えは取り消せないため、送信が必要な場合は[Outbox](changes.md)を使います。

## 条件付き更新と加算

```fsharp
type Seats = { Team: string; Free: int }

let reserve (tx: ITransaction) (seats: Table<string,Seats>) team =
    tx.UpdateIf(seats, team,
                Option.exists (fun s -> s.Free > 0),
                Option.map (fun s -> { s with Free = s.Free - 1 }))

let release (tx: ITransaction) (seats: Table<string,Seats>) team =
    tx.Increment(seats, team, 1, (fun s -> s.Free), (fun s n -> { s with Free = n }))
```

- `UpdateIf` の判定関数と更新関数は現在の行を `option` で受け取ります。判定が偽なら更新関数を呼ばず `false` を返します。真なら更新関数の結果を反映して `true` を返します。`Some row` は挿入または置換、`None` は削除です。判定に `Option.isNone` を使えば未登録の場合だけ挿入できます。
- 主キーを変える更新は `InvalidUsage` です。判定関数、更新関数、加算の読み書き関数からはビューを再操作できません。
- `Increment` は既存行に差分を加え、新しい値を `Some` で返します。行がなければ `None` です。負の差分も使えます。`int` や `int64` のオーバーフローは `CallbackFailed` に含まれる `OverflowException` として更新全体を中止します。
- いずれの操作も通常の `Transact` またはクラスタのコマンド内で実行します。同じ要求を再送する場合、クラスタでは同じ要求IDとコマンドを使います。単体版で `CommitUnknown` の後に加算を繰り返す場合は、先に業務キーなどで処理済みか照合してください。
