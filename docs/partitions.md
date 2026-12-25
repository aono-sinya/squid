# テナント単位の分割配置

店舗ごとに在庫と注文を一緒に更新する例を考えます。各店舗の状態を1個のレコードにまとめ、店舗IDをテナント名にします。東京店の更新をグループA、大阪店の更新をグループBで並行して確定できます。店舗間の送金など、両方の状態を必ず同時に変更する処理がある場合は同じテナントに含めるか、[通常のクラスタ](cluster.md)を使ってください。

## 試す

リポジトリ直下で実行します。[サンプル](../samples/Partitions.fsx)はループバック用のポートと一時ディレクトリを自動で確保します。

```sh
dotnet build squid.slnx -m:1
dotnet fsi samples/Partitions.fsx
```

```text
east v1 -> v2, first 10, retry 10, balance Some 10, west 7
```

3ノードのグループを2つ起動し、`east` をAからBへ移動します。移動中に `east` への追加更新が拒否され、`west` への加算は成功します。移動先が返す初回の応答と残高を検証してから6ノードを終了します。

## 1. 状態と更新を定義する

アプリから `src/Squid.Cluster/Squid.Cluster.fsproj` を参照し、`Squid` と `Squid.Cluster` を開きます。次の例で `a` は配置台帳を持つグループの固定GUIDです。台帳のグループにもテナントを置けます。

```fsharp
let model =
    PartitionSchema(a, 1, Codec.int32, Codec.int32, Codec.int32,
        fun tenant balance delta ->
            let next = defaultArg balance 0 + delta
            if next < 0 then Error "negative"
            else Ok (Some next, next))
```

3つのコーデックは順に状態、コマンド、応答を表します。更新関数はテナント名、現在の状態、コマンドを受け取ります。初期状態は `None` です。`Ok (None, reply)` は状態だけを消去し、配置と再送用履歴は残します。`Error reason` は業務上の拒否として記録されます。

- 更新関数は決定的にし、外部への送信、別DBの変更、現在時刻や乱数への依存を避けます。確定前にリーダーが交代すると再実行される場合があります。
- すべてのノードとクライアントで、台帳ID、更新関数の版、各コーデックの `FormatId` と意味を一致させます。レコードの形式は `Codec.versioned` などで識別します。互換性のない契約を混在させると起動時または通信時に拒否されます。
- 既存テーブルを自動分割する機能はありません。このAPI専用に新規のグループを用意します。テナント名は大文字小文字を区別し、UTF-8で1〜256バイトです。空白のみの名前は使えません。

## 2. グループを起動する

グループごとに別の固定GUIDと初期メンバー3台または5台を用意します。各レプリカに固有の保存先を割り当て、再起動時にも同じ設定とデータを使います。以下の `local` と `members` は自ノードの `IPEndPoint` と、そのグループ内のメンバー一覧です。

```fsharp
let options = Cluster.options groupId directory local members
let! node = model.StartAsync options
```

終了時は `IAsyncDisposable.DisposeAsync()` を待ちます。グループの過半数とリーダーが必要です。`IsLeader` は接続先候補の選択に、`CheckReadinessAsync()` は受付確認に使います。サンプルでは全ノードが同じプロセス内にあります。

```fsharp
let leader group =
    nodes |> Seq.tryFind (fun (n: PartitionNode) -> n.GroupId = group && n.IsLeader)
let app = PartitionClient(model, leader)
```

別プロセス間では `PartitionClient<int,int,int>.FromTransport(model, transport)` に `Guid -> byte[] -> Task<Result<byte[],ClusterError>>` を渡します。アプリがグループIDから現在のリーダーを解決し、その `PartitionNode.DispatchAsync(frame)` へバイト列を変更せずに渡し、結果をそのまま返します。接続先の許可リスト、期限、認証・認可、暗号化は通信側で実装します。送信後に更新の成否が分からなくなったら `OutcomeUnknown` を返します。

**`DispatchAsync` は信頼済みの管理用通信専用です。** フレームは配置の確定や状態の移送も指示できます。外部利用者から受け取ったバイト列を直接渡さないでください。公開APIでテナントへの権限を確認し、業務更新と管理操作を分けます。Raftノード間もループバック以外では[相互TLS](sessions.md)が必要です。

## 3. 割り当て、更新、結果照会

次の例の `require` は[サンプル](../samples/Partitions.fsx)と同じく失敗時に例外で終了する補助関数です。運用時は `PartitionError` を処理してください。

```fsharp
let! original = require (app.AssignAsync("east", a))
let id = Guid.NewGuid()
let! replies = require (app.ExecuteBatchAsync(id, ["east", 10; "east", -3]))
let! current = require (app.ReadAsync "east")
let! saved = require (app.LookupBatchAsync("east", id))
// replies = [10; 7], current = Some 7, saved = Some [10; 7]
```

- 初回の割り当ては版1です。通常は `GetPlacementAsync("east")` で版と所有者を確認します。未割り当ての `UnknownTenant` と、割り当て済みで状態が空の `Ok None` は区別できます。
- 1件の場合は `ExecuteAsync(tenant, id, command)` と `LookupAsync(tenant, id)` を使います。要求IDはテナント内で一意な空でないGUIDを送信前に記録してください。
- 一括処理は記載順に実行し、1件でも業務上の拒否があれば全件を取り消し、拒否理由を保存します。同じグループにある場合も、異なるテナント名が混じると通信やコマンドの符号化の前に `CrossPartition` になります。
- 同じテナント、ID、符号化済みの内容なら初回の結果を返します。別内容なら `RequestConflict` です。履歴照会は成功時に `Ok (Some ...)`、拒否時に `Error (Rejected reason)`、履歴がなければ `Ok None` を返します。未確定の要求が後で確定する可能性があるため、照会で見つからなくても新しいIDに替えないでください。

## 4. 移動と障害時の再開

```fsharp
let! expected = require (app.GetPlacementAsync "east")
let! moved = require (app.MoveAsync(expected, b))
```

管理側で途中停止する場合は `MoveAsync` の代わりに `BeginMoveAsync(expected, b)` で旧所有者の書き込み停止まで待ち、`ResumeAsync("east")` で続行します。配置版はテナント単位です。Raftの任期やメンバー構成の版とは独立しています。

| 順序 | 確定する内容 | 中断時の動作 |
| --- | --- | --- |
| 1 | Bの疎通と契約を確認し、台帳上で現在の所有者Aと版vが一致すれば移動先Bを予約する | 台帳が移動中なら新規の経路取得は `Moving`。Aで停止前に確定した更新は移送に含む |
| 2 | Aの業務更新と同じRaftログで版vを停止する | 古い配置を持つ利用者もAへの新しい書き込みを確定できない |
| 3 | Aの停止済み状態と全応答履歴をBに版v+1として一括保存する | 同じ版への再送で状態を上書きしない |
| 4 | Aから状態と移送用履歴を削除し、旧版の利用を拒否する記録を残す | 削除済みならBへの保存が確定済みなので、再開時に空の状態を送らない |
| 5 | 台帳をBの版v+1に確定する | 以後はBへ送る。Aに戻す場合も新しい版を発行する |

台帳の予約後は同じ移動先へ進めます。中止や別の移動先への変更はできません。障害時には必要なグループの過半数と通信を復旧し、管理クライアントから `GetPlacementAsync` で確認して `ResumeAsync` を呼びます。初回割り当ての途中でも同じ手順です。安定した配置での `ResumeAsync` はその配置を返します。各グループを独立して過去の状態に戻したり、同一IDの空のグループを作り直したりすると所有権の保証が失われます。複数グループの一括復元は未対応です。

クライアントは安定した配置を記憶します。通常の読み書きは台帳への問い合わせを省きます。古い版やリーダー交代を検出すると台帳を確認して1回再試行します。`Moving` が返ったら移動完了後に同じ要求を再送します。管理操作で `StalePlacement` が返ったら最新の配置を確認してください。`GroupError(_, OutcomeUnknown)` の場合は履歴照会または同一ID・同一内容の再送で結果を確かめます。

## 容量と検証

移送を1回のRaft更新に収めるため、テナントごとに符号化した状態と全業務履歴の合算を16 MiBまでとします。履歴は1要求につき160バイト、テナント名のUTF-8長の3倍、保存する応答の長さを合算します。入力も長さ情報を含め1バッチ16 MiBまでです。上限を超えると `CapacityExceeded` となり業務状態は変わりません。拒否結果も履歴を消費し、移動しても空きは増えません。

履歴の自動削除やセッションの受領確認には対応していません。各グループのRaft側にもGUID要求の履歴が残り、移動だけでは解放されません。`node.LocalStatus` でグループの履歴件数と応答量を確認し、必要な更新回数が上限内に収まるか事前に評価してください。

[自動試験](../tests/Squid.Tests/PartitionTests.fs)はローカルTCPで2グループを起動し、移動の各段階で通信障害や応答消失を挟み、永続データから再開します。

```sh
dotnet test tests/Squid.Tests --filter FullyQualifiedName~PartitionTests
dotnet build squid.slnx -c Release -m:1
dotnet fsi --define:RELEASE samples/Partitions.fsx --measure
```

計測では2テナントを同じグループに置いた場合と別々に置いた場合を比較します。テナントごとに50回の準備更新後、各500回を2並列で実行し、最後に両方の値を検査します。

2026年12月25日にWindowsの1台で、.NET SDK 10.0.402とRelease版ライブラリを使って3回実行しました。単位は両テナント合計の確定更新数/秒です。

| 配置 | 1回目 | 2回目 | 3回目 | 中央値 |
| --- | ---: | ---: | ---: | ---: |
| 1グループに集約 | 581 | 576 | 584 | 581 |
| 2グループに分散 | 919 | 957 | 958 | 957 |

この条件で中央値は約1.65倍でした。どちらも6ノードを同一プロセスで起動し、グループ内の複製はローカルTCP、クライアントからリーダーへの呼び出しはプロセス内です。1グループの測定を先に実行しています。実機間の通信、負荷の偏り、大きな状態の移動はこの値に含みません。
