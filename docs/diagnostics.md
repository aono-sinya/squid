# 診断情報とシステムイベント

## 応答できるか、更新を受け付けられるか

[予約サンプル](../samples/Squid.Reservations/Rpc.fs)のヘルスチェックはすべてGETで呼び出します。読み取り用または更新用のBearerトークンが必要です。未認証の要求は401になります。

| パス | 調べること | 判定方法 |
| --- | --- | --- |
| `/health/live` | HTTPプロセスが応答するか | 認証後に200を返します。Raftには問い合わせません |
| `/health/local` | 接続先のノードの状態 | `node.LocalStatus` の役割、既知の確定位置、適用位置、遅れ、待機数、エラー件数を200で返します |
| `/health/ready` | このノードで最新状態に基づく業務処理を開始できるか | `node.CheckReadinessAsync()` が成功すると200。フォロワー、過半数喪失、キュー満杯、期限切れなどでは503です |

```powershell
$headers = @{ Authorization = "Bearer $env:SQUID_READ_TOKEN" }
Invoke-RestMethod -Uri http://127.0.0.1:18400/health/local -Headers $headers
```

`ApplyLag` はローカルで把握した `CommittedIndex` と `AppliedIndex` の差です。分断中には両方の値が止まるため、0でも最新性は保証されません。指定した構成への追従を調べる場合は、リーダーの `GetMembershipAsync()` と各ノードの `WaitForCatchUpAsync` を使います。

`CheckReadinessAsync()` は通常の受付制御、リーダー権限、強い読み取りバリア、ログ適用、構成の確認を経ます。確認直後にリーダーが変わることもあります。業務データの読み取りは引き続き `ReadAsync` を使用してください。フォロワーが503を返すのは正常です。再起動判定には生存確認を使い、過半数確認の頻度は業務キューへの負荷を見て調整します。

## イベントを購読する

```fsharp
open System.Threading
open Squid
open Squid.Cluster

let watchDatabase (db: IDatabase) (token: CancellationToken) = task {
    match db.SubscribeSystem(capacity = 32) with
    | Error e -> printfn "購読開始失敗 %A" e
    | Ok subscription ->
        use feed = subscription
        let mutable reading = true
        while reading do
            match! feed.ReadAsync(token) with
            | Error Closed -> reading <- false
            | Error e -> failwithf "%A" e
            | Ok item ->
                if item.ResyncRequired then
                    printfn "欠落 %d件、現在の状態 %A" item.Missed db.Status.State
                match item.Event with
                | DatabaseEvent.CheckpointFailed(automatic, _) ->
                    printfn "チェックポイント失敗、自動実行 %b" automatic
                | DatabaseEvent.Stopped reason ->
                    printfn "停止、障害あり %b" reason.IsSome
}

let probe (node: ClusterNode<'Command,'Reply>) = task {
    let local = node.LocalStatus
    let! ready = node.CheckReadinessAsync()
    return local.Role, local.ApplyLag, ready
}
```

| 購読先 | 通知 | 欠落時に確認する情報 |
| --- | --- | --- |
| `db.SubscribeSystem()` | `DatabaseEvent.CheckpointFailed(automatic, error)`、`Stopped reason` | `db.Status.State`、`db.Status.Durability` |
| `node.SubscribeSystem()` | `ClusterEvent.RoleChanged role`、`MemberAdded address`、`MemberRemoved address`、`Stopped reason` | `node.LocalStatus`、`GetMemberProgressAsync()`。確定済みの構成はリーダーで `GetMembershipAsync()` |

- 購読開始後の通知だけを保持します。購読してから現在の状態を取得すると、初期状態を取得する間の変化も観測できます。通知と状態取得の間に同じ遷移を観測する場合があります。
- 各購読の `Sequence` は1から始まります。容量は既定64件、最小1件です。満杯のときは古い順に捨て、次の受信時に `Missed` と `ResyncRequired` で通知します。`OccurredAtUtc` は発生元の時刻です。ノードをまたぐ順序は保証しません。
- `ReadAsync` は1購読につき同時に1回だけ使えます。キャンセル後も購読を続けられます。待たずに取り出す `TryRead()` は未着なら `Ok None`、並行読み取りは `Error Busy`、終了後に読み切ると `Error Closed` を返します。
- 正常停止の理由は `None` です。単体のストレージ障害時は停止理由に `DbError`、クラスタの停止処理が失敗した場合はエラー文字列が入ります。機密を含む可能性があるため、詳細をそのまま外部公開しないでください。障害によるプロセス強制終了時には停止通知が届かない場合があります。
- メンバーの追加・除外は各ノードのRaftが観測したローカルの変化です。構成操作の成功は[変更手順](membership.md)に従って確認します。通常のノード停止による通信相手の解放は除外通知から省きます。

## メトリクス

[計測実装](../src/Squid/Metrics.fs)は .NET の `Meter` 名 `Squid` を使います。すべてプロセス内で集計し、要求ID、主キー、アドレス、例外メッセージをタグに使いません。

| ヒストグラム名 | 区間・値 |
| --- | --- |
| `squid.writer.queue.wait` / `squid.cluster.queue.wait` | 単体の更新キュー、クラスタの受付後の待機 |
| `squid.writer.callback.duration` / `squid.cluster.callback.duration` | 更新関数の実行とトランザクションの最終検証 |
| `squid.wal.append.duration` / `squid.wal.sync` | WALフレームの追記、ディスク同期 |
| `squid.wal.group.size` | 同期に成功した1グループの永続更新件数 |
| `squid.checkpoint.duration` | 単体版で成功したチェックポイントの所要時間 |
| `squid.cluster.barrier.wait` / `squid.cluster.replication.wait` | 強い読み取りバリア、ログ複製の呼び出し |
| `squid.cluster.apply.wait` | 上記の後でローカルのログ適用を待つ時間 |
| `squid.cluster.snapshot.write.duration` / `squid.cluster.snapshot.restore.duration` | Raftスナップショットの書き出しと復元処理 |

ヒストグラムは `double` 型で、グループ件数以外はミリ秒です。同じ要求で複数回測る区間や、再送で実行を省く区間があるため、各区間のp99の和は要求全体のp99になりません。

| カウンター名 | 加算条件 |
| --- | --- |
| `squid.writer.queue.rejected` | 単体のキュー満杯による `Busy` |
| `squid.writer.commit.unknown` | WAL追記・同期障害で `CommitUnknown` になった要求の件数 |
| `squid.checkpoint.failed` | 手動・自動チェックポイントの失敗 |
| `squid.cluster.queue.rejected` / `squid.cluster.queue.timeout` | `QueueFull` / `QueueTimeout` |
| `squid.cluster.no_quorum` / `squid.cluster.outcome.unknown` | `NoQuorum` / `OutcomeUnknown` として終了したノード側の要求 |

カウンターは `int64` 型です。クラスタの直近の起動以降の件数は `node.LocalStatus` の `QueueRejections`、`QueueTimeouts`、`NoQuorumFailures`、`UnknownOutcomes` からも直接取得できます。`NotLeader` やクライアント側での応答消失は `NoQuorum` や `OutcomeUnknown` に加算しません。

計測先の処理は容量8,192件の共有キューを経て非同期に実行します。遅いリスナーは他の計測も遅らせます。満杯のときは新しい計測を捨て、累計を `MetricDelivery.droppedCount()` で取得できます。リスナー内の例外は配信側で捕捉します。この累計にはリスナーが例外を出した回数は含みません。短時間の計測では終了前に `do! MetricDelivery.flushAsync token` を呼び、処理済みの範囲を揃えます。必ず期限を設定し、リスナー内からの待機は避けてください。この操作でDBのログ同期は行いません。

## 購読の有無による処理量とp99の比較

WindowsのReleaseビルドで次のコマンドを3回実行しました。各回とも購読あり・なしで1,000件ずつ予熱した後、実行順を交替しながら3組を測定します。

```powershell
dotnet run -c Release --project benchmarks/Squid.Benchmarks -- --diagnostics
```

単体の永続テーブルに1万行を入れ、8ワーカーで同一キーまたは別々のキーを計4,000回更新しました。グループの上限は8件です。購読ありでは `MeterListener` を有効にして `SubscribeSystem()` も開始します。通常の更新ではシステムイベントは発生しないため、大量の通知を処理する費用は含みません。計測キューの排出待ちは測定区間の外です。

各値は9回の中央値、括弧内は最小値〜最大値です。p99は各回の要求単位で計算しました。

| 更新先 | 購読 | 処理量（件/秒） | p99（ms） | 割り当て（バイト/件、中央値） |
| --- | --- | ---: | ---: | ---: |
| 同一キー | なし | 16,833（6,435〜19,190） | 0.7759（0.6357〜2.2581） | 6,376 |
| 同一キー | あり | 17,829（14,966〜18,742） | 0.7633（0.6041〜0.8219） | 6,488 |
| 別々のキー | なし | 15,299（6,252〜17,780） | 0.8737（0.6856〜2.4110） | 6,575 |
| 別々のキー | あり | 16,360（14,450〜17,565） | 0.7620（0.6132〜0.9682） | 6,675 |

購読時の割り当ては1件あたり約100〜112バイト増えました。処理量とp99は購読ありの中央値が良好でしたが、実行ごとの変動幅が大きく、購読による高速化とは判断できません。購読時のWAL同期は同一キーで500回、別々のキーで500〜501回でした。グループ件数の総和は毎回4,000件で、計測キューからの欠落はありませんでした。

## 導入時の注意

WAL・バックアップ・Raftの保存形式は維持しています。独自に `IDatabase` を実装している場合は `SubscribeSystem` の実装が必要です。`LocalNodeStatus` を直接生成している場合は追加フィールドに対応し、利用側を再ビルドしてください。旧来のメトリクスを購読中のアプリケーションでは、コールバックが更新処理とは異なるスレッドで遅れて実行される点に注意してください。
