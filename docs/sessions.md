# クラスタクライアントと再送保証

## 使い分け

従来の `ExecuteAsync(requestId, command)` では、同じGUIDと同じ内容で元の結果を取得できます。`LookupAsync(requestId)` はハンドラーを実行せず、過半数確認後に応答を照会します。従来の履歴は全件保持します。

長期稼働するクライアントではセッションを使います。呼び出し元でセッションID、連番、コマンドと応答を永続化します。業務上の拒否も連番を1つ消費します。セッションごとに発行者を1つに絞り、1から順に送ってください。

```fsharp
open System
open System.Threading.Tasks
open Squid.Cluster

// id はクライアントの永続記録から取得し、再試行でも同じ値を使う。
let first (client: ClusterClient<int,int>) id (save: SessionRequest -> Result<int,ClusterError> -> Task) = task {
    let! opened = client.OpenSessionAsync id
    match opened with
    | Error error -> return Error error
    | Ok () ->
        let key = { SessionId = id; Sequence = 1L }
        let! result = client.ExecuteSessionAsync(key, 2)
        match result with
        | Ok _ | Error (Rejected _) ->
            do! save key result
            return! client.AcknowledgeAsync(id, key.Sequence)
        | Error error -> return Error error
}
```

`AcknowledgeAsync(id, n)` は **1からnまでの全結果をクライアントが保存済み** という宣言です。途中の結果が欠けている間はその直前までに留めてください。確認が合意されると応答本体とダイジェストを削除し、受領位置を残します。同じ位置や古い位置の再確認は成功し、位置は戻りません。過去のログ、旧スナップショットやバックアップの物理消去は行いません。

| API・結果 | 意味と対応 |
| --- | --- |
| `SessionStatusAsync(id)` | 最終連番、受領済み位置、失効・復元後の状態を照会 |
| `LookupSessionAsync(key)` | 保存済みの成功なら `Ok (Some value)`、業務拒否なら `Error (Rejected reason)`。次の未使用連番なら `Ok None` |
| `ExpireSessionAsync(id)` | 残る応答をすべて削除し、失効記録を複製。同じIDは再開不可。時刻による自動失効はなし |
| `AlreadyAcknowledged` | 受領確認済み。再実行されないのでクライアントの保存結果を使う |
| `UnknownSession` / `InvalidSequence` | 未登録または欠番・範囲外。発行記録と突き合わせる |
| `SessionExpired` / `SessionSealed` | 失効済み、またはバックアップ復元後で新規発行を停止したセッション |
| `RequestConflict` | 未確認の同じ連番に違うコマンドを指定した。再試行を止める |

失効済みのIDと受領位置は残ります。セッションを毎要求作ると管理情報が増えるため、同じセッションで複数の要求を処理してください。`node.LocalStatus` の `ReceiptCount` と `ResponseBytes` は保持中の全応答、`LegacyReceiptCount` と `LegacyResponseBytes` はそのうち旧GUID方式の分です。

## リーダー探索と通信

`ClusterClient(members, commandCodec, send)` に、3〜5台のRaftアドレスとコマンドのコーデック、アプリケーションの通信関数を渡します。`send` はメンバー、`ClientRequest`、キャンセルトークンを受け、`Task<Result<ClientResponse<_>, ClusterError>>` を返します。各ノードで認証・権限確認後に `node.DispatchAsync` を呼びます。実装例は [HTTP通信](../samples/Squid.Reservations/Rpc.fs)と[統合試験](../tests/Squid.Tests/SessionTests.fs)にあります。

`FindLeaderAsync()` は過半数の確認まで行います。個々の操作も自動で探索し、前回の成功先を優先します。リーダー候補は設定したアドレス一覧から選びます。固定版では[構成変更](membership.md)後に新しい一覧でクライアントを作り直します。固定版の全試行の既定期限は10秒、1試行の上限は全体の期限をアドレス数で割った時間、待機間隔は50ミリ秒です。`timeout` と `retryDelay` で変更できます。コマンドは初回の符号化結果を保持し、同じIDと内容でだけ再試行します。

[動的更新](client-routing.md)では初期構成、Raftアドレスと業務APIの許可一覧、認証済みの取得処理を渡します。`RefreshMembershipAsync()` と再試行中の自動取得に対応し、応答消失時も元のセッション連番と入力を維持します。

- 接続断、役割変更、過半数喪失、待機上限、待機期限切れ、結果不明は期限内に再試行します。認証・権限拒否、業務上の拒否、内容不一致は再試行しません。
- `DeadlineExceeded` は期限切れです。書き込みが届いた可能性を排除できない場合は `OutcomeUnknown` を返します。タイムアウト時も実行中の同期処理が後から完了し得ます。必ず元のキーで照会・再試行してください。
- `CommittedReplyError` は確定済みです。復号処理を修正して元のキーで照会します。

## アプリケーションの認証と監査

[予約サンプルの起動手順](cluster.md)に従い、全プロセスに同じ2つのランダムなトークンを設定します。`SQUID_READ_TOKEN` は在庫・結果・状態照会と探索、`SQUID_WRITE_TOKEN` はこれらに加えて予約、セッション開始、受領確認、失効を許可します。`/rpc` はPOSTであっても操作単位で権限を判定します。標準出力の `audit` 行にはUTC時刻、HTTPトレースID、役割、操作、許可・拒否を記録します。業務結果はこの認可ログには含めません。

サンプルは全書き込み利用者が同じ権限を持ち、利用者別のセッション所有権は管理しません。外部利用時は認証済みの主体にセッションを関連付け、利用者間の結果参照・失効を制限してください。サンプルのHTTPはループバック専用です。遠隔から利用する場合は別途HTTPSと認証済みのアプリケーション経路を用意します。

## Raft相互TLSと証明書更新

`PeerTls.transport local advertised certificate trusted` は各ノード専用の秘密鍵付き証明書と、広告アドレスごとに許可する公開証明書のリストを受け取ります。戻り値を `NodeOptions.Transport` に設定します。[.NETのクライアント証明書要求](https://learn.microsoft.com/en-us/dotnet/api/system.net.security.sslserverauthenticationoptions.clientcertificaterequired?view=net-10.0)に加えて検証コールバックで証明書の提示、許可したリーフ証明書のSHA-256との一致、有効期間を確認します。発信時は接続先別に照合します。着信時は相手2台の許可リストを使います。信頼判断は直接指定した証明書に基づき、公開CAや失効リストによる判定は行いません。許可リストの配布と更新を保護してください。

ループバック外のメンバーを含む場合は相互TLS設定が必須です。サンプルでは各ホストで次を設定します。

| 環境変数 | 値 |
| --- | --- |
| `SQUID_CLUSTER_ID` | 3台で共通のクラスタGUID。再起動でも維持 |
| `SQUID_MEMBERS` | 同じ順の3アドレス。例 `10.0.0.1:18300,10.0.0.2:18301,10.0.0.3:18302` |
| `SQUID_PEER_PFX` / `SQUID_PEER_PASSWORD` | そのノードだけのPFXファイルとパスワード |
| `SQUID_PEER_TRUST` | 全メンバーの公開証明書を `0-old.cer`、`1-old.cer`、`2-old.cer` のように置いた専用ディレクトリ |

3台に同じビルドを配置し、各ホストで `dotnet Squid.Reservations.dll <0または1または2> <専用ディレクトリ>` を実行します。Raftの接続元は3台に限定してください。証明書更新と再参加の確認手順は次のとおりです。

1. 更新するノードの新証明書を旧証明書とともに全台で許可し、1台ずつ再起動します。都度過半数確認と追随を待ちます。
2. 対象ノードを停止し、残り2台で予約を確定します。対象ノードのPFXを新しいものに切り替え、同じ保存先で再参加させます。
3. 旧証明書を許可リストから外し、1台ずつ再起動します。既存の接続もここで張り直します。
4. 試験環境で旧証明書での参加が拒否されること、分断時に少数側が更新できないこと、再接続後に同じ要求を再送しても在庫が再度減らないことを確認します。

自動試験では1ホスト上の3つのループバックアドレス、TCPプロキシによる分断、一時証明書を使用しました。独立したホスト間の試験は未実施です。 [障害試験ツールのSSH実行手順](drill.md)では、3台と交換用のアドレスを指定できます。
