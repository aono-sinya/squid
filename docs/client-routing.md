# ノード交換時のクライアント接続先更新

[ClusterClient](../src/Squid.Cluster/Client.fs) には固定一覧と動的更新の2つの使い方があります。ノード交換や増設の予定がある場合は、追加候補のRaftアドレスと業務APIの接続先を事前に登録すると、同じクライアントのまま3台から4台、さらに3台または5台に切り替えられます。クライアントの設定を変えてもRaftの投票メンバーは変わりません。先に[ノード交換の手順](membership.md)で構成変更を確定させます。

## 1. 手元で交換を試す

リポジトリのルートから実行します。

```powershell
dotnet build squid.slnx -c Debug -m:1
dotnet fsi samples/Membership.fsx
```

[実行例](../samples/Membership.fsx)はローカルTCPで3ノードを起動し、カウンターに7を加算します。1台の停止後に4台目を追加し、追従を確認して旧ノードを外します。出力には3台、4台、3台の一覧が順に現れます。交換後も同じ要求IDで再送するため、最後は `Retried result 7` になります。業務API部分はプロセス内の関数呼び出しで模擬し、構成はこのシナリオ中に交代しないリーダーから取得します。

## 2. 許可する宛先と構成の取得方法を渡す

初期構成 `initial` は信頼できる経路でリーダーの `GetMembershipAsync()` から取得します。`DatabaseId` はデータベースの識別子で、起動時の `ClusterId` とは異なります。再起動後も古い構成を拒否したい場合は、最後に検証した構成をアプリケーション側で保存し、次の初期値にしてください。

下の例は整数のコマンドと応答を使います。`send` と `fetch` はアプリケーションが実装します。HTTPでの実装は[予約サンプル](../samples/Squid.Reservations/Rpc.fs)も参照してください。

```fsharp
open System.Net
open System.Threading
open System.Threading.Tasks
open Squid
open Squid.Cluster

let allowed =
    [ for i in 0..4 ->
        { Raft = IPEndPoint(IPAddress.Loopback, 18300 + i)
          Api = IPEndPoint(IPAddress.Loopback, 18400 + i) } ]

let connect (initial: ClusterMembership)
            (send: ClientEndpoint -> ClientRequest<int> -> CancellationToken ->
                   Task<Result<ClientResponse<int>, ClusterError>>)
            (fetch: MembershipSource) =
    ClusterClient(initial, allowed, Codec.int32, send, fetch)

let afterChange (client: ClusterClient<int,int>) = task {
    let! result = client.RefreshMembershipAsync()
    match result with
    | Ok config -> printfn "構成の版 %d、投票メンバー %A" config.Version config.Members
    | Error e -> printfn "更新失敗 %A、現在の構成 %A" e client.CurrentMembership
}
```

- `ClientEndpoint.Raft` は投票メンバーとリーダー候補を識別します。`FindLeaderAsync()` もこのアドレスを返します。`send` は同じ行の `Api` に接続し、認証・権限確認後にサーバー側で `node.DispatchAsync` を実行します。各列でアドレスの重複は許しません。
- `fetch` は最後に検証したメンバーの `ClientEndpoint list` と `CancellationToken` を受け取り、`Task<Result<ClusterMembership,ClusterError>>` を返します。信頼できる管理経路を別に持つ場合は、そちらから構成を取得することもできます。取得結果を認証する責任はアプリケーション側にあります。複数の要求から同時に呼び出される場合があります。
- 許可一覧は作成時にコピーします。初期構成に含まれない候補に業務要求を送るのは、検証済みの構成に参加してからです。`NotLeader` のヒントは現構成内でのみ使い、構成取得元や許可一覧には追加しません。

### 予約サンプルでHTTPを使う

[起動手順](cluster.md)の3プロセスでは、読み取り用または更新用トークンを付けて、選出されたリーダーに問い合わせます。

```powershell
$leader = Find-SquidLeader
Invoke-RestMethod "$leader/membership" -Headers $read
```

`GET /membership` は認証後、リーダーが過半数とログ適用を確認できたときに `databaseId`、`version`、`position`、`members` を返します。未認証は401、フォロワーや過半数喪失時は503です。`members` はRaftアドレスの文字列配列です。業務APIのURLは配布しません。

予約サンプルを参照するF#アプリケーションでは、上の `allowed` と信頼済みの `initial` を使って次のように接続できます。

```fsharp
open Squid.Reservations

let connectReservations token (initial: ClusterMembership) =
    Rpc.dynamicClient token initial allowed
        Codec.json<Program.Reservation> Codec.json<Program.Stock>
```

`Rpc.dynamicClient` は既知のAPIに並行して構成を問い合わせます。ループバックではHTTP、それ以外ではHTTPSを使い、リダイレクトを追いません。固定版のRPCが返す番号形式のリーダーヒントは、構成変更で順序が変わる可能性があるため無視します。サンプルの起動プログラムはノード番号0〜2用です。実際の4台目・5台目の参加処理は `Cluster.startJoiningAsync` などを使う[交換手順](membership.md)を参照してください。

## 3. 接続先が切り替わる条件

| 操作 | 動作 |
| --- | --- |
| `client.RefreshMembershipAsync()` | 取得元を呼んで検証し、適用結果を返す。ノードの追加・除外が確定するたびに呼ぶ |
| `client.UpdateMembership(config)` | 認証済みの別経路で取得した構成を同じ規則で検証して適用する |
| `client.CurrentMembership` | 最後に採用した構成のコピーを返す。過半数への問い合わせは行わない |
| 通常の要求が再試行可能な失敗で一覧を一巡 | 元の期限内に取得元を呼ぶ。取得や検証に失敗した場合は最後の一覧で再試行する |

- 初期構成と同じDB識別子、非負の版と適用位置、3〜5件の重複しない許可済みメンバーを要求します。古い版、同じ版で異なるメンバー、許可外の宛先は `Error (LocalError (InvalidUsage ...))` で拒否します。1件でも無効なら全体を採用しません。
- 同じ版で同じメンバーなら順序や `Position` が変わっても既存の構成を返します。`Position` は構成を採用した時点の値です。最新の適用位置や交換時の追従証明はリーダーで改めて確認してください。
- 新しい版をまとめて公開し、以前の優先先やリーダーヒントを破棄します。複数の取得処理が重なった場合も適用直前の版と比較します。送信済みの処理は旧ノードで完了し得ます。再試行では新しい構成を参照します。
- 既定の全体期限は10秒、再試行間隔は50ミリ秒です。動的更新では各送信と自動取得の上限を全体期限の `1 / (メンバー数 + 2)` とし、残り時間でも制限します。明示的な取得操作には全体期限を使います。成功が続く間は自動取得を行わないため、交換の通知時や運用上必要な周期で明示的に更新します。
- 固定版の `ClusterClient(members, commandCodec, send)` は従来どおり動作します。`CurrentMembership` は `None` で、更新APIは `InvalidUsage` を返します。

## 4. 全宛先を失った場合

1. 未確認の要求ID、入力、セッションIDと連番を保全します。接続先を探すために新しい要求IDで更新を送り直さないでください。
2. 信頼済みの管理経路から同じDBの現リーダーを確認し、`GetMembershipAsync()` の結果を取得します。既知の宛先にしか問い合わせられない取得元は、全台が消失した場合に新しい接続先を発見できません。
3. 新しいメンバーがすべて許可済みなら `client.UpdateMembership(config)` を使います。許可外のメンバーや業務APIの変更がある場合は、運用者がアドレスと通信相手の身元を確認し、許可一覧を更新してクライアントを作り直します。
4. `FindLeaderAsync()` で接続を確認します。`OutcomeUnknown` の要求は `LookupAsync` または `LookupSessionAsync` で照合し、必要なら元の識別子と入力のまま再送します。別DBへのバックアップ復元は[復元後の照合手順](backup.md)に従います。

[経路の検証・期限・競合の試験](../tests/Squid.Tests/ClientRoutingTests.fs) · [実ノードでの交換と応答消失](../tests/Squid.Tests/MembershipTests.fs) · [HTTP認証とセッション](../tests/Squid.Tests/SessionTests.fs)
