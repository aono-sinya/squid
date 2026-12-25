# Squid.Cluster の起動とフェイルオーバー

[予約サンプル](../samples/Squid.Reservations/Program.fs)は、1台のPCで3つのプロセスを起動し、TCPでRaftの通信を行います。商品ごとの初期在庫は10個です。注文と在庫を1つのコマンドで更新し、在庫照会では商品別の二次索引から注文数を取得します。

## 起動

.NET 10 SDK を使い、リポジトリのルートでビルドします。

```powershell
dotnet build squid.slnx -m:1
```

サンプルは別々の読み取り用・更新用トークンを要求します。PowerShellで一度だけ生成し、同じ環境変数を引き継ぐ3つのプロセスを起動します。以下はWindowsでの例です。トークンを再生成した場合は3台とも再起動してください。

```powershell
$rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
$bytes = New-Object byte[] 32
$rng.GetBytes($bytes)
$env:SQUID_READ_TOKEN = [Convert]::ToBase64String($bytes)
$rng.GetBytes($bytes)
$env:SQUID_WRITE_TOKEN = [Convert]::ToBase64String($bytes)
$rng.Dispose()
$read = @{ Authorization = "Bearer $env:SQUID_READ_TOKEN" }
$write = @{ Authorization = "Bearer $env:SQUID_WRITE_TOKEN" }
$dll = "samples/Squid.Reservations/bin/Debug/net10.0/Squid.Reservations.dll"
$nodes = foreach ($i in 0..2) {
    Start-Process dotnet -ArgumentList $dll,$i,".squid-cluster" -PassThru -WindowStyle Hidden
}
```

| ノード | Raft TCP | HTTP | 保存先 |
| --- | --- | --- | --- |
| 0 | 18300 | 18400 | `.squid-cluster/0` |
| 1 | 18301 | 18401 | `.squid-cluster/1` |
| 2 | 18302 | 18402 | `.squid-cluster/2` |

既定ではすべてループバック限定です。起動直後の選挙中や、1台しか動いていない間はリクエストが失敗することがあります。トークンがない場合は401、読み取り権限だけで更新する場合は403を返します。HTTPはローカル専用です。複数ホストに展開する場合は[通信と認証の設定](sessions.md)を確認してください。

## 予約と再送

同じPowerShellで以下を実行します。ここでは動作確認のため手動でリーダーを探索します。[F#クライアント](sessions.md)では探索と再試行が自動化されています。動的更新を有効にする場合は、[接続先の登録と構成取得](client-routing.md)を参照してください。

```powershell
function Find-SquidLeader {
    foreach ($attempt in 1..10) {
        foreach ($port in 18400..18402) {
            $url = "http://127.0.0.1:$port"
            try {
                $null = Invoke-RestMethod "$url/stock/apple" -Headers $read -TimeoutSec 5 -ErrorAction Stop
                return $url
            } catch { }
        }
        Start-Sleep -Milliseconds 300
    }
    throw "リーダーに接続できません"
}

$leader = Find-SquidLeader
$leader
$id = [Guid]::NewGuid()
Invoke-RestMethod -Method Post -Uri "$leader/reserve/$id/apple/2" -Headers $write
Invoke-RestMethod "$leader/stock/apple" -Headers $read
```

初回なら在庫8個、注文1件になります。以下ではリーダーに対応するサンプルのプロセスを停止し、同じ `$id` を使って再送します。

```powershell
$index = ([Uri]$leader).Port - 18400
Stop-Process -InputObject $nodes[$index]
$leader = Find-SquidLeader
Invoke-RestMethod -Method Post -Uri "$leader/reserve/$id/apple/2" -Headers $write
Invoke-RestMethod "$leader/stock/apple" -Headers $read
```

再送しても在庫8個、注文1件です。停止したノードを元と同じコマンド・保存先で再起動すると、新リーダーから不足分を取得します。終了時には `$nodes | Where-Object { -not $_.HasExited } | Stop-Process` でサンプルのプロセスを停止します。

## ライブラリとして使う

[Squid.Cluster.fsproj](../src/Squid.Cluster/Squid.Cluster.fsproj) を参照します。以下はF#プロジェクトで、整数を加算するノードを起動する例です。呼び出し側は `start 0` から `start 2` までをそれぞれのプロセスで実行してノードを保持し、終了時に `IAsyncDisposable.DisposeAsync()` を待ちます。

```fsharp
open System
open System.Net
open Squid
open Squid.Cluster

let start i =
    let schema = Schema()
    let counter = schema.DefineSet("total", Durable, 1, (fun (_: int) -> 0), Codec.int32, Codec.int32)
    let commands =
        { Command = Codec.int32
          Reply = Codec.int32
          Handle = fun tx delta ->
              let total = defaultArg (tx.TryGet(counter, 0)) 0 + delta
              tx.Put(counter, total)
              Ok total }
    let members = [ for n in 0..2 -> IPEndPoint(IPAddress.Loopback, 19300 + n) ]
    let clusterId = Guid.Parse("bbb65468-92af-4d90-a624-a1d6c8ca1fcb")
    let options = Cluster.options clusterId $"counter-{i}" members[i] members
    Cluster.startAsync options schema commands
```

- 初回起動時には全ノードで同じクラスタID、初期メンバー一覧、テーブル定義、コーデック、ハンドラーを使います。各ノードには専用の空ディレクトリを用意し、再起動時も同じパスとエンドポイントを使います。ローカルのメタデータでノードやスキーマの取り違えを検出します。
- HTTPなどのクライアント通信はアプリ側が担当します。フォロワーは自動転送しません。`Leader` と `IsLeader` は経路選択のヒントです。最新の値にはリーダー上の `ReadAsync(fun view -> ...)` を使います。
- `node.ExecuteAsync(requestId, command)` の要求IDはリクエストごとに生成し、再送時だけ再利用します。コマンドは同じ内容から同じバイト列が得られるよう符号化します。ハンドラーは同期処理に限定します。合意前にリーダーが交代するとハンドラーが再実行され得るため、メール送信などの外部副作用は入れません。

## 変更通知とイベント配信

`node.Subscribe(table)` は参加ノードごとに適用済みの行の変更を通知します。過半数の確認が必要な参照にはリーダーの `ReadAsync` を使います。外部送信を伴う場合はコマンド内で `Enqueue` し、リーダーの `DispatchOutboxAsync` から配信します。[配信と再送の手順](changes.md)に確認コマンドと受信側での重複排除をまとめています。

## 受付制御と状態確認

`ReadAsync` と `ExecuteAsync` はノード内で1件ずつ実行し、既定でさらに1,024件まで待機できます。`Timeout` の既定値は4秒です。キュー待ち、過半数確認、合意、適用待ちで同じ期限を使います。実行中の同期関数は強制中断しないため、長い関数は後続の処理を待たせます。

```fsharp
let options =
    { Cluster.options clusterId directory local members with
        QueueCapacity = 64
        Timeout = System.TimeSpan.FromSeconds 2. }
```

`QueueCapacity = 0` なら処理中の追加要求をすぐ拒否します。`node.LocalStatus` から待機数 `PendingRequests`、上限 `QueueCapacity`、役割 `Role`、適用済みのRaftログ位置 `AppliedIndex`、表別行数 `TableRows` を取得できます。`ReceiptCount` は現在保持する成功・拒否の応答数、`ResponseBytes` はその合計バイト数です。このうち従来のGUID方式の分を `LegacyReceiptCount` と `LegacyResponseBytes` で確認できます。`SessionCount` は失効済みも含みます。バイト数にはIDやダイジェスト、管理領域を含みません。

[ヘルスチェックとシステムイベント](diagnostics.md)で生存、ローカルの適用遅れ、過半数を確認した業務受付可否を分けて観測できます。`ApplyLag = 0` だけでは最新性を保証できません。

これらは通信せずに取得するローカル診断値です。フォロワーの適用遅延やリーダー交代があるため、業務上の判定には `ReadAsync` を使います。エラーが発生しても、同じ業務要求には同じIDと内容を使ってください。

| 応答 | 呼び出し側の扱い |
| --- | --- |
| `Ok value` | 確定済みの結果。同一要求の再送にも元の結果が返る |
| `Rejected reason` | 業務上の拒否。変更は破棄し、拒否結果を記録する |
| `RequestConflict` | 既存IDの内容と異なる。IDとコマンドを照合する |
| `QueueFull` | 待機上限に達したため未受付。間隔を空けて再送する |
| `QueueTimeout` | 実行開始前に待機期限が切れた。後から実行されることはない。負荷と期限を確認する |
| `NotLeader hint` / `NoQuorum` | リーダーを再探索し、過半数との通信が回復してから再送する |
| `OutcomeUnknown` または通信途絶 | 確定済みの可能性がある。同じID、同じ内容で再送する |
| `CommittedReplyError message` | 確定済みの応答を復号できなかった。コーデックを修正して同じIDで結果を取り直す。新しいIDで実行しない |
| `LocalError error` | コーデック、ハンドラー、ノード終了などのローカルエラーを調べる |

## 対応範囲

通常のクラスタはDB全体で1つの合意グループを使います。初期構成は3台または5台です。この予約サンプルは3台で動作し、2台が相互に通信できればリーダー選出後に処理を継続できます。[ノード交換と構成変更](membership.md)はライブラリの管理APIから行います。全テーブルが `Durable` で、単体版の保存ファイルの直接読み込みや表の自動分割には対応していません。

業務単位ごとに書き込み先を分ける場合は、[テナント単位の分割配置](partitions.md)を参照してください。専用の `PartitionSchema.StartAsync` から複数のグループを起動し、配置台帳で所有者を管理します。

[DotNextのRaft TCP実装](https://dotnet.github.io/dotNext/features/cluster/raft.html)と[永続ログ](https://dotnet.github.io/dotNext/features/cluster/wal.html)を使用します。クラスタIDは認証情報ではありません。ループバック以外のメンバーを含む場合は相互TLSが必要です。障害試験はローカルTCPで行っており、物理マシンの電源断・ディスク故障・異なるネットワーク環境での検証は含みません。

既定では256件ごとにスナップショットを作成します。メモリには全行、二次索引、従来の要求履歴、セッションの受領位置と未確認応答を保持します。スナップショットはレコード境界で分割して書き出します。

別の環境に復旧する場合はリーダーの `BackupAsync` を使います。[新しいクラスタへの復元と要求照合](backup.md)の手順に従い、取得時点より後の要求と外部の業務記録を照合してから切り替えてください。

[クラスタ試験](../tests/Squid.Tests/ClusterTests.fs)だけを実行するには次を使います。

```powershell
dotnet test tests/Squid.Tests -m:1 --filter "FullyQualifiedName~ClusterTests"
```
