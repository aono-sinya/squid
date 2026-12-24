# ノード交換と構成変更

Squid.Cluster は3台または5台で起動し、稼働中は1台ずつ投票メンバーを変更できます。4台は交換や拡縮の中間構成として扱います。[DotNext のメンバー変更手順](https://dotnet.github.io/dotNext/features/cluster/raft.html)に沿って、採用版 6.18.1 の `AddMemberAsync`、`RemoveMemberAsync` と永続構成ストレージを使います。

| 現在の投票数 | 必要な過半数 | 同時に停止できる台数 |
| --- | --- | --- |
| 3 | 2 | 1 |
| 4 | 3 | 1 |
| 5 | 3 | 2 |

**3台中1台が故障した状態から4台に増やした直後は、新ノードを含む3台全てが必要です。** 旧ノードを除外するまでは、稼働中のノードをさらに停止しないでください。過半数を失った場合は構成変更を中断します。

## ローカルで試す

```powershell
dotnet build squid.slnx -m:1
dotnet fsi samples/Membership.fsx
```

[サンプル](../samples/Membership.fsx)は空きポートと一時ディレクトリを使い、3台のうちフォロワー1台を停止します。4台目を追加し、追従確認後に旧アドレスを除外します。交換前の加算を同じ要求IDで再送し、結果が7のままであることを確認します。

## 作業前の確認

- 管理操作は `ClusterNode` のライブラリAPIです。予約サンプルのHTTP APIには公開していません。別プロセスで運用する場合、構成情報と各ノードの報告は認証済みの管理経路で受け渡します。これらのレコードは管理者からの入力であり、署名付きの証明書ではありません。
- 最新状態をリーダーの `GetMembershipAsync()` で取得し、バックアップとクライアント側の未確認要求を保全します。`Version` はメンバー構成の版、`Position` は確認したログ適用位置です。通常の業務更新でも `Position` は進みます。
- 新しいアドレスと専用の空ディレクトリ、同じクラスタID・スキーマ・コマンド契約を用意します。復元して作成したクラスタでは、稼働中の同じクラスタから変更されない `cluster.seed` だけを新しい保存先へ事前配置します。起動時にハッシュを照合します。既存ノードのログや構成ファイルはコピーしません。
- ループバック以外の接続には相互TLSが必要です。`PeerTls.transport` の信頼リストに、新旧アドレスと証明書を先に設定します。変更完了後に退役ノードの信頼を外します。3台中1台が故障してから残り2台の信頼設定を更新するために再起動すると、その間は過半数を維持できません。停止時間を避けるには予備ノードの証明書を事前に登録します。詳細は[通信保護の手順](sessions.md)を参照してください。

## 3台のうち1台を交換する

1. リーダーで `let! current = leader.GetMembershipAsync()` を実行し、成功時の `ClusterMembership` を受け取ります。交換対象はリーダー以外の1台です。リーダーが故障した場合は残る2台での再選出を待ちます。
2. 新ノードで `Cluster.startJoiningAsync options schema commands current` を実行します。`options.Members` には `current.Members` を、ローカルアドレスには新アドレスを指定します。最初は投票せず、リーダーによる追加を待ちます。`GetMemberProgressAsync()` でこの受信側の報告を取得します。
3. リーダーで `AddMemberAsync(current, candidate)` を実行します。ログの追従と構成変更後の過半数確認に成功すると、4台の構成を返します。失敗時には下記の再開手順に進みます。
4. 残す全ノードで `WaitForCatchUpAsync(expanded)` を実行します。構成の版とメンバーが一致し、追加時に確認した位置まで適用済みになれば `MemberProgress` が返ります。リーダー自身の進捗は除外操作で確認するため、他の2台分の報告を集めます。
5. リーダーで `RemoveMemberAsync(expanded, oldAddress, confirmations)` を実行します。対象がリーダー自身、残存メンバーの報告が不足、構成の版が古い場合は変更を拒否します。成功後は3台の最終構成を全員で確認します。
6. 旧ノードを停止・隔離します。[動的更新を使うクライアント](client-routing.md)では、追加と除外の各確定後に `client.RefreshMembershipAsync()` を呼び、採用した版とメンバーを確認します。固定版では新しい一覧でクライアントを作り直します。除外されたディスクを同じアドレスの新ノードとして再利用しないでください。

以下は、同一プロセスで管理する場合の追加から除外までの呼び出し例です。途中で失敗したら新しいリーダーで構成を再確認します。

```fsharp
open System.Net
open System.Threading.Tasks
open Squid.Cluster

let require (operation: Task<Result<'T,ClusterError>>) = task {
    let! result = operation
    return match result with Ok value -> value | Error e -> failwithf "%A" e
}

let replace (leader: ClusterNode<'C,'R>) (other: ClusterNode<'C,'R>)
            (receiver: ClusterNode<'C,'R>) (oldAddress: IPEndPoint) = task {
    let! before = require (leader.GetMembershipAsync())
    let! candidate = require (receiver.GetMemberProgressAsync())
    let! expanded = require (leader.AddMemberAsync(before, candidate))
    let! first = require (other.WaitForCatchUpAsync expanded)
    let! second = require (receiver.WaitForCatchUpAsync expanded)
    let! final = require (leader.RemoveMemberAsync(expanded, oldAddress, [first; second]))
    let! _ = require (other.WaitForCatchUpAsync final)
    let! _ = require (receiver.WaitForCatchUpAsync final)
    return final
}
```

## 再起動と中断後の再開

各ノードの `cluster.members` に構成と版を保存します。構成情報はノードごとに適用するため、一時的に版が異なることがあります。通常の再起動、受信待ち中の再起動ともに `Cluster.startAsync` と同じ保存先を使います。起動引数のメンバー一覧で永続構成を上書きしません。`cluster.members` が失われた場合は起動を拒否します。古いファイルへの差し替えや手動編集は避けてください。

| 状況 | 対応 |
| --- | --- |
| `NotLeader`、`NoQuorum`、`DeadlineExceeded` | 過半数とリーダーを確認して構成を再読します。追従待ちが期限を超えた場合は、対象ノードの通信と適用位置も確認します |
| `OutcomeUnknown`、管理端末の停止、応答消失 | 提案済みの変更が確定した可能性があります。新しいリーダーで `GetMembershipAsync()` を実行し、既に追加済みなら追従確認から、既に除外済みなら最終確認から再開します |
| `LocalError (InvalidUsage ...)` | 変更対象、クラスタの一致、構成の版、残存メンバーの進捗を再確認します。古い報告で次の変更を行わないでください |
| 過半数を失った | 追加・除外を止め、元のディスクとアドレスで既存ノードを復帰させます。過半数を恒久的に復旧できない場合に限り、旧環境を隔離し、バックアップ時点以降に失う更新と未確認の要求を照合して[別IDへ復元](backup.md)します |

3台から5台へ増やす場合も、4台目の追加と追従確認を終えてから5台目を追加します。5台から減らすときは、除外前に残す各メンバーの報告を集め、1台ずつ除外します。5台で1台を交換する場合は、残り4台が正常に追従した状態で1台を除外してから追加します。

## 旧版からの切替と検証範囲

Phase 11以前の既存ディレクトリは、旧版で使った3台のアドレス一覧で最初に起動します。旧ログとスナップショットの識別情報を引き継いで構成ファイルを作成します。初回更新前に[バックアップ](backup.md)を取り、全ノードを停止して版を揃えてください。旧版との混在や、更新済みディレクトリを旧版で開く操作には対応していません。

[構成変更テスト](../tests/Squid.Tests/MembershipTests.fs)はローカルTCPを使い、故障した1台の交換、旧ノードの再接続、交換中断後の再開、3〜5台の拡縮時の選挙と再起動、過半数喪失、旧形式のシード、5台へのバックアップ復元と要求の再送を確認します。別ホスト間のネットワーク障害や物理的な電源断は未検証です。
