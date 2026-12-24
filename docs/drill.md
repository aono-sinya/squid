# Phase 14　ビルドとクラスタ障害試験

[Squid.Drill](../tools/Squid.Drill/Program.fs) は[予約サンプル](../samples/Squid.Reservations/Program.fs)のスキーマ、在庫照会、予約コマンドを使います。3台分の投票ノードに交換用1台を加え、4つの子プロセスで実行します。予約の実行と確認にはクラスタのライブラリAPIを使います。HTTPの認証・権限は[別の統合試験](../tests/Squid.Tests/SessionTests.fs)で扱います。

## 1. 新規チェックアウトからの実行

.NET 10 SDKを用意し、リポジトリのルートで実行します。[global.json](../global.json) はインストール済みの安定版10.0系SDKを選びます。

```powershell
dotnet --version
dotnet restore squid.slnx
dotnet build squid.slnx --no-restore -c Release -m:1
dotnet test squid.slnx --no-build -c Release -m:1 --logger trx --results-directory TestResults
dotnet tools/Squid.Drill/bin/Release/net10.0/Squid.Drill.dll --local
```

最後のコマンドが表示した `Journal` のパスを使って、終了後もDBに接続せずに[記録を検査](../tools/Test-DrillJournal.ps1)できます。PowerShellで直近の実行を選ぶ例です。

```powershell
$journal = Get-ChildItem -LiteralPath .squid-drill -Filter '*.jsonl' |
    Sort-Object LastWriteTimeUtc -Descending | Select-Object -First 1
./tools/Test-DrillJournal.ps1 -Path $journal.FullName | ConvertTo-Json
```

[GitHub Actions](../.github/workflows/ci.yml) は push、pull request、手動実行でWindowsのDebugとRelease、UbuntuのReleaseを検証します。両OSのReleaseで `--local --backup`、記録検査、`--reconcile`、[復旧訓練](recovery.md)を実行する設定です。TRX、障害試験のJSONL、復旧報告書の保存期間は7日です。バックアップや復元したDBはアップロードしません。通常のCIは試験用ホストへの接続やリポジトリのシークレットを必要としません。

## 2. 実行する試験

| シナリオ | 操作と確認 |
| --- | --- |
| `lost-reply` | 予約確定後にワーカーが業務応答を破棄します。リーダーを停止し、新リーダーに同じIDと同じ入力を送ります。保存された応答と在庫を照合します |
| `partition` | リーダーと他2台の間で試験用TCP接続を切り、双方で相手の再接続を拒否します。少数側の最新読み取りと新規更新の失敗、多数側の予約成功を確認します。再接続後に少数側へ送ったIDが未記録であること、全員の追従と履歴件数を確認します |
| `renew` | 事前に新旧証明書を登録し、対象1台の証明書を更新します。残りのノードを順に再起動して旧証明書の信頼を外し、旧証明書の拒否を実際に観測してから新証明書で復帰させます |
| `replace-without-quorum` | 故障ノードを残したまま4台目を追加し、もう1台を停止します。2票で除外できないこと、復帰後も4台構成の版が変わっていないことを確認して3台に戻します |
| `restart-and-retired-peer` | 全台を停止して再起動後、退役ノードを元の保存先で再接続します。さらにリーダーを交代し、確定済み構成、履歴、在庫が維持されることを確認します |

[ワーカー](../tools/Squid.Drill/Worker.fs)は一時証明書と専用ディレクトリを生成します。秘密鍵は生成元のプロセスに留め、公開証明書だけを共有します。各操作は標準入出力またはSSHで制御します。業務用の管理エンドポイント、ホストのファイアウォール変更、既存DBへの書き込みはありません。`stop` はノードを閉じる操作で、ホストの電源断や物理回線の切断は対象外です。

## 3. 独立したホストで実行する場合

**専用の試験環境に限って実行してください。** 最初の3台には独立したホストを使います。交換用の4台目にも別ホストを推奨します。3台しかない場合は同じホストの別ポートも指定できます。その場合は交換後の配置を記録し、同じホスト上の2ノードを独立した障害領域として数えないでください。

1. 各ホストで `dotnet --list-runtimes` を確認し、`Microsoft.NETCore.App` と `Microsoft.AspNetCore.App` の10.0系を用意します。相互に到達できる試験用IPv4アドレスと未使用のTCPポートを割り当て、時計を合わせます。接続元を試験環境内に限定してください。
2. 実行元で `dotnet publish tools/Squid.Drill -c Release -o .squid-drill/publish` を実行します。出力ディレクトリの**中身一式**を各試験用アカウントのホーム直下の専用ディレクトリ `squid-drill/` に配置します。全台で同じビルドを使います。
3. OpenSSHから非対話で接続でき、各ホスト鍵を事前確認済みのSSH別名を指定します。SSHでは `BatchMode=yes` と `StrictHostKeyChecking=yes` を使います。接続先で `dotnet squid-drill/Squid.Drill.dll` が実行できることを確認してください。リモートシェルの標準出力に追加のメッセージがあると通信に失敗します。
4. Gitの対象外の `.squid-drill-hosts` に、SSH別名と試験用の待ち受けアドレスを空白で区切って4行記載します。最初の3行が初期メンバーで最終行が交換用です。下記は例です。

```text
squid-a 10.10.0.11:18300
squid-b 10.10.0.12:18300
squid-c 10.10.0.13:18300
squid-d 10.10.0.14:18300
```

```powershell
dotnet .squid-drill/publish/Squid.Drill.dll --ssh .squid-drill-hosts
```

実行元の `.squid-drill/` に記録を保存します。通常終了と標準入力の切断時には試験用ノードを閉じて一時DBを削除します。強制終了やSSH切断後には各ホストでワーカーの終了を確認し、必要なら該当する試験の `squid-drill-` で始まる一時ディレクトリを特定して整理してください。配布した実行ファイルは残ります。

## 4. 記録と合否

- JSONLの各行に実行IDとUTC時刻を記録します。`send` は送信前にファイルを同期し、要求ID、論理連番、符号化した入力のSHA-256、送信先の番号を保存します。連番は試験用で、再送時はGUIDと連番の両方を維持します。`reply` は結果区分、`reconciled` は応答の確定に必要な照合結果を示します。
- `operation` は処理と適用位置を記録します。構成を取得しない操作の版は `-1` です。`fault` と `recovered` は障害の開始と、各ケースで定めた復旧点を示します。`durationMs` は実行元の単調時計で計測します。資格情報、証明書、商品名、在庫数、予約内容の生値は記録しません。
- `snapshot` は「初期在庫＝残数＋予約数量の合計」、予約IDの集合、消失・重複件数を照合します。保存された応答もIDごとに取得し、各ノードの履歴件数を確認します。終了コード0と `summary.passed=true` の両方を確認します。現在の固定シナリオでは送信8回、異なるIDが6件、確定5件、少数側での未記録1件、未解決0件が正常です。
- 記録検査は連番、再送内容、結果との対応、構成の巻き戻り、各試験の実施と終了記録を検査します。終了記録の欠落や失敗を成功として扱いません。JSONL自体に改ざん防止機能はありません。

## 5. 検証結果

2026年12月22日、.NET SDK 10.0.402で生成物を除いたコピーから実行しました。各テストには旧版の移行データ、子プロセスを使った強制終了、相互TLSの試験を含みます。

| 実行環境 | ビルド | テスト | 障害試験 |
| --- | --- | --- | --- |
| Windows Debug | 警告・エラー0 | 117件成功、スキップ0 | Releaseで実施 |
| Windows Release | 警告・エラー0 | 117件成功、スキップ0 | 5ケース成功 |
| WSL2 Ubuntu 26.04 Release | 警告・エラー0 | 117件成功、スキップ0 | 5ケース成功 |

両環境の記録をWindows PowerShellで検査し、更新消失・二重適用・少数側の成功・未解決はいずれも0件でした。終了行の欠落と再送時の入力変更を模擬した記録は拒否しました。以下は各1回の観測値です。試験制御にかかる時間を含み、性能の保証値ではありません。

| 復旧点 | Windows | Ubuntu |
| --- | ---: | ---: |
| 応答を破棄する予約の開始から新リーダーへの再送と過半数確認まで | 855 ms | 899 ms |
| 分断開始から多数側のリーダー確認まで | 459 ms | 557 ms |
| 旧証明書での接続開始から新証明書での追従確認まで | 452 ms | 365 ms |
| 4台構成での過半数喪失から復帰後の構成取得まで | 691 ms | 490 ms |
| 全台停止の開始から再起動後の在庫・履歴照合まで | 543 ms | 567 ms |

**未実施**　GitHubのホストランナーでの実行、独立した3ホストへのSSH接続と試験、5台での別ホスト障害試験、物理的な電源断。WSLとWindowsは同一マシンで、各試験のRaft通信はループバックです。

## 6. Phase 15の診断情報との照合

`setup` の `diagnostics` が有効な記録では、各 `operation` にノードの役割、確定位置、適用遅れ、失敗件数、前回からのイベントと欠落数を保存します。[記録検査](../tools/Test-DrillJournal.ps1)は適用遅れを再計算し、ノードの起動ごとに `no-quorum` の応答数を累計してローカルのカウンターと比較します。役割の遷移、交換中の追加・除外、停止通知も検査します。イベント欠落や想定外のキュー拒否、タイムアウト、結果不明があれば失敗します。診断情報を持たない旧形式の記録では `DiagnosticsChecked` が `False` になります。

WindowsのDebug・ReleaseとWSL2 UbuntuのReleaseで各123件のテストが成功しました。両OSのReleaseで5ケースを再実行し、いずれも `DiagnosticsChecked=True` でした。送信8回、確定5件、少数側の未記録1件で、消失・重複・少数側での成功・未解決・イベント欠落はすべて0件でした。欠落数を1に書き換えた試験用の記録は検査で拒否されました。

4台構成で過半数を失った際、除外操作はWindowsで `no-quorum`、Ubuntuで `not-leader` として拒否されました。`QuorumFailures` はそれぞれ1件と0件で、応答区分と一致します。すでにリーダー権限を失った場合は過半数確認の失敗に数えません。両環境とも復旧後に除外が成功しました。計測範囲は[診断情報とシステムイベント](diagnostics.md)を参照してください。
