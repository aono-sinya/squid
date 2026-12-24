# 復旧訓練と要求の照合

[Squid.Drill](../tools/Squid.Drill/Recovery.fs) は、試験用の3ノードで在庫予約を行い、別のクラスタID・別の保存先に復元します。障害時に失われ得る更新と、業務再開前に確認する要求を `report.json` に出力します。決済と配信の受信先はローカルの模擬台帳です。実サービスへの送信は行いません。

## 1. 訓練を実行する

.NET 10 SDKを使い、リポジトリのルートから実行します。

```powershell
dotnet build squid.slnx -c Release -m:1
$dll = "tools/Squid.Drill/bin/Release/net10.0/Squid.Drill.dll"
dotnet $dll --recovery
```

実行ごとに `.squid-drill/recovery-<実行ID>/` が作られます。`Recovery workspace` は作業先、`Report` は報告書の絶対パスです。異常終了した場合は当該ディレクトリを調査し、次の試行には新しい実行IDを使います。試験後もファイルは残ります。バックアップと復元物は平文なので、保管先とアクセス権を管理してください。

| 保存先 | 内容 |
| --- | --- |
| `source/`、`backup/` | 停止した元クラスタのデータと、オンラインで取得した正常なバックアップ |
| `journal.jsonl` | 送信前に同期した要求ID、入力ハッシュ、セッションIDと連番、受け取った結果、障害記録 |
| `external.jsonl` | 模擬決済と配信受領の記録。予約ID、入力ハッシュ、OutboxのイベントIDで照合 |
| `damaged/` | 1バイトだけ変更した破損試験用のコピー |
| `work/`、`converted/` | [移行](migration.md)の作業領域と、変換・再検証済みのバックアップ |
| `.squid-staging-*/` | 子プロセスを強制終了した時点の未完成の復元物。ノードの起動には使わない |
| `restored/` | 新しいクラスタIDで復元した3台分のデータ |
| `report.json` | 検証結果、復旧時間、復旧時点との差、要求別の照合結果と保留理由 |

訓練の流れは次のとおりです。

1. GUID方式とセッション方式の予約を作り、確定直後に応答を落とすケース、在庫不足、同一IDの入力競合、受領済みと失効済みの履歴を作ります。Outboxは受信側が記録した直後に応答を落とし、送信側では未確認にします。
2. 正常なバックアップを取得・検証した後に2件の更新を確定し、障害発生とみなして元クラスタを停止します。ここからは元DBを開き直しません。
3. 元のバックアップと要求記録を照合します。別コピーの破損が検証・復元の両方で拒否され、復元先が公開されないことを調べます。
4. 注文テーブルを `orders` から `reservations` に移行し、索引とOutboxを新版にします。移行前後で取得時刻、ログ位置、全要求の照合結果が変わらないことを確認します。
5. 子プロセスで1台分を書いた直後に強制終了し、中途半端な復元先が公開されていないことを確認します。新たに正常な移行済みバックアップから3台を復元します。
6. 在庫、注文、索引、未配信イベントの位置・IDと内容、保存した成功応答を確認します。旧セッションの未使用連番は `SessionSealed` で拒否され、新しいセッションを開けることも確認します。復元先の業務ハンドラー実行数は0件であることを要求します。
7. 元クラスタ停止後に採取した元DB・正常バックアップの全ファイルの相対パスとSHA-256を、訓練後の値と比較します。

## 2. 報告書から業務再開を判断する

以下は直近の報告書を読む例です。並行実行時は `Report` に表示されたパスを指定してください。

```powershell
$file = Get-ChildItem -Path ".squid-drill/recovery-*/report.json" |
    Sort-Object LastWriteTimeUtc -Descending | Select-Object -First 1
$result = Get-Content -LiteralPath $file.FullName -Raw | ConvertFrom-Json
$result | Select-Object recoveryMs, exposureMs, exposedRequests, withinTargets, technicalReadiness, resumeApproved
$result.requests | Where-Object hold |
    Format-Table sequence, reply, status, paid, delivered, action
```

`technicalReadiness=true` は復元先で過半数確認と照合が成功したことを示します。**業務再開の承認は運用者が行います。** 訓練では `resumeApproved=false` のままです。`reviewSequences` は保留した送信記録の番号で、セッション内の連番 `serial` とは別です。

| 送信番号 | 判定 | 確認内容 |
| --- | --- | --- |
| 1 | `Accepted` | 応答は消失したが確定済み。同じイベントが配信済みかつOutboxに残っている。受領証跡を確認するまで再配信しない |
| 2、5 | `Rejected` | 業務拒否を保存済み。再送しない |
| 3 | `Conflict` | 1と同じIDで入力が異なる。入力ハッシュの一致しない決済はこの要求に結び付けない |
| 4、7 | `Acknowledged`、`Expired` | 応答本体が残っていない。クライアントの受領記録、復元済み注文、外部台帳を確認する |
| 6 | `Accepted` | 確定済みで配信未確認。配信再開前に決済状況とイベントIDを確認する |
| 8、9 | `NotRecorded` | バックアップ取得後の2件。模擬決済は記録済み。元クラスタでの実行結果と外部台帳を調べて補正を判断する |

9件の送信記録のうち成功2件、拒否2件、入力競合1件、照合不能4件です。拒否を除く7件が確認対象になります。未記録は未実行を意味しません。元クラスタと配信処理を隔離し、外部決済の重複防止と必要な補正を確認してから、[復元後の手順](backup.md)に沿って接続先を切り替えてください。

## 3. 復旧目標とバックアップ間隔

業務側で復旧時間目標、許容する未反映時間と要求件数を決めた場合、順にミリ秒、ミリ秒、件数で指定できます。次は動作確認用の例です。

```powershell
dotnet $dll --recovery 60000 10000 2
```

- `recoveryMs` は障害を宣言してから、停止、破損・中断試験、移行、再起動、照合、新規セッションの開始、過半数確認が終わるまでの経過時間です。担当者の判断、別ホストへの転送、実トラフィックの切り替え時間は含みません。
- `exposureMs` はバックアップの `CapturedAtUtc` から障害時刻までの差です。`exposedRequests` はこの間に送った業務要求の数です。実際に失われた件数は個別の照合で判断します。
- 引数を省略すると `withinTargets` は `null` です。3項目すべてが目標以下なら `true`、いずれかを超えると `false` になります。終了コードは正常完了0、検証失敗1、引数不正2、目標超過3です。目標超過でも報告書を残します。
- 取得間隔にはバックアップ出力・転送・検証の遅れも含めて余裕を持たせます。ピーク時の更新件数が先に上限に達するなら、件数を基準に間隔を短くします。破損の発見までにかかる時間を考慮し、直近の世代が使えない場合に戻れる検証済みの世代も残します。訓練は取得周期や保存世代を自動設定しません。

## 4. フェイズ14の実行記録を照合する

[ローカル障害試験](drill.md)で `--backup` を指定すると、終了前にリーダーが同じ実行IDのバックアップを作ります。次の例では同じベース名のファイルとディレクトリを選びます。

```powershell
dotnet $dll --local --backup
if ($LASTEXITCODE -ne 0) { throw "Drill failed" }
$journal = Get-ChildItem -LiteralPath .squid-drill -Filter '*.jsonl' |
    Sort-Object LastWriteTimeUtc -Descending | Select-Object -First 1
$backup = [IO.Path]::ChangeExtension($journal.FullName, ".backup")
./tools/Test-DrillJournal.ps1 -Path $journal.FullName
dotnet $dll --reconcile $journal.FullName $backup
```

`--reconcile` は停止中でも繰り返し実行できます。実行IDと `SourceClusterId`、送信前のハッシュと試験用の固定入力を照合し、再送をまとめて `Cluster.checkRequestsAsync` に渡します。正常時は送信8回、異なる要求6件、成功5件、少数側の未記録1件です。既存の `--local` やSSH試験はバックアップを自動保存しません。対応するバックアップがなければ過去の記録だけから照合結果は復元できません。

このコマンドはフェイズ14の固定シナリオ専用です。`--recovery` 内では同じ記録方式にセッション情報を加えて `Cluster.checkSessionRequestsAsync` も呼びます。実アプリではハッシュに加えて元のコマンドを安全に保管し、[再送前の照合](backup.md#4-再送前の照合)に使ってください。
