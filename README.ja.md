![tammarpg](assets/tammarpg.png)

[English](README.md) · [한국어](README.ko.md) · [简体中文](README.zh-CN.md) · **日本語**

# tammarpg · PostgreSQL ジョブキュー

**Millions of jobs/sec.**

PostgreSQL. 1 vCPU. No Redis.

SQL ベンチマークでは PostgreSQL と C クライアントで 1 vCPU を共有し、[毎秒 3,374,195 件](#ベンチマーク)を処理しました。4 バイトのジョブ ID を 1 ブロックに 1,000 件ずつ格納し、1 回のトランザクションで 8 ブロックを処理した結果です。

tammarpg は PostgreSQL 15 以上でバックグラウンドジョブを処理するキューです。実行日時や再試行回数を指定し、複数のキューに共通の取得上限を設定できます。同じコンシューマーグループのワーカーは処理を分担します。複数のグループが同じイベントを購読しても本文は一度だけ保存され、各グループが独立して処理します。

[Node.js (TypeScript)](#nodejs-で始める) · [Bun](sdk/bun/README.md) · [Go](sdk/go/README.md) · [Python](sdk/python/README.md) · [Rust](sdk/rust/README.md) · [よくある質問](#よくある質問) · [ベンチマーク](#ベンチマーク)

Go、Python、Rust の SDK は各言語のドライバーで PostgreSQL に直接接続します。5 つの SDK すべてで、ジョブの単発・一括送信、予約配信、コンシューマーグループ、負荷に応じたワーカー数の自動調整が使えます。

Node.js、Bun、Python は、同時に受け付けた発行リクエストを既定でまとめて送信します。Go では `Options.AutoBatch`、Rust では `with_auto_batch` で有効にできます。既定では 64 件に達するか 2 ミリ秒が経過すると送信します。

## Node.js で始める

PostgreSQL 15 以上と Node.js が必要です。Node.js は 22 系なら 22.15 以上、それ以外は 23.8 以上に対応しています。書き込み先の `PGHOST`、`PGPORT`、`PGUSER` を設定し、Node.js プロジェクト内でデータベース所有者として一度だけ実行します。レーン（lane）は番号で識別するキューです。以下のコマンドで 42 番のキューを作成します。

```sh
npm install git+https://github.com/junyeongCHOI/tammarpg.git#main
export PGDATABASE=tammar_demo
createdb "$PGDATABASE"
psql -X -v ON_ERROR_STOP=1 -f node_modules/tammarpg/sql/install.sql
psql -X -c 'INSERT INTO tammarpg.lane (lane_id) VALUES (42)'
```

次のコードを `demo.mjs` に保存し、`node demo.mjs` を実行します。2 つのグループが `text.*` を購読してから、`hello` を一度だけ発行します。`uppercase` グループは大文字に変換した `HELLO` を、`length` グループは文字列の長さ `5` を出力します。

```js
import { randomUUID } from 'node:crypto'
import { Queue } from 'tammarpg'

const queue = new Queue()
try {
  await queue.createConsumerGroup(42, 'uppercase', { filters: ['text.*'], maxRetries: 3 })
  await queue.createConsumerGroup(42, 'length', { filters: ['text.*'] })

  await queue.publishEvent(42, {
    eventId: randomUUID(),
    type: 'text.input',
    payload: Buffer.from('hello')
  }, 60_000)

  await queue.processEvents(42, 'uppercase', event => {
    console.log(event.payload.toString().toUpperCase())
  })
  await queue.processEvents(42, 'length', event => {
    console.log(event.payload.toString().length)
  })
} finally {
  await queue.close()
}
```

macOS と Linux では、`npm --prefix node_modules/tammarpg run build:native` で複数の本文のハッシュを一度に計算する Node-API モジュールをビルドできます。ビルドには Python と C コンパイラが必要です。モジュールがない場合や `TAMMARPG_NATIVE=0` を設定した場合は、Node.js の組み込み関数を使います。

## 複数のキューでジョブを処理する

`processEvents` は指定したキューから 1 バッチを処理して終了します。`runEventWorkers` は同名のコンシューマーグループがあるキューを巡回し、待機中のジョブを処理し続けます。この例では 1 バッチ最大 64 件、同時に最大 8 バッチを処理します。

```js
import { Queue, runEventWorkers } from 'tammarpg'

const queue = new Queue({ max: 12 })
const stop = new AbortController()
process.once('SIGTERM', () => stop.abort())

try {
  await runEventWorkers(queue, 'uppercase', (event, lane) => {
    console.log(lane, event.payload.toString().toUpperCase())
  }, { signal: stop.signal, max: 8, limit: 64 })
} finally {
  await queue.close()
}
```

- **予約と有効期限** — `scheduledAt` に実行日時を `Date` で指定し、予約用のワーカーを `scheduled: true` で起動します。`publishEvent` の最後の引数は有効期間（ミリ秒）です。予約したイベントでは予約日時から数えます。
- **再試行** — 処理に成功するとワーカーが完了を記録します。失敗した場合や 15 分以内に完了を確認できない場合は、グループの設定に従って再試行します。既定では再試行しません。上限に達した失敗は `deadLetters` で確認できます。ハンドラーが例外を投げると、実行中の処理を終えてからワーカーが停止し、呼び出し元にエラーを返します。
- **流量制御と一時停止** — グループ名に接頭辞は不要です。大文字と小文字を区別し、UTF-8 で 1〜256 バイトの名前を指定できます。前後の空白と制御文字は使えません。`createGroup('shared', 500)` でグループを作成し、`attachGroup(42, 'shared')` でキューを追加すると、グループ全体で毎秒 500 件まで取得できます。`pauseGroup` で新規取得だけを停止し、`resumeGroup` で再開します。

## 運用

次のコマンドは必要なものだけ実行します。最初のコマンドは、作成済みのサービスロールに全レーンの発行権限と処理権限をそれぞれ付与します。信頼できるサーバーでのみ使用してください。次のコマンドはスキーマ所有者が定期処理を登録するためのものです。`postgres` に pg_cron 1.5 以上を事前に読み込み、バックグラウンドワーカーを有効にしてください。

```sh
psql -X -v publisher=app_publisher -v worker=app_worker -f node_modules/tammarpg/sql/grant.sql
psql -X -f node_modules/tammarpg/sql/cron/register.sql
```

pg_cron を使わない場合は、自動コミットを有効にした個別の接続で `CALL tammarpg.cron_groups()` を毎秒、`CALL tammarpg.cron_maintenance(1,6,24,0)` を毎分実行します。完了期限を過ぎたイベントを処理し、不要な本文と古い ID を削除します。未解決の失敗については本文を保持します。

Aurora Serverless では、ワーカーの `readLoad` に `auroraWriterLoad(...)` を渡すと、CloudWatch からライターの容量を取得できます。処理時間と利用可能な接続数を見ながら、容量単位あたりのワーカー数（`workersPerUnit`）と上限（`max`）を調整してください。

## よくある質問

### Redis や PostgreSQL の拡張機能は必要ですか？

必要ありません。PostgreSQL がジョブを保存し、アプリケーションのワーカーが実行します。[定期メンテナンス](#運用)には `pg_cron` を使うか、外部のスケジューラーで同じ SQL を実行します。

### Go で発行したイベントを Python で処理できますか？

はい。イベントの発行前にコンシューマーグループを作成してください。5 つの SDK は同じテーブルと本文の形式を使うため、一括圧縮したイベントも読み取れます。Node.js と Bun の TypeScript API は共通です。

### 同じジョブが 2 回実行されることはありますか？

はい。処理が終わってから完了を記録するまでの間にワーカーが停止すると、再試行を有効にしたグループでは同じジョブが再実行されることがあります。ハンドラーで `eventId` を使って処理済みかどうかを確認してください。発行を再試行するときは ID と内容を変えずに送ります。既定では完了後も ID を 24 時間以上保持します。

## ベンチマーク

### SQL の固定ブロック

Apple M5 上の Linux arm64 コンテナで、PostgreSQL 17.12 と `libpq` を使う C クライアント 1 つが **合計 1 vCPU、メモリ 1 GiB** を共有しました。[7f4493f](https://github.com/junyeongCHOI/tammarpg/commit/7f4493ff7b248ffb56efc8df3614ebeaee276fa5) の [固定ブロック用 SQL 関数](sql/batches/blocks.sql)を使い、各ブロックに異なるジョブ ID を 1,000 件ずつ格納しました。登録（`enqueue_block`）、取得（`consume_block`）、完了確認（`ack_block`）をそれぞれ別のトランザクションで処理しました。クライアントは完了を記録する前に受信データの全バイトを元のデータと照合しました。`fsync` と `synchronous_commit` はともに有効です。

| ID サイズ | ブロック数／トランザクション | 1 回の件数 × 回数 | 毎秒の処理件数（中央値） | 毎秒の処理件数（範囲） |
| ---: | ---: | ---: | ---: | ---: |
| 4 バイト | 1 | 1,024,000 × 5 | **1,943,353** | 1,910,299–1,989,951 |
| 4 バイト | 8 | 4,096,000 × 7 | **3,374,195** | 3,174,283–3,854,575 |
| 16 バイト | 8 | 4,096,000 × 7 | **3,433,442** | 1,249,231–3,606,334 |

4 バイトの ID を 1 回に 8 ブロックずつ連続処理したところ、32,768,000 件が **12.66 秒**で完了しました（毎秒 2,588,657 件）。16 バイトの ID では測定ごとの差が大きく、7 回の総件数を合計所要時間で割ると毎秒 1,977,944 件でした。

ウォームアップ後、登録から取得、本文の照合、完了確認までを計測しました。アプリケーションの処理時間は含みません。固定ブロックの各ジョブは最大 1 回配信されます。自動再試行や複数の購読先が必要な場合はコンシューマーグループを使います。

### Node.js のコンシューマーグループ

以下は [4732a68](https://github.com/junyeongCHOI/tammarpg/commit/4732a687f209dfe3ff504d0c24c8875beb6e244b) の Node.js コンシューマーグループ API での測定結果です。本文が 256 バイトのジョブを 512 件ずつ処理した場合、**毎秒 232,237 件**が完了しました。

**発行プロセス、消費プロセス、PostgreSQL を 1 つずつ起動し、それぞれ 1 vCPU、メモリ 1 GiB に制限しました。** Apple M5 上の Linux arm64 コンテナで Node.js 22.23.2 と PostgreSQL 17.12 を使用しました。キューは 1 つで、各ジョブの本文は 256 バイトのランダムな Base64 文字列です。 どちらのライブラリでも PostgreSQL の WAL（先行書き込みログ）の設定は `max_wal_size = 6GB` です。

発行と消費を同時に開始し、すべての発行と完了確認（ACK）が終わるまでの**毎秒完了件数**を測定しました。両ライブラリともディスクへの書き込みを有効にし、各プロセスでキュー用の DB 接続数を最大 10 に設定しました。外部サービスの呼び出し、再試行、流量制限、定期メンテナンスは測定に含めていません。

#### 単件と 64 件の一括処理

消費側は tammarpg の `consumeEvents` と `ackEvents`（単件では `consumeEvent` と `ackEvent`）、pg-boss の `fetch` と `complete` を直接呼び出しました。

自動バッチ処理を無効にし、ウォームアップ後に毎回 8,192 件の即時ジョブを処理しました。ばらつきが大きかった tammarpg の単件・同時 64 件は 24 回、それ以外は 8 回の中央値です。単件では各プロセスの同時リクエスト数を 1 件または 64 件に制限しました。一括処理では 64 件ずつ発行し、取得と完了確認も最大 64 件ずつ行いました。

単件リクエストが 64 件同時に届いても、各 `Queue` インスタンスが同時に実行する発行クエリは既定でキューごとに最大 2 件です。取得と完了確認は同じキューの消費者グループごとに合わせて最大 2 件です。上限は `singleConcurrency` で変更できます。各リクエストは個別にコミットします。

| ライブラリ | 単件 · 同時 1 件 | 単件 · 同時 64 件 | 一括 64 件 |
| --- | ---: | ---: | ---: |
| tammarpg 1.0.0 | **3,093** | **3,808** | **90,427** |
| pg-boss 12.42.1 | 1,752 | 790 | 28,856 |

#### 自動バッチ処理とメモリ使用量

自動 64 件と自動 512 件では `publishEvent` をそれぞれ 64 回、512 回並行して呼び出しました。一括 512 件では `publishEvents` を 1 回呼び出しました。1 回の取得件数の上限も表の件数に合わせました。方式ごとにプロセスを 5 回起動し、毎回ウォームアップ後に 65,536 件ずつ 5 回測定しました。処理量は計 25 回分の中央値です。

SDK は本文を最大 64 件ずつまとめ、サイズが十分に小さくなる場合に Zstd で圧縮します。今回の測定では、512 件を 8 組に圧縮し、1 つの SQL 文で保存しました。消費側は各組を 1 行ずつ取得し、個々のメッセージに展開しました。64 件分の確認トークンが順番どおりにそろっていれば、SDK は各組の先頭のトークンだけを DB に送って完了を通知します。

| 発行方法 | 完了件数/秒 | DB 待機時 | DB 整理後 | 発行側 RSS | 消費側 RSS |
| --- | ---: | ---: | ---: | ---: | ---: |
| tammarpg · 自動 64 件、圧縮なし | 90,522 | 28.5 | 11.1 | 149.2 | 79.7 |
| tammarpg · 自動 64 件 | 84,731 | 25.6 | 11.3 | 157.8 | 83.1 |
| tammarpg · 自動 512 件 | 198,050 | 25.7 | 11.3 | 166.1 | 86.6 |
| tammarpg · 一括 512 件 | **232,237** | 25.9 | 11.3 | 172.0 | 86.8 |
| pg-boss · 一括 512 件 | 38,017 | 30.8 | 32.1 | 162.7 | 95.2 |

容量とメモリの単位は MiB です。

- **DB 待機時 / 整理後**は、別の測定で 65,536 件すべてが待機している時点と、処理後に `VACUUM FULL` で未使用領域を回収した時点にキューのデータとインデックスが占めるディスク容量です。tammarpg は本文を削除し、重複防止用の履歴を残しました。既定の保持期間は 24 時間です。pg-boss は完了したジョブ全体を 24 時間保持する設定にしました。
- **RSS** はプロセスが実際に使用したメモリの最大値です。自動 512 件は 21 回、その他は各 7 回、毎回プロセスを起動し直して測定し、中央値を記載しました。発行側には事前に用意した入力データも含みます。

### 4 万個のキューでの処理性能

同じ Mac でコンテナを使わずに Node.js 22.21.1 と PostgreSQL 17.12 を実行しました。毎回データベースとプロセスを新しく用意し、3 回測定しました。処理時間と削除時間はそれぞれの中央値です。

4 万個のキューを 200 個ずつ 200 グループに分け、うち 2 個のキューにそれぞれ 2,097,152 件のイベントを発行しました。処理中にキュー単位またはグループ単位で一時停止と再開を計 12 回繰り返しました。ほかの 200 個のキューでは 12,800 件のジョブが期限切れになりました。

圧縮しやすい 224 バイトの本文を 256 件ずつ発行し、最大 64 件ずつ処理しました。計 4,194,304 件の処理にかかった時間は **14.66 秒**で、欠落や重複はありませんでした。残った本文の削除にはさらに 1.54 秒かかりました。

発行と消費は同じプロセスで実行しました。100 ミリ秒ごとに RSS を記録し、3 回の測定で観測した最大値の中央値は **165.8 MiB** でした。
