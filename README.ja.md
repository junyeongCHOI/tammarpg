![tammarpg](assets/tammarpg.png)

[English](README.md) · [한국어](README.ko.md) · [简体中文](README.zh-CN.md) · **日本語**

# tammarpg · PostgreSQL ジョブキュー

**Millions of jobs/sec.**

PostgreSQL. 1 vCPU. Just SQL

[SQL ベンチマーク](#ベンチマーク)では PostgreSQL とクライアントが 1 vCPU を共有し、**毎秒 3,374,195 件**を処理しました。4 バイトの ID を 1 ブロックに 1,000 件ずつ格納し、1 回のトランザクションで 8 ブロックを処理した結果です。[SDK の比較](#sdk-別の処理性能とメモリ使用量)には 256 バイトの本文を使いました。

tammarpg は Node.js、Bun、Go、Python、Rust で使える PostgreSQL ジョブキューです。実行日時や再試行回数を指定し、複数のキューに共通の取得上限を設定できます。同じコンシューマーグループのワーカーは処理を分担します。複数のグループが同じイベントを購読しても、本文の保存は一度で済みます。`orders:kr:paid` のようなトピックには、接頭辞単位で購読、流量制御、一時停止、重みを設定できます。

[Node.js (TypeScript)](#nodejs-で始める) · [Bun](sdk/bun/README.md) · [Go](sdk/go/README.md) · [Python](sdk/python/README.md) · [Rust](sdk/rust/README.md) · [よくある質問](#よくある質問) · [ベンチマーク](#ベンチマーク)

5 つの SDK はいずれも PostgreSQL 15 以上に直接接続します。Node.js、Bun、Python は同時に届いた発行リクエストを既定でまとめて送ります。Go では `Options.AutoBatch`、Rust では `with_auto_batch` で有効にできます。既定では 64 件に達するか 2 ミリ秒が経過すると送信します。

## Node.js で始める

PostgreSQL 15 以上と Node.js が必要です。Node.js は 22 系なら 22.15 以上、それ以外は 23.8 以上に対応しています。書き込み先の `PGHOST`、`PGPORT`、`PGUSER` を設定し、Node.js プロジェクト内でデータベース所有者として一度だけ実行します。レーン（lane）は番号で識別するキューです。以下のコマンドで 42 番のキューを作成します。

```sh
npm install git+https://github.com/junyeongCHOI/tammarpg.git#v1.8.0
export PGDATABASE=tammar_demo
createdb "$PGDATABASE"
psql -X -v ON_ERROR_STOP=1 -f node_modules/tammarpg/sql/install.sql
psql -X -c 'INSERT INTO tammarpg.lane (lane_id) VALUES (42)'
```

次のコードを `demo.mjs` に保存し、`node demo.mjs` を実行します。2 つのグループが `text.*` を購読してから、`hello` を一度だけ発行します。`uppercase` グループは大文字に変換した `HELLO` を、`length` グループは文字列の長さ `5` を出力します。

```js
import { Queue, uuidv7 } from 'tammarpg'

const queue = new Queue()
try {
  await queue.createConsumerGroup(42, 'uppercase', { filters: ['text.*'], maxRetries: 3 })
  await queue.createConsumerGroup(42, 'length', { filters: ['text.*'] })

  await queue.publishEvent(42, {
    eventId: uuidv7(),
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
- **再試行** — 処理に成功するとワーカーが完了を記録します。失敗した場合や 15 分以内に完了を確認できない場合は、グループの設定に従って再試行します。既定では再試行しません。`maxRetries` には 0〜100 を指定でき、`null` なら成功するかイベントの有効期間が終わるまで再試行します。上限に達した失敗は `deadLetters` で確認できます。ハンドラーが例外を投げると、実行中の処理を終えてからワーカーが停止し、呼び出し元にエラーを返します。
- **イベントを 1 件取り消す** — `cancelEvent(lane, eventId)` は、最初の処理、予約時刻、再試行を待っているイベントを取り消し、`'cancelled'` を返します。1 つのグループでもワーカーが処理中なら、何も変更せず `'processing'` を返します。`'not_waiting'` は、完了済み、期限切れ、失敗として保留中、または存在しないイベントを表します。第 3 引数にグループ名を渡すと、そのグループだけで取り消します。取り消した ID は使用済みのまま残るため、同じ ID で発行し直しても登録されません。
- **流量制御と一時停止** — グループ名に接頭辞は不要です。大文字と小文字を区別し、UTF-8 で 1〜256 バイトの名前を指定できます。前後の空白と制御文字は使えません。`createGroup('shared', 500)` でグループを作成し、`attachGroup(42, 'shared')` でキューを追加すると、グループ全体で毎秒 500 件まで取得できます。`pauseGroup` で新規取得だけを停止し、`resumeGroup` で再開します。

## トピックと必須コンシューマー

トピックは `orders:kr:paid` のように任意の深さのパスで名前を付けたレーンです。`topic(path)` はトピックのレーンを返し、初めて使うパスならレーンを作成します。接頭辞に設定した購読、流量制御、一時停止、重みは、後から作成したトピックを含め、その下のすべてのトピックに適用されます。これらはトピックやルールの作成時に反映するため、発行と取得のコストは番号で作成したレーンと同じです。

```js
await queue.createSubscription('ledger', ['orders:**'])
await queue.createSubscription('kr-billing', ['orders:kr:*', '~^orders:(jp|tw):paid$'])
await queue.setTopicLimit('orders:kr', 500)   // orders:kr 以下の合計で毎秒 500 件
await queue.setTopicWeight('orders:vip', 4)    // ワーカーの順番を 4 倍に

const lane = await queue.topic('orders:kr:paid')
await queue.publishEvent(lane, {
  eventId: uuidv7(),
  type: 'order.paid',
  payload: Buffer.from('{"id":7}'),
  required: ['ledger', 'fraud']   // fraud を登録するまで保持
})
```

- **パターン** — `*` は `:` で区切った区間 1 つに、`**` は区間の数に関係なく一致します。`ord*` のように区間の中に書いた `*` は、その区間の一部に一致します。`~` で始まるパターンは PostgreSQL の正規表現として扱います。`~^orders:(kr|jp):` のように `^` の後に固定文字列を置くと、その接頭辞の外にある新しいトピックでは正規表現を評価しません。`dropSubscription(group)` は新しいトピックとの照合だけを止め、作成済みのグループは残します。
- **遅れて起動するコンシューマー** — グループは作成後に発行されたイベントを受け取ります。ワーカーを後から起動すると、未完了の最も古いイベントから処理を続けます。グループがまだなくても必ず受け取るべきコンシューマーは、`required` に名前を指定してください。他のグループが先に処理を終えても、`createConsumerGroup` でその名前を登録するまでイベントと本文は残ります。
- **流量制御** — `setTopicLimit(prefix, capacity, windowSeconds)` は、接頭辞以下のすべてのトピックとコンシューマーの取得件数を合計で制限します。入れ子の制限はすべて適用されます。`orders` を 1,000 件、`orders:kr` を 100 件にすると、`orders:kr` 以下は共有する 1,000 件のうち最大 100 件を取得します。`clearTopicLimit(prefix)` は制限を解除します。
- **一時停止、再開、削除** — `pauseTopic(prefix, group?)` は 1 つまたはすべてのコンシューマーの取得を停止し、発行は引き続き受け付けます。`pauseTopic`、`pauseConsumerGroup`、登録待ちによる停止は別々に記録するため、1 つを再開しても他の停止は解除されません。`dropEvents(lane, { group, types })` と `dropTopicEvents(prefix, ...)` は待機中のイベントと失敗したイベントを破棄し、ワーカーが処理中のイベントには触れません。`dropConsumerGroup(lane, group)` はグループと残りのイベントを削除します。先に `required` からそのグループ名を外してください。残したままだと、次の発行がその名前を再び予約します。
- **公平な順番** — `runEventWorkers` は処理待ちのイベントがあるレーンを順に回り、1 回の順番でレーンごとに `burst` に重みを掛けた数のバッチを処理します。`setTopicWeight(prefix, null)` は重みを削除し、番号で作ったレーンには `setLaneWeight` で重みを設定します。独立した流れは別のトピックに発行してください。1 つのトピックにイベントが集中しても、他のトピックの処理は遅れません。
- **待機中のワーカー** — 処理するものがないワーカープールは 25 ms ごとにイベントを探し、クエリは毎分約 2,200 回になります。`maxIdleMs: 1000` を指定すると、見つからないたびに間隔を 2 倍にして最長 1 秒まで待ち、クエリは毎分約 60 回に減ります。その代わり、しばらく空いた後の最初のイベントは、その時間だけ開始が遅れることがあります。Go では `MaxIdleWait`、Python では `max_idle_delay`、Rust では `Queue::with_max_idle` です。
- **クエリなしの待機** — `sleep: true` を指定すると、250 ms の間処理するものがなければクエリを止めます。次の予約時刻、再試行時刻、完了期限になるか、発行、再送、再開、制限の変更を PostgreSQL が通知すると再開します。キューごとに、通知を受け取る接続をプールの外に 1 つ開きます。`LISTEN` はトランザクションモードのプーラーでは動作しないため、この接続は PostgreSQL に直接、またはセッションモードのプーラー経由でつなぐ必要があります。Go では `WorkerOptions.Sleep`、Python では `sleep=True`、Rust では `Queue::with_sleep` です。

## アプリケーションの接続で使う

`EventQueue` は、`Bun.sql` など既存の接続でコンシューマーグループの関数を実行します。接続プールもタイマーも作らず、`pg` も読み込みません。トランザクション内で呼び出すと、発行と完了の記録はアプリケーションの変更と一緒にコミットまたはロールバックされます。トランザクション分離レベルは PostgreSQL の既定値である `READ COMMITTED` にしてください。

```js
import { sql } from 'bun'
import { EventQueue, uuidv7 } from 'tammarpg/event-queue'

await sql.begin(async tx => {
  await tx`INSERT INTO orders (id) VALUES (7)`
  await new EventQueue(tx).publishEvent(42, { eventId: uuidv7(), type: 'order.paid', payload: Buffer.from('7') })
})

const queue = new EventQueue(sql)
let timer
async function run() {   // 発行のコミット後にも呼び出す
  clearTimeout(timer)
  let wait = 5_000   // データベースエラー後の待ち時間
  try {
    for (const scheduled of [false, true]) {
      for (const event of await queue.consumeEvents(42, 'billing', 10, { scheduled })) {
        try {
          await sql.begin(async tx => {
            await tx`UPDATE orders SET billed = true WHERE id = ${event.payload.toString()}`
            if (!await new EventQueue(tx).ackEvent(42, 'billing', event.receipt)) throw new Error('lease ended')
          })
        } catch (error) {
          await queue.failEvent(42, 'billing', event.receipt, String(error).slice(0, 500))
        }
      }
    }
    const waits = [await queue.eventWaitMs(42, 'billing'), await queue.eventWaitMs(42, 'billing', true)]
    wait = Math.min(...waits.map(ms => ms ?? Infinity))
  } catch (error) {
    console.error(error)
  }
  if (wait < Infinity) timer = setTimeout(run, Math.max(100, wait))
}
```

- **接続** — `unsafe(text, values)` が行オブジェクトの配列を返す接続を渡せます。`pg` では `{ unsafe: (text, values) => client.query(text, values).then(r => r.rows) }` を渡してください。
- **一括発行** — `publishEvents(lane, events)` は最大 1,000 件のイベントを 1 往復で発行し、それぞれが新規だったかどうかを返します。全件を保存するか、1 件も保存しません。`required` は全件で同じにしてください。8 件以上で、種別と予約時刻がすべて同じなら、最大 64 件ずつまとめて保存します。まとまりの件数より小さい `limit` で読み取ると行に分割され、1 件ずつ発行したイベントを読み取るよりコストが高くなるため、`limit` は 64 以上にしてください。
- **ポーリングなしの処理** — `eventWaitMs` は、イベントを取得できるようになるまでの時間をミリ秒で返します。予約、再試行、完了期限切れ、流量制御をすべて反映します。第 3 引数が `true` でなければ即時イベントだけが対象なので、予約イベントは別に取得し、時間も別に確認してください。`null` は、時間の経過だけで処理対象になるイベントがないことを表します。再試行を使い切ったイベントは完了期限が過ぎても計算に含まれないため、`deadLetters` で確認してください。発行、再送（`redriveEvents`）、必須グループの登録、再開、制限の引き上げの後は、待機中のワーカーを起こしてください。`failEvent` は再試行の時刻を早めるため、呼び出したワーカーがタイマーを設定し直す必要があります。他の未完了のトランザクションがロックしたイベントも取得可能とみなすため、空の取得の後は 100 ms 以上待ち、空が続く間は間隔を延ばしてください。
- **1 段階につき 1 クエリ** — `nextEvents(lane, group, limit, { receipts })` は `receipts` の完了を記録し、即時イベントと予約イベントを期日の早いほうから取得します。取得できるものがなければ `waitMs` を返します。流量制御がある場合は、完了の記録が待たされないように、取得は次の呼び出しに回します。トランザクション内で `receipts` を渡すと、そのコミットで次のイベントの完了期限も始まります。ロールバックした場合は、返されたイベントを処理せずに破棄してください。
- **トランザクションの中断** — レーンにそのイベント種別を受け取るグループがない場合や、同じ ID を別の内容で使用済みの場合、発行は例外を出し、トランザクションも中断されます。`dropConsumerGroup` は、完了を記録してから発行するトランザクションとデッドロックになることがあるため、グループのワーカーを止めてから呼び出してください。
- **マイグレーションでのインストール** — `sql/install-events.sql` にはイベント用のテーブルと関数だけが含まれ、psql は不要です。所有者として 1 つのトランザクションで実行し、レーンとグループを作成してから `SELECT tammarpg.grant_events('app_role')` で権限を付与してください。このロールは、すべてのレーンで発行、処理、グループの作成、再送、破棄、取り消しができます。1.5.1 以降をインストール済みの場合は、このファイルの代わりに[アップグレード](#151-以降からのアップグレード)を行い、同じ方法で権限を付与してください。
- **メンテナンス** — 完了期限を過ぎたイベントは、処理待ちがないときの取得か `maintain()` で回収されるため、イベント専用のインストールでは pg_cron も毎秒の処理も不要です。1 日 1 回など定期的に `maintain()` を呼び出すと、完了したイベントと、完了から 24 時間を過ぎた ID を削除します。失敗したイベントは削除しません。

## 運用

次のコマンドは必要なものだけ実行します。最初のコマンドは、作成済みのサービスロールに全レーンの発行権限と処理権限をそれぞれ付与します。信頼できるサーバーでのみ使用してください。次のコマンドはスキーマ所有者が定期処理を登録するためのものです。`postgres` に pg_cron 1.5 以上を事前に読み込み、バックグラウンドワーカーを有効にしてください。

```sh
psql -X -v publisher=app_publisher -v worker=app_worker -f node_modules/tammarpg/sql/grant.sql
psql -X -f node_modules/tammarpg/sql/cron/register.sql
```

pg_cron を使わない場合は、自動コミットを有効にした個別の接続で `CALL tammarpg.cron_groups()` を毎秒、`CALL tammarpg.cron_maintenance(1,6,24,0)` を毎分実行します。完了期限を過ぎたイベントを処理し、不要な本文と古い ID を削除します。未解決の失敗については本文を保持します。本文をデコードできないイベントはグループの再試行ポリシーに従って処理され、`deadLetters` の一覧に `payloadError` 付きで表示されます。

### TLS

自分で管理していないネットワークを経由する場合は、接続を暗号化し、サーバー証明書も検証してください。この設定がないと、ドライバーが平文で接続したり、どの証明書でも受け入れたりすることがあります。サーバー側で平文接続を拒否するには、`pg_hba.conf` で `hostssl` を使います。

| ドライバー | 設定 |
| --- | --- |
| `pg` | 接続文字列に `sslmode=verify-full`、またはオプションに `ssl: true` |
| `Bun.sql` | URL に `sslmode=verify-full`。`tls: true` は暗号化のみで、証明書を検証しない |
| pgx | 接続文字列に `sslmode=verify-full`、または `PGSSLMODE=verify-full` |
| asyncpg | `Queue.connect(dsn, ssl=ssl.create_default_context())` |
| `tokio-postgres` | 接続文字列に `sslmode=require` を指定し、[TLS コネクター](sdk/rust/README.md#tls)を渡す |

プライベート CA が署名した証明書の場合は、ルート証明書も指定してください。

### 1.5.1 以降からのアップグレード

スキーマの所有者として、書き込み先の DB で 1 回実行してください。psql が必要です。

```sh
psql -X -v ON_ERROR_STOP=1 -f node_modules/tammarpg/sql/upgrade.sql
```

1 つのトランザクションで実行し、待機中のジョブと権限はそのまま残ります。実行中もクライアントは発行と処理を続けられます。既存のロールで `cancelEvent` や `sleep` など新しい機能を使うには、権限の付与をもう一度実行してください。

### WAL とストレージ

イベントやジョブの ID には `uuidv7()` のような時系列順の ID を使ってください。ランダムな UUIDv4 はインデックスの任意のページに入り、チェックポイント後に初めて変更されたページは 8 KiB 全体が WAL に書かれます。履歴に 100 万件の ID がある状態で、ランダムな ID はイベントあたり約 6.3 KB、UUIDv7 は約 2.6 KB の WAL を書きました。`wal_compression = zstd` を有効にし、チェックポイントの間隔（`checkpoint_timeout`、`max_wal_size`）を広げると、残るページイメージも減ります。

イベントの処理が終わると、メンテナンスが本文を消去するため、行が書き直されます。所有者が `SELECT tammarpg.keep_event_bodies(1024)` を実行すると、1,024 バイト以下の本文は ID を削除するまでそのまま残ります。100 バイトの本文を 1 回に 640 件ずつ整理した場合、この処理の WAL はイベントあたり約 480 バイトから 130 バイトに減りました。1 件ずつ整理する場合は減りませんでした。残した本文は 24 時間ストレージを使うため、本文が小さい場合にだけ使ってください。`0` を渡すと既定の動作に戻ります。

次の行はメンテナンスでは削除されません。

- 失敗したイベントは本文とともに残ります。コンシューマーグループの失敗は再送または破棄できますが、キューのジョブの失敗を破棄する関数はありません。
- 一時停止したコンシューマーグループにも新しいイベントは届きます。TTL のないイベントはそのグループが処理するまで残ります。まだ登録していない必須コンシューマーのために保持したイベントも同じです。`dropEvents` と `dropConsumerGroup` で削除できます。
- `history_hours=0` の場合、完了したすべての ID を保持します。`keep_event_bodies` で残した本文も一緒に残ります。

`cron/register.sql` は成功した pg_cron の実行記録を 1 時間、それ以外を 7 日間保持します。実行記録が不要なら `cron.log_run = off` を設定してください。

Aurora Serverless では、ワーカーの `readLoad` に `auroraWriterLoad(...)` を渡すと、CloudWatch からライターの容量を取得できます。処理時間と利用可能な接続数を見ながら、容量単位あたりのワーカー数（`workersPerUnit`）と上限（`max`）を調整してください。

### コストを抑える設定

最小容量が 0 ACU の Aurora のようなサーバーレス DB は、開いている接続がないときだけ停止します。`runEventWorkers` は `sleep: true` でも接続を 1 つ保持します。`runEventWorkers` や pg_cron の代わりに [`eventWaitMs`](#アプリケーションの接続で使う) でワーカーを起こす時刻を決め、ドライバーがアイドル接続を閉じることを確認してください。

| ドライバー | アイドル接続を閉じるタイミング |
| --- | --- |
| `pg` | 10 秒後 |
| `Bun.sql` | `idleTimeout`（秒）を設定した場合のみ |
| pgx | 30 分後。`pool_max_conn_idle_time` で変更 |
| asyncpg | 5 分後。ただし `Queue.connect` は `min_size=0` を渡さない限り 1 つを維持 |
| `tokio-postgres` | クライアントを所有する `Queue` を破棄したときのみ |

- **完了期限** — `ackTimeoutMs` は最も長い処理時間より少しだけ長くしてください。再試行するグループでは、他のワーカーが処理中のイベントがあると、取得できるイベントがなかったワーカーもその完了期限にもう一度起きます。既定値は 15 分です。
- **読み取り件数** — イベントをまとめて発行するレーンでは、`limit` を 64 以上にしてください。
- **処理量が多い場合の vacuum** — 1 件ずつ毎秒 2,000 件を処理したとき、`autovacuum_naptime` を既定の 60 秒から 10 秒に下げると、1 回の取得で読むブロックが約 3 分の 1 に減りました。処理量が少なければ変更は不要です。

## よくある質問

### Redis や PostgreSQL の拡張機能は必要ですか？

必要ありません。PostgreSQL がジョブを保存し、アプリケーションのワーカーが実行します。[定期メンテナンス](#運用)には `pg_cron` を使うか、外部のスケジューラーで同じ SQL を実行します。

### Go で発行したイベントを Python で処理できますか？

はい。イベントの発行前にコンシューマーグループを作成するか、`required` にグループ名を指定してください。5 つの SDK は同じテーブルと本文の形式を使うため、一括圧縮したイベントも読み取れます。Node.js と Bun の TypeScript API は共通です。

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

### SDK 別の処理性能とメモリ使用量

Apple M5 で tammarpg 1.2.0 を測定しました。PostgreSQL 17.12、発行側、受信側を別々の Linux arm64 コンテナで同時に実行し、**各コンテナに 1 vCPU と 1 GiB** を割り当てました。Node.js 22.23.2 ではオプションの Node-API モジュールを有効にしました。ほかの環境は Bun 1.4.5、Go 1.26.4、Python 3.12.16、Rust 1.100.1 です。

全 SDK で同じキュー、同じ UUID、ランダムな Base64 文字列からなる 256 バイトの本文を使いました。発行側と受信側でそれぞれ最大 10 接続を使い、PostgreSQL の `fsync` と `synchronous_commit` を有効にしました。最初の発行または取得から、発行と完了確認の両方が終わるまでを計測しました。受信側で ID と本文のチェックサムを照合し、重複がないことを確認しました。入力の準備とアプリケーション固有の処理は含みません。

- **単発**は自動バッチを無効にして、発行側と受信側でそれぞれ 1 件または 64 件を並行処理し、1 件ずつコミットします。64 件を同時に要求しても、発行側と受信側が同時に実行する単発クエリはそれぞれ最大 2 本です。
- **自動**は単発の発行を 64 回または 512 回同時に呼び出します。**一括**は同じ件数を 1 回で送ります。受信側も同じ件数を上限に取得し、まとめて完了を記録します。明記した場合を除き、圧縮は有効です。
- 条件ごとにプロセスを 3 回起動しました。毎回ウォームアップ後に、単発は 8,192 件を 1 回、一括 64 件は 8,192 件を 3 回、ほかは 65,536 件を 3 回測定しました。表は全測定値の中央値です。

#### 1 秒あたりの完了件数

| 方式 | Node.js | Bun | Go | Python | Rust |
| --- | ---: | ---: | ---: | ---: | ---: |
| 単発 1 件 | 2,198 | 2,871 | 2,578 | 2,067 | 2,817 |
| 単発 64 件並行 | 3,528 | 3,311 | 3,897 | 2,792 | 3,070 |
| 自動 64 件、圧縮なし | 76,687 | 66,283 | 77,904 | 52,782 | 90,452 |
| 自動 64 件 | 95,127 | 70,079 | 99,307 | 64,036 | 94,451 |
| 自動 512 件 | 239,604 | 253,699 | 217,815 | 100,775 | 213,732 |
| 一括 64 件 | 78,585 | 66,112 | 101,732 | 68,666 | 133,655 |
| 一括 512 件 | 254,089 | 264,956 | 270,059 | 193,181 | 298,762 |

#### ピークメモリ使用量（MiB）

各欄は **発行側 / 受信側** の順です。プロセスが物理メモリ上に保持した容量（RSS）の最大値を 3 回測定し、中央値を示しています。発行側には準備済みの入力も含みます。

| 方式 | Node.js | Bun | Go | Python | Rust |
| --- | ---: | ---: | ---: | ---: | ---: |
| 単発 1 件 | 73.3 / 68.4 | 72.9 / 71.1 | 17.0 / 13.7 | 35.6 / 31.2 | 10.7 / 10.9 |
| 単発 64 件並行 | 72.2 / 70.2 | 76.6 / 77.3 | 17.7 / 13.9 | 35.8 / 31.3 | 10.8 / 10.6 |
| 自動 64 件、圧縮なし | 135.0 / 81.0 | 153.0 / 85.1 | 73.2 / 18.4 | 77.1 / 42.4 | 28.3 / 10.8 |
| 自動 64 件 | 150.4 / 81.6 | 156.7 / 82.6 | 72.8 / 17.8 | 77.6 / 42.8 | 28.6 / 11.1 |
| 自動 512 件 | 143.5 / 83.9 | 172.4 / 92.3 | 75.1 / 20.0 | 78.7 / 43.6 | 30.4 / 11.0 |
| 一括 64 件 | 101.7 / 73.8 | 74.1 / 70.8 | 20.1 / 13.7 | 36.4 / 31.8 | 10.9 / 10.8 |
| 一括 512 件 | 190.1 / 85.7 | 177.6 / 91.6 | 70.4 / 20.1 | 77.4 / 43.6 | 28.7 / 10.9 |

[以前の Node.js と pg-boss の比較、データベース使用量](https://github.com/junyeongCHOI/tammarpg/blob/0fe4d4334a6fc28fae1e4e75c9ea70e34fd81dc4/README.ja.md#ベンチマーク)

### 4 万キューでの処理性能

同じ Mac 上でコンテナの制限を設けず、SDK ごとに 1 プロセスで発行と受信を行いました。毎回 PostgreSQL 17.12 に新しいデータベースを作成し、4 万キューを 200 グループに分けました。このうち 2 キューにそれぞれ 2,097,152 件を投入しました。6 つの発行タスクが 224 バイトの本文を 256 件ずつ送り、ワーカーは最大 64 件ずつ取得しました。開始から 1.8 秒後にワーカーに通知する処理能力の値を 4 から 12 に引き上げました。処理中にキューやグループの停止と再開を計 12 回繰り返し、別の 200 キューで 12,800 件が期限切れになりました。

| SDK | 完了件数/秒 | 処理（秒） | 最終クリーンアップ（秒） | 最大 RSS（MiB） |
| --- | ---: | ---: | ---: | ---: |
| Node.js | 302,869 | 13.85 | 1.62 | 158.4 |
| Bun | 289,334 | 14.50 | 1.66 | 125.1 |
| Go | 304,957 | 13.75 | 1.68 | 40.3 |
| Python | 145,763 | 28.77 | 0.86 | 41.5 |
| Rust | 238,669 | 17.57 | 1.41 | 14.0 |

毎回 4,194,304 件を欠落も重複もなく処理し、残った本文を削除しました。各列は 3 回の中央値です。この測定では Node.js 22.21.1 と Python 3.12.12 を使いました。
