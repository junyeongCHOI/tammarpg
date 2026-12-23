![tammarpg](assets/tammarpg.png)

[English](README.md) · [한국어](README.ko.md) · **简体中文** · [日本語](README.ja.md)

# tammarpg · PostgreSQL 任务队列

**Millions of jobs/sec.**

PostgreSQL. 1 vCPU. Just SQL

[SQL 基准测试](#基准测试)中，PostgreSQL 与客户端共用 1 个 vCPU，**每秒完成 3,374,195 个任务**。每个 ID 占 4 字节，每块包含 1,000 个 ID，每次事务处理 8 块。[SDK 对比测试](#各-sdk-的吞吐量与内存占用)使用 256 字节的正文。

tammarpg 是适用于 Node.js、Bun、Go、Python 和 Rust 的 PostgreSQL 任务队列。你可以安排执行时间、设置重试次数，并为多个队列设置共同的领取速率上限。同一消费组内的工作进程分担任务。多个消费组独立处理同一事件时，数据库只保存一份正文。`orders:kr:paid` 这样的主题可以按前缀设置订阅、限速、暂停和权重。

[Node.js (TypeScript)](#nodejs-快速开始) · [Bun](sdk/bun/README.md) · [Go](sdk/go/README.md) · [Python](sdk/python/README.md) · [Rust](sdk/rust/README.md) · [常见问题](#常见问题) · [基准测试](#基准测试)

五种 SDK 都直接连接 PostgreSQL 15 及以上版本。Node.js、Bun 和 Python 默认合并并发发布请求。Go 通过 `Options.AutoBatch` 开启，Rust 通过 `with_auto_batch` 开启。默认攒够 64 条或等待 2 毫秒就发送。

## Node.js 快速开始

需要 PostgreSQL 15 或更高版本。Node.js 22.x 需使用 22.15 以上版本，其他版本需为 23.8 或更高。设置 `PGHOST`、`PGPORT` 和 `PGUSER`，确保连接到可写实例。在 Node.js 项目中以数据库所有者身份执行以下命令一次。通道（lane）是用编号区分的队列。以下命令会创建编号为 42 的队列。

```sh
npm install git+https://github.com/junyeongCHOI/tammarpg.git#v1.8.0
export PGDATABASE=tammar_demo
createdb "$PGDATABASE"
psql -X -v ON_ERROR_STOP=1 -f node_modules/tammarpg/sql/install.sql
psql -X -c 'INSERT INTO tammarpg.lane (lane_id) VALUES (42)'
```

将下面的代码保存为 `demo.mjs`，然后运行 `node demo.mjs`。两个消费组先订阅 `text.*`，随后只发布一次 `hello`。`uppercase` 组输出转换为大写的 `HELLO`，`length` 组输出字符串的长度 `5`。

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

在 macOS 和 Linux 上，可运行 `npm --prefix node_modules/tammarpg run build:native` 构建可选的 Node-API 模块，一次计算多条消息的哈希值。构建需要 Python 和 C 编译器。未安装该模块或设置了 `TAMMARPG_NATIVE=0` 时，SDK 会使用 Node.js 内置函数。

## 处理多个队列中的任务

`processEvents` 从指定队列处理一批任务后返回。`runEventWorkers` 会持续轮询具有同名消费组的队列，处理其中待执行的任务。下面的示例每批最多处理 64 条任务，最多同时处理 8 批。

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

- **定时与过期** — 将 `scheduledAt` 设为指定时间的 `Date` 对象，并用 `scheduled: true` 单独启动定时任务的工作进程。`publishEvent` 的最后一个参数是有效时长，单位为毫秒。定时事件从预定时间开始计时。
- **重试** — 处理函数执行成功后，工作进程会确认完成。如果处理失败或 15 分钟内没有收到确认，队列会按消费组的设置重试。默认不重试。`maxRetries` 可设为 0 至 100，设为 `null` 则一直重试，直到成功或事件的有效期结束。可用 `deadLetters` 查看达到重试上限后仍然失败的事件。如果处理函数抛出异常，工作进程会在完成手头的任务后停止，并将错误返回给调用方。
- **取消单个事件** — `cancelEvent(lane, eventId)` 取消正在等待首次处理、预约时间或重试的事件，并返回 `'cancelled'`。只要有一个消费组的工作进程正在处理它，就不做任何改动，返回 `'processing'`。`'not_waiting'` 表示事件已完成、已过期、已成为失败事件或不存在。第三个参数传入消费组名称时，只在该消费组中取消。取消后的 ID 仍视为已使用，用同一 ID 再次发布不会生效。
- **限速与暂停** — 组名无需前缀，区分大小写，按 UTF-8 编码占 1 至 256 字节。组名不能包含控制字符，首尾不能有空白字符。调用 `createGroup('shared', 500)` 创建组，再用 `attachGroup(42, 'shared')` 关联队列。组内所有队列合计每秒最多领取 500 条任务。`pauseGroup` 暂停领取新任务，期间仍可发布事件。`resumeGroup` 恢复领取。

## 主题与必需消费者

主题是用任意深度路径命名的通道，例如 `orders:kr:paid`。`topic(path)` 返回主题对应的通道，首次使用某个路径时会创建通道。在前缀上设置的订阅、限速、暂停和权重适用于其下所有主题，包括之后创建的主题。这些设置在创建主题或规则时就已生效，因此发布和领取的开销与按编号创建的通道相同。

```js
await queue.createSubscription('ledger', ['orders:**'])
await queue.createSubscription('kr-billing', ['orders:kr:*', '~^orders:(jp|tw):paid$'])
await queue.setTopicLimit('orders:kr', 500)   // orders:kr 下所有主题合计每秒 500 条
await queue.setTopicWeight('orders:vip', 4)    // 工作进程轮次变为 4 倍

const lane = await queue.topic('orders:kr:paid')
await queue.publishEvent(lane, {
  eventId: uuidv7(),
  type: 'order.paid',
  payload: Buffer.from('{"id":7}'),
  required: ['ledger', 'fraud']   // 保留到 fraud 注册为止
})
```

- **模式** — `*` 匹配 `:` 之间的一段，`**` 匹配任意段数。写在段内的 `*`（如 `ord*`）匹配该段的一部分。以 `~` 开头的模式按 PostgreSQL 正则表达式处理。像 `~^orders:(kr|jp):` 这样在 `^` 后写固定文本，该前缀之外的新主题就不再计算这条正则。`dropSubscription(group)` 只停止匹配新主题，已创建的消费组保留不变。
- **晚启动的消费者** — 消费组只接收自身创建后发布的事件。工作进程晚启动时，会从最早一条未完成的事件继续处理。如果某个消费者在消费组尚未创建时也必须收到事件，请把名称放进 `required`。即使其他消费组先处理完毕，事件及其消息体也会一直保留，直到 `createConsumerGroup` 注册该名称。
- **限速** — `setTopicLimit(prefix, capacity, windowSeconds)` 限制前缀下所有主题和消费者合计领取的任务数。嵌套的限制同时生效。将 `orders` 设为 1,000 条、`orders:kr` 设为 100 条后，`orders:kr` 下最多领取共享的 1,000 条中的 100 条。`clearTopicLimit(prefix)` 解除限制。
- **暂停、恢复与删除** — `pauseTopic(prefix, group?)` 暂停一个或全部消费者的领取，期间仍可发布。`pauseTopic`、`pauseConsumerGroup` 和等待注册造成的暂停分别记录，恢复其中一个不会解除其他暂停。`dropEvents(lane, { group, types })` 和 `dropTopicEvents(prefix, ...)` 丢弃排队中的事件和失败事件，但不会动工作进程正在处理的事件。`dropConsumerGroup(lane, group)` 删除消费组及其剩余事件。请先从 `required` 中去掉该消费组名称，否则下一次发布会再次预留这个名称。
- **公平轮转** — `runEventWorkers` 轮流处理有待处理事件的通道，每个通道每轮处理 `burst` 乘以权重的批数。`setTopicWeight(prefix, null)` 删除权重，编号创建的通道用 `setLaneWeight` 设置权重。相互独立的事件流请发布到不同主题，这样一个主题的突发流量不会拖慢其他主题。
- **空闲的工作进程** — 没有事件可处理时，工作进程池每 25 毫秒查找一次，每分钟约 2,200 次查询。设置 `maxIdleMs: 1000` 后，每次没有找到就把间隔加倍，最长 1 秒，查询降到每分钟约 60 次。代价是空闲一段时间后的第一个事件最多可能晚这么久才开始处理。Go 中为 `MaxIdleWait`，Python 中为 `max_idle_delay`，Rust 中为 `Queue::with_max_idle`。
- **无查询等待** — 设置 `sleep: true` 后，如果 250 毫秒内没有事件可处理，工作进程池就停止发送查询。到了下一个预约时间、重试时间或确认期限，或者 PostgreSQL 通知有发布、重新投递、恢复或限速变更时，它会恢复工作。每个队列会在连接池之外打开一个连接来接收通知。`LISTEN` 在事务模式的连接池代理中不起作用，因此该连接必须直连 PostgreSQL，或经由会话模式的代理。Go 中为 `WorkerOptions.Sleep`，Python 中为 `sleep=True`，Rust 中为 `Queue::with_sleep`。

## 使用应用自己的数据库连接

`EventQueue` 在应用已有的连接（例如 `Bun.sql`）上执行消费组函数。它不创建连接池，不启动定时器，也不加载 `pg`。在事务中调用时，发布和确认会与应用自身的写入一起提交或回滚。事务隔离级别必须是 PostgreSQL 默认的 `READ COMMITTED`。

```js
import { sql } from 'bun'
import { EventQueue, uuidv7 } from 'tammarpg/event-queue'

await sql.begin(async tx => {
  await tx`INSERT INTO orders (id) VALUES (7)`
  await new EventQueue(tx).publishEvent(42, { eventId: uuidv7(), type: 'order.paid', payload: Buffer.from('7') })
})

const queue = new EventQueue(sql)
let timer
async function run() {   // 发布提交后也要调用
  clearTimeout(timer)
  let wait = 5_000   // 数据库出错后的等待时间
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

- **连接** — 只要 `unsafe(text, values)` 返回行对象数组，就可以传入该连接。使用 `pg` 时请传入 `{ unsafe: (text, values) => client.query(text, values).then(r => r.rows) }`。
- **批量发布** — `publishEvents(lane, events)` 通过一次往返发布最多 1,000 个事件，要么全部保存，要么全不保存，并逐个返回是否为新事件。所有事件的 `required` 必须相同。达到 8 个且类型和预约时间全部相同时，会按每包最多 64 个保存。读取时 `limit` 小于包内事件数会把整包拆成行，成本高于读取逐个发布的事件，因此 `limit` 应不小于 64。
- **无需轮询** — `eventWaitMs` 返回距离可以取到事件的毫秒数，已计入预约、重试、确认超时和限速。第三个参数不为 `true` 时只针对即时事件，因此预约事件要单独读取，也要单独查询等待时间。`null` 表示没有会自行到期的事件。重试次数已用完的事件即使确认超时也不计入，请用 `deadLetters` 查看。发布、重新投递（`redriveEvents`）、注册必需消费组、恢复或提高限速之后，请唤醒休眠的工作进程。`failEvent` 会提前重试时间，因此调用它的工作进程需要重新设置定时器。被其他未结束事务锁定的事件也算作可读取，因此读取为空后请至少等待 100 毫秒，持续为空时逐次延长间隔。
- **每步一条语句** — `nextEvents(lane, group, limit, { receipts })` 先确认 `receipts`，再读取即时事件和预约事件，到期早的一类优先；没有可读取的事件时返回 `waitMs`。如果设有限速，读取会留到下一次调用，确认不会因限速而等待。在事务中传入 `receipts` 时，下一批事件的确认时限也随这次提交开始。如果事务回滚，请丢弃它返回的事件，不要处理。
- **事务中止** — 如果通道上没有消费组接收该事件类型，或同一 ID 已用于其他内容，发布会抛出异常并中止事务。`dropConsumerGroup` 可能与先确认再发布的事务发生死锁，请先停止该组的工作进程再调用。
- **通过迁移安装** — `sql/install-events.sql` 只包含事件所需的表和函数，不依赖 psql。请由所有者在一个事务中执行，创建通道和消费组后，用 `SELECT tammarpg.grant_events('app_role')` 授权。该角色可以在所有通道上发布、消费、创建消费组、重新投递、丢弃和取消事件。如果已安装 1.5.1 或更高版本，请改为[升级](#从-151-或更高版本升级)，然后以同样方式授权。
- **维护** — 确认超时的事件会在没有待处理事件的读取或 `maintain()` 中回收，因此仅含事件的安装不需要 pg_cron，也不需要每秒任务。定期（例如每天一次）调用 `maintain()`，即可删除已完成的事件以及完成超过 24 小时的 ID。失败事件不会被删除。

## 运维

以下两条命令可按需分别执行。第一条为两个已有的服务角色分别授予所有通道的发布和消费权限。仅限可信的后端服务使用。第二条由数据库模式所有者执行，用于注册定期维护任务。请在 `postgres` 中预加载 pg_cron 1.5 或更高版本，并启用后台工作进程。

```sh
psql -X -v publisher=app_publisher -v worker=app_worker -f node_modules/tammarpg/sql/grant.sql
psql -X -f node_modules/tammarpg/sql/cron/register.sql
```

如果不使用 pg_cron，请分别通过开启自动提交的独立连接，每秒执行一次 `CALL tammarpg.cron_groups()`，每分钟执行一次 `CALL tammarpg.cron_maintenance(1,6,24,0)`。这些任务会处理确认超时的事件，清理无用的正文和旧 ID。尚未解决的失败事件会保留正文。正文无法解码的事件按消费者组的重试策略处理，并在 `deadLetters` 的结果中带有 `payloadError`。

### TLS

如果连接经过不受你控制的网络，请加密连接并验证服务器证书。没有这些设置时，驱动可能使用明文连接，或接受任意证书。要让服务器拒绝明文连接，请在 `pg_hba.conf` 中使用 `hostssl` 条目。

| 驱动 | 设置 |
| --- | --- |
| `pg` | 连接字符串中使用 `sslmode=verify-full`，或在选项中设置 `ssl: true` |
| `Bun.sql` | URL 中使用 `sslmode=verify-full`。`tls: true` 只加密，不验证证书 |
| pgx | 连接字符串中使用 `sslmode=verify-full`，或设置 `PGSSLMODE=verify-full` |
| asyncpg | `Queue.connect(dsn, ssl=ssl.create_default_context())` |
| `tokio-postgres` | 连接字符串中使用 `sslmode=require`，并传入 [TLS 连接器](sdk/rust/README.md#tls) |

如果证书由私有 CA 签发，还需指定其根证书。

### 从 1.5.1 或更高版本升级

由数据库模式所有者在写入实例上执行一次，需要 psql。

```sh
psql -X -v ON_ERROR_STOP=1 -f node_modules/tammarpg/sql/upgrade.sql
```

整个过程在一个事务中完成，排队中的任务和权限保持不变，期间客户端可以继续发布和消费。如需让现有角色使用 `cancelEvent`、`sleep` 等新增功能，请重新执行授权。

### WAL 与存储空间

事件和任务 ID 请使用 `uuidv7()` 这类按时间递增的 ID。随机的 UUIDv4 会落在索引的任意页上，而检查点之后首次修改的页会把整页 8 KiB 写入 WAL。在历史中保留 100 万个 ID 时，随机 ID 每个事件约写入 6.3 KB WAL，UUIDv7 约为 2.6 KB。开启 `wal_compression = zstd` 并拉长检查点间隔（`checkpoint_timeout`、`max_wal_size`）可以进一步减少剩余的整页镜像。

事件处理完成后，维护任务会清除其正文，这需要重写整行。由所有者执行 `SELECT tammarpg.keep_event_bodies(1024)` 后，不超过 1,024 字节的正文会一直保留到 ID 被删除。正文为 100 字节、每次清理 640 个事件时，这一步的 WAL 从每个事件约 480 字节降到 130 字节。每次只清理一个事件时没有减少。保留的正文会占用 24 小时的存储空间，因此只适合较小的正文。传入 `0` 可恢复默认行为。

以下数据不会被维护任务删除：

- 失败事件会连同正文一起保留。消费者组的失败事件可以重新投递或丢弃，但队列任务的失败没有丢弃函数。
- 已暂停的消费者组仍会收到新事件。没有 TTL 的事件会一直保留到该组处理为止，为尚未注册的必需消费者保留的事件也是如此。可用 `dropEvents` 和 `dropConsumerGroup` 删除。
- 当 `history_hours=0` 时，所有已完成的 ID 都会保留，`keep_event_bodies` 留下的正文也一并保留。

`cron/register.sql` 会将成功的 pg_cron 运行记录保留 1 小时，其他结果保留 7 天。如果不需要运行记录，请设置 `cron.log_run = off`。

在 Aurora Serverless 上，将 `auroraWriterLoad(...)` 传给工作进程池的 `readLoad`，即可从 CloudWatch 获取写入实例的容量。根据处理延迟和可用连接数调整每个容量单位的并发数（`workersPerUnit`）和并发上限（`max`）。

### 降低成本

最小容量为 0 ACU 的 Aurora 等无服务器数据库，只有在没有打开的连接时才会暂停。即使设置 `sleep: true`，`runEventWorkers` 也会保持一个连接。请用 [`eventWaitMs`](#使用应用自己的数据库连接) 决定唤醒工作进程的时间，不要使用 `runEventWorkers` 或 pg_cron，并确认驱动会关闭空闲连接。

| 驱动 | 关闭空闲连接的时机 |
| --- | --- |
| `pg` | 10 秒后 |
| `Bun.sql` | 仅在设置 `idleTimeout`（秒）后 |
| pgx | 30 分钟后，可用 `pool_max_conn_idle_time` 修改 |
| asyncpg | 5 分钟后，但 `Queue.connect` 会保留一个，除非传入 `min_size=0` |
| `tokio-postgres` | 仅在释放持有该客户端的 `Queue` 时 |

- **确认期限** — `ackTimeoutMs` 只需略长于最长的处理时间。在启用重试的消费组中，如果其他工作进程还有未确认的事件，没有读到事件的工作进程也会在该期限到达时再醒来一次。默认值为 15 分钟。
- **读取数量** — 对于批量发布的通道，`limit` 应不小于 64。
- **高吞吐时的 vacuum** — 每秒逐个处理 2,000 个事件时，将 `autovacuum_naptime` 从默认的 60 秒降到 10 秒，每次领取读取的块数降到约三分之一。吞吐量较低时无需调整。

## 常见问题

### 需要 Redis 或 PostgreSQL 扩展吗？

不需要。PostgreSQL 存储任务，应用程序的工作进程负责执行。可用 `pg_cron` 进行[定期维护](#运维)，也可通过外部调度器执行相同的 SQL。

### 可以用 Go 发布事件，再用 Python 处理吗？

可以。请在发布事件前创建消费组，或在 `required` 中写上消费组名称。五种 SDK 共用相同的表和消息格式，也能读取其他 SDK 批量压缩的事件。Node.js 和 Bun 共用同一套 TypeScript API。

### 同一个任务可能执行两次吗？

可能。如果工作进程在任务完成后、确认前退出，启用了重试的消费组可能再次执行该任务。请在处理函数中用 `eventId` 检查任务是否已经完成。重试发布时，保持 ID 和内容不变。默认情况下，任务完成后 ID 至少保留 24 小时。

## 基准测试

### SQL 固定块

在 Apple M5 上的一个 Linux arm64 容器中，PostgreSQL 17.12 和一个使用 `libpq` 的 C 客户端共用 **1 个 vCPU 和 1 GiB 内存**。测试使用 [7f4493f](https://github.com/junyeongCHOI/tammarpg/commit/7f4493ff7b248ffb56efc8df3614ebeaee276fa5) 版本的[固定块 SQL 函数](sql/batches/blocks.sql)，每块包含 1,000 个不同的任务 ID。入队（`enqueue_block`）、领取（`consume_block`）和确认（`ack_block`）分别在三个事务中提交。客户端在确认前逐字节核对收到的数据。测试开启了 `fsync` 和 `synchronous_commit`。

| ID 大小 | 每次事务处理的块数 | 每轮任务数 × 轮数 | 每秒完成数中位数 | 每秒完成数范围 |
| ---: | ---: | ---: | ---: | ---: |
| 4 字节 | 1 | 1,024,000 × 5 | **1,943,353** | 1,910,299–1,989,951 |
| 4 字节 | 8 | 4,096,000 × 7 | **3,374,195** | 3,174,283–3,854,575 |
| 16 字节 | 8 | 4,096,000 × 7 | **3,433,442** | 1,249,231–3,606,334 |

在另一次连续测试中，每次事务处理 8 块，每个 ID 占 4 字节。客户端在 **12.66 秒**内确认了 32,768,000 个任务，折合每秒 2,588,657 个。16 字节 ID 的各轮结果差异较大，按 7 轮总任务数除以总耗时计算，每秒完成 1,977,944 个。

预热后，计时从入队开始，涵盖领取、核对正文和确认，不包括应用程序的业务处理。固定块中的每个任务最多投递一次。如需自动重试或让多个消费组订阅同一事件，请使用消费组。

### 各 SDK 的吞吐量与内存占用

在 Apple M5 上测试 tammarpg 1.2.0。PostgreSQL 17.12、发布端和消费端分别在三个 Linux arm64 容器中同时运行，**每个容器分配 1 个 vCPU 和 1 GiB 内存**。Node.js 22.23.2 启用了可选的 Node-API 模块。其他版本为 Bun 1.4.5、Go 1.26.4、Python 3.12.16 和 Rust 1.100.1。

所有 SDK 使用同一队列、同一组 UUID 和相同的 256 字节随机 Base64 正文。发布端和消费端各使用最多 10 个连接。PostgreSQL 开启了 `fsync` 和 `synchronous_commit`。从首次发布或读取开始计时，直到发布和消费确认全部完成。消费端校验 ID 和正文校验和，并检查重复投递。准备输入和执行业务逻辑的时间不计入结果。

- **单条**关闭自动合并，发布端和消费端各自并发处理 1 条或 64 条，每条单独提交。即使并发发起 64 次调用，每端也最多同时执行两条单任务查询。
- **自动**并发调用单条发布接口 64 次或 512 次。**批量**一次发送相同数量的任务。消费端每次最多读取并确认同样的数量。除特别标注外，均启用压缩。
- 每种条件下启动三组新进程。每组预热后，单条模式测 1 轮 8,192 条，批量 64 条测 3 轮，每轮 8,192 条，其余模式测 3 轮，每轮 65,536 条。表中为所有实测轮次的中位数。

#### 每秒完成的任务数

| 模式 | Node.js | Bun | Go | Python | Rust |
| --- | ---: | ---: | ---: | ---: | ---: |
| 单条，并发 1 | 2,198 | 2,871 | 2,578 | 2,067 | 2,817 |
| 单条，并发 64 | 3,528 | 3,311 | 3,897 | 2,792 | 3,070 |
| 自动 64 条，关闭压缩 | 76,687 | 66,283 | 77,904 | 52,782 | 90,452 |
| 自动 64 条 | 95,127 | 70,079 | 99,307 | 64,036 | 94,451 |
| 自动 512 条 | 239,604 | 253,699 | 217,815 | 100,775 | 213,732 |
| 批量 64 条 | 78,585 | 66,112 | 101,732 | 68,666 | 133,655 |
| 批量 512 条 | 254,089 | 264,956 | 270,059 | 193,181 | 298,762 |

#### 峰值内存占用（MiB）

每格按 **发布端 / 消费端** 排列。取三组进程各自常驻物理内存（RSS）峰值的中位数。发布端内存包括预先准备的输入。

| 模式 | Node.js | Bun | Go | Python | Rust |
| --- | ---: | ---: | ---: | ---: | ---: |
| 单条，并发 1 | 73.3 / 68.4 | 72.9 / 71.1 | 17.0 / 13.7 | 35.6 / 31.2 | 10.7 / 10.9 |
| 单条，并发 64 | 72.2 / 70.2 | 76.6 / 77.3 | 17.7 / 13.9 | 35.8 / 31.3 | 10.8 / 10.6 |
| 自动 64 条，关闭压缩 | 135.0 / 81.0 | 153.0 / 85.1 | 73.2 / 18.4 | 77.1 / 42.4 | 28.3 / 10.8 |
| 自动 64 条 | 150.4 / 81.6 | 156.7 / 82.6 | 72.8 / 17.8 | 77.6 / 42.8 | 28.6 / 11.1 |
| 自动 512 条 | 143.5 / 83.9 | 172.4 / 92.3 | 75.1 / 20.0 | 78.7 / 43.6 | 30.4 / 11.0 |
| 批量 64 条 | 101.7 / 73.8 | 74.1 / 70.8 | 20.1 / 13.7 | 36.4 / 31.8 | 10.9 / 10.8 |
| 批量 512 条 | 190.1 / 85.7 | 177.6 / 91.6 | 70.4 / 20.1 | 77.4 / 43.6 | 28.7 / 10.9 |

[此前 Node.js 与 pg-boss 的对比及数据库空间占用](https://github.com/junyeongCHOI/tammarpg/blob/0fe4d4334a6fc28fae1e4e75c9ea70e34fd81dc4/README.zh-CN.md#基准测试)

### 4 万个队列下的表现

在同一台 Mac 上直接运行 PostgreSQL 17.12，不设容器资源限制。每种 SDK 在同一进程内发布和消费，每轮新建数据库。4 万个队列分成 200 组，其中两个队列各收到 2,097,152 条任务。6 个发布任务每批发送 256 条，每条正文 224 字节。工作进程每次最多领取 64 条。开始 1.8 秒后，向工作池报告的可用容量从 4 提到 12。测试中共暂停并恢复队列或分组 12 次，另有 200 个队列中的 12,800 条任务到期。

| SDK | 每秒完成数 | 处理（秒） | 最后清理（秒） | 峰值 RSS（MiB） |
| --- | ---: | ---: | ---: | ---: |
| Node.js | 302,869 | 13.85 | 1.62 | 158.4 |
| Bun | 289,334 | 14.50 | 1.66 | 125.1 |
| Go | 304,957 | 13.75 | 1.68 | 40.3 |
| Python | 145,763 | 28.77 | 0.86 | 41.5 |
| Rust | 238,669 | 17.57 | 1.41 | 14.0 |

每轮均完成 4,194,304 条任务，无遗漏或重复，最后清理了剩余正文。各列均为三轮的中位数。本项测试使用 Node.js 22.21.1 和 Python 3.12.12。
