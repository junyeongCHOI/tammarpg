![tammarpg](assets/tammarpg.png)

[English](README.md) · [한국어](README.ko.md) · **简体中文** · [日本語](README.ja.md)

# tammarpg · PostgreSQL 任务队列

**Millions of jobs/sec.**

PostgreSQL. 1 vCPU. No Redis.

在 SQL 基准测试中，PostgreSQL 与 C 客户端共用 1 个 vCPU，[每秒完成 3,374,195 个任务](#基准测试)。每个任务 ID 占 4 字节，每块包含 1,000 个任务，每次事务处理 8 块。

tammarpg 是基于 PostgreSQL 15 及以上版本的后台任务队列。你可以安排执行时间、设置重试次数，并限制多个队列每秒领取的任务总数。同一消费组内的工作进程分担任务。多个消费组订阅同一事件时，队列只保存一份正文，各组独立处理。

[Node.js (TypeScript)](#nodejs-快速开始) · [Bun](sdk/bun/README.md) · [Go](sdk/go/README.md) · [Python](sdk/python/README.md) · [Rust](sdk/rust/README.md) · [常见问题](#常见问题) · [基准测试](#基准测试)

Go、Python 和 Rust SDK 使用各自的数据库驱动直接连接 PostgreSQL。五种 SDK 都支持单条和批量发送、定时投递、消费组，以及根据负载自动调整并发工作进程数。

Node.js、Bun 和 Python 默认会合并同时收到的发布请求。Go 可通过 `Options.AutoBatch` 开启，Rust 可通过 `with_auto_batch` 开启。默认情况下，攒够 64 条或等待 2 毫秒就会发送。

## Node.js 快速开始

需要 PostgreSQL 15 或更高版本。Node.js 22.x 需使用 22.15 以上版本，其他版本需为 23.8 或更高。设置 `PGHOST`、`PGPORT` 和 `PGUSER`，确保连接到可写实例。在 Node.js 项目中以数据库所有者身份执行以下命令一次。通道（lane）是用编号区分的队列。以下命令会创建编号为 42 的队列。

```sh
npm install git+https://github.com/junyeongCHOI/tammarpg.git#main
export PGDATABASE=tammar_demo
createdb "$PGDATABASE"
psql -X -v ON_ERROR_STOP=1 -f node_modules/tammarpg/sql/install.sql
psql -X -c 'INSERT INTO tammarpg.lane (lane_id) VALUES (42)'
```

将下面的代码保存为 `demo.mjs`，然后运行 `node demo.mjs`。两个消费组先订阅 `text.*`，随后只发布一次 `hello`。`uppercase` 组输出转换为大写的 `HELLO`，`length` 组输出字符串的长度 `5`。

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
- **重试** — 处理函数执行成功后，工作进程会确认完成。如果处理失败或 15 分钟内没有收到确认，队列会按消费组的设置重试。默认不重试。可用 `deadLetters` 查看达到重试上限后仍然失败的事件。如果处理函数抛出异常，工作进程会在完成手头的任务后停止，并将错误返回给调用方。
- **限速与暂停** — 组名无需前缀，区分大小写，按 UTF-8 编码占 1 至 256 字节。组名不能包含控制字符，首尾不能有空白字符。调用 `createGroup('shared', 500)` 创建组，再用 `attachGroup(42, 'shared')` 关联队列。组内所有队列合计每秒最多领取 500 条任务。`pauseGroup` 暂停领取新任务，期间仍可发布事件。`resumeGroup` 恢复领取。

## 运维

以下两条命令可按需分别执行。第一条为两个已有的服务角色分别授予所有通道的发布和消费权限。仅限可信的后端服务使用。第二条由数据库模式所有者执行，用于注册定期维护任务。请在 `postgres` 中预加载 pg_cron 1.5 或更高版本，并启用后台工作进程。

```sh
psql -X -v publisher=app_publisher -v worker=app_worker -f node_modules/tammarpg/sql/grant.sql
psql -X -f node_modules/tammarpg/sql/cron/register.sql
```

如果不使用 pg_cron，请分别通过开启自动提交的独立连接，每秒执行一次 `CALL tammarpg.cron_groups()`，每分钟执行一次 `CALL tammarpg.cron_maintenance(1,6,24,0)`。这些任务会处理确认超时的事件，清理无用的正文和旧 ID。尚未解决的失败事件会保留正文。

在 Aurora Serverless 上，将 `auroraWriterLoad(...)` 传给工作进程池的 `readLoad`，即可从 CloudWatch 获取写入实例的容量。根据处理延迟和可用连接数调整每个容量单位的并发数（`workersPerUnit`）和并发上限（`max`）。

## 常见问题

### 需要 Redis 或 PostgreSQL 扩展吗？

不需要。PostgreSQL 存储任务，应用程序的工作进程负责执行。可用 `pg_cron` 进行[定期维护](#运维)，也可通过外部调度器执行相同的 SQL。

### 可以用 Go 发布事件，再用 Python 处理吗？

可以。请在发布事件前创建消费组。五种 SDK 共用相同的表和消息格式，也能读取其他 SDK 批量压缩的事件。Node.js 和 Bun 共用同一套 TypeScript API。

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

### Node.js 消费组

下表使用 [4732a68](https://github.com/junyeongCHOI/tammarpg/commit/4732a687f209dfe3ff504d0c24c8875beb6e244b) 版本的 Node.js 消费组 API。每个任务的正文为 256 字节，每批处理 512 个任务时，**每秒完成 232,237 个任务**。

**发布端、消费端和 PostgreSQL 各运行一个实例，每个实例限用 1 vCPU 和 1 GiB 内存。** 测试在 Apple M5 上的 Linux arm64 容器中运行，使用 Node.js 22.23.2 和 PostgreSQL 17.12。所有任务使用同一个队列，每条消息的正文为 256 字节的随机 Base64 字符串。 两个库使用相同的 PostgreSQL 预写日志设置（`max_wal_size = 6GB`）。

发布和消费同时开始，直到所有消息均已发布并确认完成（ACK），按这段时间计算**每秒完成的任务数**。两个库都启用了磁盘持久化，每个进程最多使用 10 个数据库连接来操作队列。测试不包含调用外部服务、重试、限速和定期清理。

#### 单条调用与每批 64 条

消费端直接调用 tammarpg 的 `consumeEvents` 和 `ackEvents`（单条模式使用 `consumeEvent` 和 `ackEvent`），以及 pg-boss 的 `fetch` 和 `complete`。

关闭自动批处理，预热后每轮处理 8,192 个即时任务。tammarpg 单条调用并发 64 时波动较大，取 24 轮的中位数，其余各项取 8 轮的中位数。单条模式下，每个进程的并发请求上限为 1 或 64。批量模式下每次发布 64 条，消费端每次最多领取并确认 64 条。

即使同时发起 64 次单条请求，每个 `Queue` 实例默认也只对同一队列并发执行最多 2 条发布语句。对于同一队列的每个消费组，领取和确认完成共用 2 个并发名额。可通过 `singleConcurrency` 调整上限。每次调用独立提交。

| 库 | 单条 · 并发 1 | 单条 · 并发 64 | 每批 64 条 |
| --- | ---: | ---: | ---: |
| tammarpg 1.0.0 | **3,093** | **3,808** | **90,427** |
| pg-boss 12.42.1 | 1,752 | 790 | 28,856 |

#### 自动批处理与内存占用

自动 64 条和自动 512 条分别并发调用 64 次和 512 次 `publishEvent`。批量 512 条只调用一次 `publishEvents`。消费端每次领取的数量上限与表中标注的条数相同。每种方式测试 5 轮。每轮都启动新进程，预热后测量 5 次，每次 65,536 个任务。吞吐量取全部 25 次测量的中位数。

SDK 将最多 64 条消息的正文合为一组，仅在能明显减小体积时使用 Zstd 压缩。本次测试中，SDK 将 512 条消息分成 8 组，压缩后用一条 SQL 语句写入。消费端每组读取一行，再还原为单条消息。每组 64 个确认令牌齐全且顺序正确时，SDK 只向数据库发送第一个令牌即可确认整组消息。

| 发布方式 | 完成数/秒 | 数据库排队时 | 数据库清理后 | 发布端 RSS | 消费端 RSS |
| --- | ---: | ---: | ---: | ---: | ---: |
| tammarpg · 自动 64 条，关闭压缩 | 90,522 | 28.5 | 11.1 | 149.2 | 79.7 |
| tammarpg · 自动 64 条 | 84,731 | 25.6 | 11.3 | 157.8 | 83.1 |
| tammarpg · 自动 512 条 | 198,050 | 25.7 | 11.3 | 166.1 | 86.6 |
| tammarpg · 批量 512 条 | **232,237** | 25.9 | 11.3 | 172.0 | 86.8 |
| pg-boss · 批量 512 条 | 38,017 | 30.8 | 32.1 | 162.7 | 95.2 |

存储和内存的单位均为 MiB。

- **数据库排队时 / 清理后**分别指在单独测试中，65,536 个任务全部排队时，以及处理完毕并通过 `VACUUM FULL` 回收闲置空间后，队列数据和索引占用的磁盘空间。tammarpg 清理正文后保留去重记录，默认保留 24 小时。pg-boss 设置为保留已完成任务的完整记录 24 小时。
- **RSS** 表示进程实际占用的内存峰值。每轮都启动新进程，取峰值的中位数。自动合并 512 条测了 21 轮，其余各测了 7 轮。发布端的内存包括预先准备的输入数据。

### 4 万个队列的处理性能

在同一台 Mac 上直接运行 Node.js 22.21.1 和 PostgreSQL 17.12，未使用容器。每轮都新建数据库并重新启动进程，处理时间和清理时间分别取 3 轮的中位数。

将 4 万个队列分为 200 组，每组 200 个队列，向其中两个队列各发布 2,097,152 条事件。处理期间，按单个队列或整组队列暂停并恢复处理共 12 次。另有 200 个队列中的 12,800 个任务到期。

每条消息的正文为 224 字节，易于压缩。每批发布 256 条，每次最多处理 64 条。全部 4,194,304 条事件在 **14.66 秒**内处理完毕，没有遗漏或重复。清理剩余正文另用时 1.54 秒。

发布和消费在同一进程中运行。每 100 毫秒记录一次 RSS，3 轮测试的峰值中位数为 **165.8 MiB**。
