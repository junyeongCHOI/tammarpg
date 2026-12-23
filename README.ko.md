![tammarpg](assets/tammarpg.png)

[English](README.md) · **한국어** · [简体中文](README.zh-CN.md) · [日本語](README.ja.md)

# tammarpg · PostgreSQL 작업 큐

**Millions of jobs/sec.**

PostgreSQL. 1 vCPU. Just SQL

[SQL 벤치마크](#벤치마크)에서 PostgreSQL과 클라이언트 하나가 1 vCPU를 함께 써서 **초당 3,374,195건**을 처리했습니다. 4바이트 ID를 블록당 1,000개씩 담고 한 트랜잭션에 8블록을 처리한 결과입니다. [SDK 비교](#sdk별-처리량과-메모리)에는 256바이트 본문을 썼습니다.

tammarpg는 Node.js, Bun, Go, Python, Rust에서 쓰는 PostgreSQL 작업 큐입니다. 작업 예약과 재시도를 지원하고 여러 큐의 처리 속도를 한꺼번에 제한할 수 있습니다. 같은 소비자 그룹의 워커는 작업을 나눠 맡습니다. 여러 그룹이 같은 이벤트를 구독해도 본문은 한 번만 저장합니다. `orders:kr:paid` 같은 토픽에는 접두사 단위로 구독, 속도 제한, 일시정지, 가중치를 설정할 수 있습니다.

[Node.js (TypeScript)](#nodejs로-시작하기) · [Bun](sdk/bun/README.md) · [Go](sdk/go/README.md) · [Python](sdk/python/README.md) · [Rust](sdk/rust/README.md) · [자주 묻는 질문](#자주-묻는-질문) · [벤치마크](#벤치마크)

다섯 SDK 모두 PostgreSQL 15 이상에 직접 연결합니다. Node.js, Bun, Python은 동시에 들어온 발행 요청을 기본으로 묶어 보냅니다. Go는 `Options.AutoBatch`, Rust는 `with_auto_batch`로 켤 수 있습니다. 기본 설정에서는 64건이 모이거나 2ms가 지나면 보냅니다.

## Node.js로 시작하기

PostgreSQL 15 이상과 Node.js가 필요합니다. Node.js는 22.x에서 22.15 이상, 그 외에는 23.8 이상을 지원합니다. Node.js 프로젝트에서 쓰기용 DB에 맞게 `PGHOST`, `PGPORT`, `PGUSER`를 설정하고 DB 소유자 계정으로 한 번만 실행하세요. 레인(lane)은 번호로 구분하는 큐입니다. 아래 명령은 42번 큐를 만듭니다.

```sh
npm install git+https://github.com/junyeongCHOI/tammarpg.git#v1.8.0
export PGDATABASE=tammar_demo
createdb "$PGDATABASE"
psql -X -v ON_ERROR_STOP=1 -f node_modules/tammarpg/sql/install.sql
psql -X -c 'INSERT INTO tammarpg.lane (lane_id) VALUES (42)'
```

아래 코드를 `demo.mjs`로 저장하고 `node demo.mjs`를 실행하세요. 두 그룹이 `text.*`를 구독한 뒤 `hello`를 한 번만 발행합니다. `uppercase` 그룹은 대문자로 바꾼 `HELLO`를, `length` 그룹은 문자열 길이 `5`를 출력합니다.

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

이벤트를 대량으로 발행할 때는 여러 본문의 해시를 한 번에 계산하는 C 모듈을 쓸 수 있습니다. macOS나 Linux에서 Python과 C 컴파일러를 설치한 뒤 `npm --prefix node_modules/tammarpg run build:native`를 실행하세요. 모듈이 없거나 `TAMMARPG_NATIVE=0`을 설정하면 Node.js 내장 함수를 사용합니다.

## 여러 큐에서 작업 처리하기

`processEvents`는 지정한 큐에서 한 묶음을 처리하고 종료합니다. `runEventWorkers`는 같은 이름의 소비자 그룹이 있는 큐를 찾아 대기 중인 작업을 계속 처리합니다. 아래 예제는 한 묶음에 최대 64건씩, 동시에 최대 8묶음을 처리합니다.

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

- **예약과 만료** — `scheduledAt`에 실행 시각을 `Date`로 지정하고 예약 전용 워커에 `scheduled: true`를 설정하세요. `publishEvent`의 마지막 인자는 유효 시간(밀리초)입니다. 예약 건은 예약 시각부터 계산합니다.
- **재시도** — 처리 함수가 성공하면 워커가 완료를 기록합니다. 실패하거나 15분 안에 완료를 확인하지 못하면 그룹 설정에 따라 재시도합니다. 기본값은 0회입니다. `maxRetries`에는 0~100을 지정하며, `null`을 주면 성공하거나 이벤트의 유효 시간이 끝날 때까지 재시도합니다. 재시도를 마친 실패 건은 `deadLetters`로 조회합니다. 처리 함수에서 오류가 나면 워커는 진행 중인 작업을 마친 뒤 멈추고 오류를 반환합니다.
- **이벤트 하나 취소하기** — `cancelEvent(lane, eventId)`는 첫 처리, 예약 시각, 재시도를 기다리는 이벤트를 취소하고 `'cancelled'`를 돌려줍니다. 한 그룹에서라도 워커가 처리 중이면 아무것도 바꾸지 않고 `'processing'`을 돌려줍니다. `'not_waiting'`은 이미 끝났거나 만료됐거나 실패 건으로 남았거나 없는 이벤트라는 뜻입니다. 세 번째 인자로 그룹 이름을 주면 그 그룹에서만 취소합니다. 취소한 ID는 사용한 것으로 남으므로 같은 ID로 다시 발행해도 들어가지 않습니다.
- **속도 제한과 일시정지** — 그룹 이름은 접두사 없이 자유롭게 정할 수 있습니다. 대소문자를 구분하며 UTF-8 기준 1~256바이트까지 허용합니다. 앞뒤 공백과 제어 문자는 쓸 수 없습니다. `createGroup('shared', 500)`으로 그룹을 만들고 `attachGroup(42, 'shared')`로 큐를 연결하면 그룹 전체에서 초당 최대 500건을 가져옵니다. `pauseGroup`으로 새 작업 가져오기를 멈추고 `resumeGroup`으로 재개합니다.

## 토픽과 필수 소비자

토픽은 `orders:kr:paid`처럼 깊이 제한이 없는 경로로 이름을 붙인 레인입니다. `topic(path)`는 토픽의 레인을 돌려주고, 처음 쓰는 경로라면 레인을 새로 만듭니다. 접두사에 설정한 구독, 속도 제한, 일시정지, 가중치는 그 아래 모든 토픽에 적용되며, 나중에 만든 토픽에도 적용됩니다. 이 설정은 토픽이나 규칙을 만들 때 미리 반영하므로 발행과 작업 가져오기 비용은 번호로 만든 레인과 같습니다.

```js
await queue.createSubscription('ledger', ['orders:**'])
await queue.createSubscription('kr-billing', ['orders:kr:*', '~^orders:(jp|tw):paid$'])
await queue.setTopicLimit('orders:kr', 500)   // orders:kr 아래 전체에서 초당 500건
await queue.setTopicWeight('orders:vip', 4)    // 워커 차례를 4배로

const lane = await queue.topic('orders:kr:paid')
await queue.publishEvent(lane, {
  eventId: uuidv7(),
  type: 'order.paid',
  payload: Buffer.from('{"id":7}'),
  required: ['ledger', 'fraud']   // fraud를 등록할 때까지 보관
})
```

- **패턴** — `*`는 `:` 사이 구간 하나에 맞고, `**`는 구간 수와 관계없이 맞습니다. `ord*`처럼 구간 안에 쓴 `*`는 그 구간의 일부에 맞습니다. `~`로 시작하는 패턴은 PostgreSQL 정규식으로 해석합니다. `~^orders:(kr|jp):`처럼 `^` 뒤에 고정 문자열을 두면, 그 접두사 밖의 새 토픽은 정규식을 검사하지 않습니다. `dropSubscription(group)`은 새 토픽과의 매칭만 멈추고 이미 만든 그룹은 남겨 둡니다.
- **늦게 시작하는 소비자** — 그룹은 자신이 생긴 뒤 발행된 이벤트를 받습니다. 워커를 나중에 시작하면 아직 완료하지 않은 가장 오래된 이벤트부터 이어서 처리합니다. 그룹이 아직 없어도 반드시 받아야 하는 소비자는 `required`에 이름을 넣으세요. 다른 그룹이 먼저 처리를 마쳐도 이벤트와 본문은 `createConsumerGroup`으로 그 이름을 등록할 때까지 남습니다.
- **속도 제한** — `setTopicLimit(prefix, capacity, windowSeconds)`는 접두사 아래 모든 토픽과 소비자가 가져가는 작업 수를 합쳐 제한합니다. 겹친 제한은 모두 적용됩니다. `orders`를 1,000건, `orders:kr`를 100건으로 설정하면 `orders:kr` 아래는 함께 쓰는 1,000건 가운데 최대 100건을 가져갑니다. `clearTopicLimit(prefix)`는 제한을 해제합니다.
- **일시정지, 재개, 삭제** — `pauseTopic(prefix, group?)`은 소비자 하나 또는 전체의 작업 가져오기를 멈추고, 발행은 계속 받습니다. `pauseTopic`, `pauseConsumerGroup`, 등록 대기로 생긴 정지는 따로 기록하므로 하나를 재개해도 다른 정지는 풀리지 않습니다. `dropEvents(lane, { group, types })`와 `dropTopicEvents(prefix, ...)`는 대기 중인 이벤트와 실패 건을 버리고, 워커가 처리 중인 이벤트는 그대로 둡니다. `dropConsumerGroup(lane, group)`은 그룹과 남은 이벤트를 함께 지웁니다. 먼저 `required`에서 그 그룹 이름을 빼세요. 그대로 두면 다음 발행이 그 이름을 다시 예약합니다.
- **공평한 차례** — `runEventWorkers`는 처리할 이벤트가 있는 레인을 돌아가며 맡고, 레인마다 한 차례에 `burst`에 가중치를 곱한 만큼 묶음을 처리합니다. `setTopicWeight(prefix, null)`은 가중치를 지우고, 번호로 만든 레인에는 `setLaneWeight`로 가중치를 설정합니다. 서로 독립된 흐름은 다른 토픽에 발행하세요. 한 토픽에 이벤트가 몰려도 다른 토픽의 처리가 밀리지 않습니다.
- **쉬는 워커** — 처리할 것이 없는 워커 풀은 25ms마다 이벤트를 찾으며, 쿼리는 분당 2,200번쯤 나갑니다. `maxIdleMs: 1000`을 주면 찾지 못할 때마다 간격을 두 배로 늘려 최대 1초까지 쉬고, 쿼리는 분당 60번쯤으로 줄어듭니다. 대신 한동안 조용하다가 들어온 첫 이벤트는 그만큼 늦게 시작할 수 있습니다. Go는 `MaxIdleWait`, Python은 `max_idle_delay`, Rust는 `Queue::with_max_idle`입니다.
- **질의 없이 기다리기** — `sleep: true`를 주면 250ms 동안 처리할 것이 없을 때 쿼리를 멈춥니다. 다음 예약 시각, 재시도 시각, 완료 기한이 되거나 발행, 재전송, 재개, 제한 변경을 PostgreSQL이 알리면 깨어납니다. 큐마다 알림을 받을 연결을 풀 밖에 하나 엽니다. `LISTEN`은 트랜잭션 모드 풀러에서 동작하지 않으므로, 이 연결은 PostgreSQL에 직접 또는 세션 모드 풀러로 이어져야 합니다. Go는 `WorkerOptions.Sleep`, Python은 `sleep=True`, Rust는 `Queue::with_sleep`입니다.

## 애플리케이션의 DB 연결로 쓰기

`EventQueue`는 `Bun.sql`처럼 이미 쓰고 있는 연결에서 소비자 그룹 함수를 실행합니다. 연결 풀을 만들지 않고 타이머도 돌리지 않으며 `pg`를 불러오지 않습니다. 트랜잭션 안에서 부르면 발행과 완료 기록이 애플리케이션의 변경과 함께 커밋되거나 롤백됩니다. 트랜잭션 격리 수준은 PostgreSQL 기본값인 `READ COMMITTED`여야 합니다.

```js
import { sql } from 'bun'
import { EventQueue, uuidv7 } from 'tammarpg/event-queue'

await sql.begin(async tx => {
  await tx`INSERT INTO orders (id) VALUES (7)`
  await new EventQueue(tx).publishEvent(42, { eventId: uuidv7(), type: 'order.paid', payload: Buffer.from('7') })
})

const queue = new EventQueue(sql)
let timer
async function run() {   // 발행을 커밋한 뒤에도 호출
  clearTimeout(timer)
  let wait = 5_000   // DB 오류가 났을 때 쉬는 시간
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

- **연결** — `unsafe(text, values)`가 행 객체의 배열을 돌려주는 연결이면 됩니다. `pg`에서는 `{ unsafe: (text, values) => client.query(text, values).then(r => r.rows) }`를 넘기세요.
- **묶음 발행** — `publishEvents(lane, events)`는 왕복 한 번으로 이벤트를 최대 1,000건 발행하고, 건마다 새로 저장했는지 돌려줍니다. 전부 저장하거나 하나도 저장하지 않으며, `required`는 모두 같아야 합니다. 8건 이상이고 종류와 예약 시각이 모두 같으면 최대 64건씩 묶어 저장합니다. 묶음의 건수보다 작은 `limit`으로 읽으면 묶음이 행으로 풀려 한 건씩 발행한 이벤트를 읽을 때보다 비용이 커지므로, `limit`을 64 이상으로 정하세요.
- **폴링 없이 처리하기** — `eventWaitMs`는 이벤트를 가져갈 수 있을 때까지 남은 시간을 밀리초로 돌려줍니다. 예약, 재시도, 완료 기한 만료, 속도 제한을 모두 반영합니다. 세 번째 인자가 `true`가 아니면 즉시 이벤트만 보므로 예약 이벤트는 따로 가져오고 시간도 따로 확인하세요. `null`이면 저절로 처리할 때가 오는 이벤트가 없습니다. 재시도를 다 쓴 이벤트는 완료 기한이 지나도 계산에 넣지 않으므로 `deadLetters`로 확인하세요. 발행, 재전송(`redriveEvents`), 필수 그룹 등록, 재개, 제한 상향을 한 뒤에는 쉬고 있는 워커를 깨우세요. `failEvent`는 재시도 시각을 앞당기므로 호출한 워커가 타이머를 다시 맞춰야 합니다. 열려 있는 다른 트랜잭션이 잠근 이벤트도 가져갈 수 있는 것으로 계산하므로, 빈 조회 뒤에는 100ms 이상 쉬고 계속 비어 있으면 간격을 늘리세요.
- **한 단계에 쿼리 하나** — `nextEvents(lane, group, limit, { receipts })`는 `receipts`의 완료를 기록하고, 즉시 이벤트와 예약 이벤트를 처리할 때가 빠른 쪽부터 가져옵니다. 가져올 것이 없으면 `waitMs`를 돌려줍니다. 속도 제한이 걸려 있으면 완료 기록이 기다리지 않도록 가져오기는 다음 호출로 미룹니다. 트랜잭션 안에서 `receipts`를 넘기면 그 커밋과 함께 다음 이벤트의 완료 기한도 시작됩니다. 롤백했다면 돌려받은 이벤트는 처리하지 말고 버리세요.
- **트랜잭션 중단** — 레인에 이벤트 종류를 받는 그룹이 없거나 같은 ID를 다른 내용으로 이미 썼다면 발행이 예외를 내고 트랜잭션도 중단됩니다. `dropConsumerGroup`은 완료를 기록한 뒤 발행하는 트랜잭션과 교착 상태에 빠질 수 있으니 그룹의 워커를 멈추고 호출하세요.
- **마이그레이션으로 설치하기** — `sql/install-events.sql`에는 이벤트용 테이블과 함수만 있고 psql이 필요 없습니다. 소유자 계정으로 트랜잭션 하나에서 실행하고 레인과 그룹을 만든 뒤 `SELECT tammarpg.grant_events('app_role')`로 권한을 주세요. 이 계정은 모든 레인에서 발행, 처리, 그룹 생성, 재전송, 폐기, 취소를 할 수 있습니다. 이미 1.5.1 이상을 설치했다면 이 파일 대신 [업그레이드](#151-이상에서-업그레이드)를 하고 같은 방법으로 권한을 주세요.
- **정리** — 완료 기한이 지난 이벤트는 가져갈 것이 없는 조회나 `maintain()`이 되돌리므로, 이벤트 전용 설치에는 pg_cron이나 매초 실행하는 작업이 필요 없습니다. 하루에 한 번처럼 주기적으로 `maintain()`을 호출하면 끝난 이벤트와 완료한 지 24시간이 지난 ID를 지웁니다. 실패 건은 지우지 않습니다.

## 운영 설정

두 명령은 필요한 것만 실행하세요. 첫 명령은 미리 만든 서비스 계정 두 개에 모든 레인의 이벤트 등록·처리 권한을 각각 부여합니다. 신뢰하는 서버에서만 사용하세요. 두 번째는 스키마 소유자가 정리 작업을 등록하는 명령입니다. `postgres`에 pg_cron 1.5 이상을 미리 로드하고 백그라운드 워커를 켜야 합니다.

```sh
psql -X -v publisher=app_publisher -v worker=app_worker -f node_modules/tammarpg/sql/grant.sql
psql -X -f node_modules/tammarpg/sql/cron/register.sql
```

pg_cron을 쓰지 않으면 자동 커밋이 켜진 별도 연결에서 `CALL tammarpg.cron_groups()`를 매초, `CALL tammarpg.cron_maintenance(1,6,24,0)`를 매분 실행하세요. 완료 기한이 지난 건을 처리하고 본문과 오래된 ID를 정리합니다. 아직 해결하지 않은 실패 건은 본문을 보관합니다. 본문을 해독할 수 없는 이벤트는 그룹의 재시도 정책에 따라 처리하며, `deadLetters` 목록에 `payloadError`와 함께 나옵니다.

### TLS

직접 관리하지 않는 네트워크를 거쳐 연결한다면 연결을 암호화하고 서버 인증서도 검증하세요. 이 설정이 없으면 드라이버가 평문으로 연결하거나 아무 인증서나 받아들일 수 있습니다. 서버에서 평문 연결을 거부하려면 `pg_hba.conf`에 `hostssl` 항목을 쓰세요.

| 드라이버 | 설정 |
| --- | --- |
| `pg` | 연결 문자열에 `sslmode=verify-full`, 또는 옵션에 `ssl: true` |
| `Bun.sql` | URL에 `sslmode=verify-full`. `tls: true`는 암호화만 하고 인증서는 검증하지 않음 |
| pgx | 연결 문자열에 `sslmode=verify-full`, 또는 `PGSSLMODE=verify-full` |
| asyncpg | `Queue.connect(dsn, ssl=ssl.create_default_context())` |
| `tokio-postgres` | 연결 문자열에 `sslmode=require`를 쓰고 [TLS 커넥터](sdk/rust/README.md#tls) 전달 |

사설 CA가 서명한 인증서라면 루트 인증서도 함께 지정하세요.

### 1.5.1 이상에서 업그레이드

스키마 소유자로 쓰기용 DB에서 한 번 실행하세요. psql이 필요합니다.

```sh
psql -X -v ON_ERROR_STOP=1 -f node_modules/tammarpg/sql/upgrade.sql
```

트랜잭션 하나로 실행하며, 대기 중인 작업과 권한은 그대로 남습니다. 그동안 클라이언트는 계속 발행하고 처리해도 됩니다. 기존 계정에서 `cancelEvent`나 `sleep`처럼 새로 추가된 기능을 쓰려면 권한 부여를 다시 실행하세요.

### WAL과 저장 공간

이벤트와 작업 ID에는 `uuidv7()`처럼 시간순으로 커지는 ID를 쓰세요. 무작위 UUIDv4는 인덱스의 아무 페이지에나 들어가는데, 체크포인트 뒤 처음 바뀌는 페이지는 8 KiB 전체가 WAL에 기록됩니다. ID 100만 개가 기록에 남아 있을 때 무작위 ID는 이벤트당 약 6.3 KB, UUIDv7은 약 2.6 KB의 WAL을 썼습니다. `wal_compression = zstd`를 켜고 체크포인트 간격(`checkpoint_timeout`, `max_wal_size`)을 늘리면 남은 페이지 이미지도 줄어듭니다.

이벤트 처리가 끝나면 정리 작업이 본문을 비우면서 행을 다시 씁니다. 소유자 계정으로 `SELECT tammarpg.keep_event_bodies(1024)`를 실행하면 1,024바이트 이하인 본문은 ID를 지울 때까지 그대로 둡니다. 100바이트 본문을 한 번에 640건씩 정리했을 때, 이 단계에서 쓰는 WAL이 이벤트당 약 480바이트에서 130바이트로 줄었습니다. 한 건씩 정리할 때는 줄지 않았습니다. 남겨 둔 본문이 24시간 동안 공간을 차지하므로 본문이 작을 때만 쓰세요. `0`을 넘기면 기본 동작으로 돌아갑니다.

다음 행은 정리 작업이 지우지 않습니다.

- 실패 건은 본문과 함께 남습니다. 컨슈머 그룹의 실패 건은 다시 보내거나 폐기할 수 있지만, 큐 작업의 실패 건은 폐기하는 함수가 없습니다.
- 일시 중지한 컨슈머 그룹에도 새 이벤트가 계속 쌓입니다. TTL이 없는 이벤트는 그 그룹이 처리할 때까지 남습니다. 아직 등록하지 않은 필수 소비자 몫으로 보관한 이벤트도 같습니다. `dropEvents`와 `dropConsumerGroup`으로 지울 수 있습니다.
- `history_hours=0`이면 완료된 ID를 모두 보관합니다. `keep_event_bodies`로 남겨 둔 본문도 함께 남습니다.

`cron/register.sql`은 성공한 pg_cron 실행 기록을 1시간, 나머지는 7일 동안 보관합니다. 실행 기록이 필요 없으면 `cron.log_run = off`로 설정하세요.

Aurora Serverless에서는 워커의 `readLoad`에 `auroraWriterLoad(...)`를 넘기면 CloudWatch에서 쓰기용 DB의 용량을 읽습니다. 처리 시간과 사용 가능한 DB 연결 수를 보면서 용량 단위당 워커 수(`workersPerUnit`)와 최댓값(`max`)을 조정하세요.

### 비용 줄이기

최소 용량이 0 ACU인 Aurora 같은 서버리스 DB는 열린 연결이 없어야 멈춥니다. `runEventWorkers`는 `sleep: true`여도 연결을 하나 유지합니다. `runEventWorkers`나 pg_cron을 쓰는 대신 [`eventWaitMs`](#애플리케이션의-db-연결로-쓰기)로 워커를 깨울 시각을 정하고, 드라이버가 유휴 연결을 닫는지 확인하세요.

| 드라이버 | 유휴 연결을 닫는 때 |
| --- | --- |
| `pg` | 10초 뒤 |
| `Bun.sql` | `idleTimeout`(초)을 설정했을 때만 |
| pgx | 30분 뒤. `pool_max_conn_idle_time`으로 변경 |
| asyncpg | 5분 뒤. `Queue.connect`는 `min_size=0`을 넘기지 않으면 하나를 유지 |
| `tokio-postgres` | 클라이언트를 소유한 `Queue`를 해제할 때만 |

- **완료 기한** — `ackTimeoutMs`는 가장 오래 걸리는 처리 시간보다 조금만 길게 정하세요. 재시도하는 그룹에서는 다른 워커가 처리 중인 이벤트가 있으면, 읽을 것이 없던 워커도 그 완료 기한에 한 번 더 깨어납니다. 기본값은 15분입니다.
- **읽는 건수** — 이벤트를 묶어 발행하는 레인은 `limit`을 64 이상으로 정하세요.
- **처리량이 많을 때의 vacuum** — 한 건씩 초당 2,000건을 처리할 때 `autovacuum_naptime`을 기본값 60초에서 10초로 줄이면, 이벤트를 가져올 때마다 읽는 블록이 3분의 1 정도로 줄었습니다. 처리량이 적으면 바꿀 필요가 없습니다.

## 자주 묻는 질문

### Redis나 PostgreSQL 확장 모듈이 필요한가요?

필요 없습니다. PostgreSQL이 작업을 저장하고 애플리케이션의 워커가 실행합니다. [정기 점검과 정리](#운영-설정)는 `pg_cron`에 맡기거나 외부 스케줄러에서 같은 SQL을 실행하면 됩니다.

### Go에서 발행한 이벤트를 Python에서 처리할 수 있나요?

네. 이벤트를 발행하기 전에 소비자 그룹을 만들거나 `required`에 그룹 이름을 넣으세요. 다섯 SDK는 같은 테이블과 본문 형식을 쓰므로 여러 건을 묶어 압축한 이벤트도 서로 읽을 수 있습니다. Node.js와 Bun은 같은 TypeScript API를 씁니다.

### 같은 작업이 두 번 실행될 수 있나요?

네. 워커가 작업을 마치고 완료를 기록하기 전에 멈추면 재시도를 설정한 소비자 그룹에서 같은 작업을 다시 실행할 수 있습니다. 처리 함수에서 `eventId`로 완료 여부를 확인하세요. 발행을 재시도할 때도 ID와 내용을 그대로 쓰세요. 기본 설정에서는 완료 후 최소 24시간 동안 ID를 보관합니다.

## 벤치마크

### SQL 고정 블록

Apple M5에서 Linux arm64 컨테이너 하나에 **1 vCPU와 메모리 1 GiB**를 배정했습니다. PostgreSQL 17.12와 `libpq`를 쓰는 C 클라이언트 하나가 이 자원을 공유했습니다. [7f4493f](https://github.com/junyeongCHOI/tammarpg/commit/7f4493ff7b248ffb56efc8df3614ebeaee276fa5) 버전의 [고정 블록 SQL 함수](sql/batches/blocks.sql)를 사용했습니다. 블록 하나에 서로 다른 작업 ID 1,000개를 담고, 등록(`enqueue_block`), 가져오기(`consume_block`), 완료 확인(`ack_block`)을 각각 별도 트랜잭션으로 처리했습니다. 클라이언트는 완료를 기록하기 전에 수신한 모든 바이트를 원본과 대조했습니다. `fsync`와 `synchronous_commit`은 모두 켰습니다.

| ID 크기 | 트랜잭션당 블록 수 | 회당 작업 수 × 횟수 | 초당 완료 건수 중앙값 | 초당 완료 건수 범위 |
| ---: | ---: | ---: | ---: | ---: |
| 4바이트 | 1 | 1,024,000 × 5 | **1,943,353** | 1,910,299–1,989,951 |
| 4바이트 | 8 | 4,096,000 × 7 | **3,374,195** | 3,174,283–3,854,575 |
| 16바이트 | 8 | 4,096,000 × 7 | **3,433,442** | 1,249,231–3,606,334 |

4바이트 ID를 한 번에 8블록씩 연속으로 처리한 별도 측정에서는 32,768,000건을 **12.66초**에 완료했습니다(초당 2,588,657건). 16바이트 ID는 회차별 편차가 컸습니다. 7회 전체 작업 수를 총 소요 시간으로 나누면 초당 1,977,944건입니다.

예열 후 작업 등록부터 수신, 본문 검증, 완료 확인까지 측정했습니다. 애플리케이션의 실제 작업 시간은 제외했습니다. 고정 블록의 각 작업은 최대 한 번만 전달됩니다. 자동 재시도나 여러 그룹의 구독이 필요하면 소비자 그룹을 사용하세요.

### SDK별 처리량과 메모리

Apple M5에서 tammarpg 1.2.0을 측정했습니다. PostgreSQL 17.12, 발행자, 소비자를 각각 별도의 Linux arm64 컨테이너에서 실행하고 **컨테이너마다 1 vCPU와 1 GiB**를 배정했습니다. Node.js 22.23.2에는 선택 사항인 네이티브 모듈을 켰습니다. 나머지는 Bun 1.4.5, Go 1.26.4, Python 3.12.16, Rust 1.100.1을 썼습니다.

모든 SDK에 같은 큐와 작업 ID, 무작위 Base64 문자로 만든 256바이트 본문을 사용했습니다. 발행자와 소비자는 각각 연결을 최대 10개까지 썼습니다. PostgreSQL의 `fsync`와 `synchronous_commit`은 켜 두었습니다. 발행과 조회 중 먼저 시작한 시점부터 발행과 완료 확인이 모두 끝날 때까지 쟀습니다. 소비자가 작업 ID와 본문 검증값을 대조하고 중복 여부를 확인했습니다. 입력 준비와 실제 업무 처리 시간은 제외했습니다.

- **단건**은 자동 묶음을 끄고 발행자와 소비자가 각각 1건 또는 64건을 동시에 처리합니다. 한 건씩 따로 저장합니다. 64건을 동시에 요청해도 발행자와 소비자가 각각 한 번에 실행하는 단건 쿼리는 최대 2개입니다.
- **자동**은 단건 발행을 64번 또는 512번 동시에 호출합니다. **일괄**은 같은 수량을 한 번에 보냅니다. 소비자는 한 번에 최대 같은 수량을 가져와 완료를 기록합니다. 별도 표시가 없으면 압축을 켰습니다.
- 조건마다 프로세스를 세 번 새로 띄웠습니다. 매번 예열한 뒤 단건은 8,192건씩 1회, 일괄 64는 8,192건씩 3회, 나머지는 65,536건씩 3회 측정했습니다. 표는 전체 측정값의 중앙값입니다.

#### 초당 완료 건수

| 방식 | Node.js | Bun | Go | Python | Rust |
| --- | ---: | ---: | ---: | ---: | ---: |
| 단건 동시 1건 | 2,198 | 2,871 | 2,578 | 2,067 | 2,817 |
| 단건 동시 64건 | 3,528 | 3,311 | 3,897 | 2,792 | 3,070 |
| 자동 64건, 압축 끔 | 76,687 | 66,283 | 77,904 | 52,782 | 90,452 |
| 자동 64건 | 95,127 | 70,079 | 99,307 | 64,036 | 94,451 |
| 자동 512건 | 239,604 | 253,699 | 217,815 | 100,775 | 213,732 |
| 일괄 64건 | 78,585 | 66,112 | 101,732 | 68,666 | 133,655 |
| 일괄 512건 | 254,089 | 264,956 | 270,059 | 193,181 | 298,762 |

#### 최대 메모리 사용량(MiB)

각 칸은 **발행자 / 소비자** 순서입니다. 프로세스가 실제 메모리에 올려 둔 용량(RSS)의 최댓값을 세 번 측정해 중앙값을 냈습니다. 발행자에는 미리 준비한 입력도 포함됩니다.

| 방식 | Node.js | Bun | Go | Python | Rust |
| --- | ---: | ---: | ---: | ---: | ---: |
| 단건 동시 1건 | 73.3 / 68.4 | 72.9 / 71.1 | 17.0 / 13.7 | 35.6 / 31.2 | 10.7 / 10.9 |
| 단건 동시 64건 | 72.2 / 70.2 | 76.6 / 77.3 | 17.7 / 13.9 | 35.8 / 31.3 | 10.8 / 10.6 |
| 자동 64건, 압축 끔 | 135.0 / 81.0 | 153.0 / 85.1 | 73.2 / 18.4 | 77.1 / 42.4 | 28.3 / 10.8 |
| 자동 64건 | 150.4 / 81.6 | 156.7 / 82.6 | 72.8 / 17.8 | 77.6 / 42.8 | 28.6 / 11.1 |
| 자동 512건 | 143.5 / 83.9 | 172.4 / 92.3 | 75.1 / 20.0 | 78.7 / 43.6 | 30.4 / 11.0 |
| 일괄 64건 | 101.7 / 73.8 | 74.1 / 70.8 | 20.1 / 13.7 | 36.4 / 31.8 | 10.9 / 10.8 |
| 일괄 512건 | 190.1 / 85.7 | 177.6 / 91.6 | 70.4 / 20.1 | 77.4 / 43.6 | 28.7 / 10.9 |

[이전 Node.js와 pg-boss 비교 및 데이터베이스 사용량](https://github.com/junyeongCHOI/tammarpg/blob/0fe4d4334a6fc28fae1e4e75c9ea70e34fd81dc4/README.ko.md#벤치마크)

### 큐 4만 개에서 처리한 결과

같은 Mac에서 컨테이너 제한 없이 SDK별로 프로세스 하나와 PostgreSQL 17.12를 실행했습니다. 매번 새 데이터베이스를 만들고 큐 4만 개를 200개 그룹으로 나눴습니다. 그중 두 큐에 각각 2,097,152건을 넣었습니다. 발행자 6개가 224바이트 본문을 256건씩 보냈고 워커는 한 번에 최대 64건씩 가져갔습니다. 처리 여력이 늘어난 상황을 재현하려고 시작 1.8초 뒤에 워커에 전달하는 용량 값을 4에서 12로 올렸습니다. 처리 중 큐나 그룹을 총 12번 멈췄다가 재개했고, 다른 큐 200개에서 12,800건이 만료됐습니다.

| SDK | 초당 완료 건수 | 처리(초) | 마지막 정리(초) | 최대 RSS(MiB) |
| --- | ---: | ---: | ---: | ---: |
| Node.js | 302,869 | 13.85 | 1.62 | 158.4 |
| Bun | 289,334 | 14.50 | 1.66 | 125.1 |
| Go | 304,957 | 13.75 | 1.68 | 40.3 |
| Python | 145,763 | 28.77 | 0.86 | 41.5 |
| Rust | 238,669 | 17.57 | 1.41 | 14.0 |

매회 4,194,304건을 누락이나 중복 없이 처리한 뒤 남은 본문을 정리했습니다. 각 열은 세 번 측정한 중앙값입니다. 이 실험에서는 Node.js 22.21.1과 Python 3.12.12를 썼습니다.
