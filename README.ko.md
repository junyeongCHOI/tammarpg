![tammarpg](assets/tammarpg.png)

[English](README.md) · **한국어** · [简体中文](README.zh-CN.md) · [日本語](README.ja.md)

# tammarpg

**PostgreSQL 기반의 범용 작업 큐입니다.** 작업을 즉시 처리하거나 실행 시각을 예약할 수 있습니다. 같은 소비자 그룹의 워커들은 작업을 나눠 맡습니다. 여러 그룹이 같은 이벤트를 구독하면 본문은 한 번만 저장하고 각 그룹이 독립적으로 처리합니다.

Node.js (TypeScript) · [Bun](sdk/bun/README.md) · [Go](sdk/go/README.md) · [Python](sdk/python/README.md) · [Rust](sdk/rust/README.md)

모든 SDK가 같은 테이블을 사용합니다. Go에서 여러 이벤트를 한꺼번에 압축해 발행하고 Python에서 하나씩 처리할 수 있습니다. Node.js와 Bun은 같은 TypeScript API를 제공합니다.

## Node.js로 시작하기

PostgreSQL 15 이상과 Node.js가 필요합니다. Node.js는 22.x에서 22.15 이상, 그 외에는 23.8 이상을 지원합니다. Node.js 프로젝트에서 쓰기용 DB에 맞게 `PGHOST`, `PGPORT`, `PGUSER`를 설정하고 DB 소유자 계정으로 한 번만 실행하세요. 레인(lane)은 번호로 구분하는 큐입니다. 아래 명령은 42번 큐를 만듭니다.

```sh
npm install git+https://github.com/junyeongCHOI/tammarpg.git#main
export PGDATABASE=tammar_demo
createdb "$PGDATABASE"
psql -X -v ON_ERROR_STOP=1 -f node_modules/tammarpg/sql/install.sql
psql -X -c 'INSERT INTO tammarpg.lane (lane_id) VALUES (42)'
```

아래 코드를 `demo.mjs`로 저장하고 `node demo.mjs`를 실행하세요. 두 그룹이 `text.*`를 구독한 뒤 `hello`를 한 번만 발행합니다. `uppercase` 그룹은 대문자로 바꾼 `HELLO`를, `length` 그룹은 문자열 길이 `5`를 출력합니다.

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
- **재시도** — 처리 함수가 성공하면 워커가 완료를 기록합니다. 실패하거나 15분 안에 완료를 확인하지 못하면 그룹 설정에 따라 재시도합니다. 기본값은 0회입니다. 재시도를 마친 실패 건은 `deadLetters`로 조회합니다. 처리 함수에서 오류가 나면 워커는 진행 중인 작업을 마친 뒤 멈추고 오류를 반환합니다.
- **중복 처리 방지** — 같은 이벤트를 다시 발행할 때는 `eventId`를 그대로 쓰세요. 기본 설정에서는 처리가 끝난 뒤에도 ID를 최소 24시간 보관합니다. 작업을 마친 워커가 완료를 기록하기 전에 종료되면 같은 작업을 다시 실행할 수 있습니다. 처리 함수에서도 `eventId`로 이미 처리한 작업인지 확인하세요.
- **속도 제한과 일시정지** — 그룹 이름은 접두사 없이 자유롭게 정할 수 있습니다. 대소문자를 구분하며 UTF-8 기준 1~256바이트까지 허용합니다. 앞뒤 공백과 제어 문자는 쓸 수 없습니다. `createGroup('shared', 500)`으로 그룹을 만들고 `attachGroup(42, 'shared')`로 큐를 연결하면 그룹 전체에서 초당 최대 500건을 가져옵니다. `pauseGroup`으로 새 작업 가져오기를 멈추고 `resumeGroup`으로 재개합니다.

## 운영 설정

두 명령은 필요한 것만 실행하세요. 첫 명령은 미리 만든 서비스 계정 두 개에 모든 레인의 이벤트 등록·처리 권한을 각각 부여합니다. 신뢰하는 서버에서만 사용하세요. 두 번째는 스키마 소유자가 정리 작업을 등록하는 명령입니다. `postgres`에 pg_cron 1.5 이상을 미리 로드하고 백그라운드 워커를 켜야 합니다.

```sh
psql -X -v publisher=app_publisher -v worker=app_worker -f node_modules/tammarpg/sql/grant.sql
psql -X -f node_modules/tammarpg/sql/cron/register.sql
```

pg_cron을 쓰지 않으면 자동 커밋이 켜진 별도 연결에서 `CALL tammarpg.cron_groups()`를 매초, `CALL tammarpg.cron_maintenance(1,6,24,0)`를 매분 실행하세요. 완료 기한이 지난 건을 처리하고 본문과 오래된 ID를 정리합니다. 아직 해결하지 않은 실패 건은 본문을 보관합니다.

Aurora Serverless에서는 워커의 `readLoad`에 `auroraWriterLoad(...)`를 넘기면 CloudWatch에서 쓰기용 DB의 용량을 읽습니다. 처리 시간과 사용 가능한 DB 연결 수를 보면서 용량 단위당 워커 수(`workersPerUnit`)와 최댓값(`max`)을 조정하세요.

## 벤치마크

아래 수치는 C 모듈을 추가하기 전인 [4732a68](https://github.com/junyeongCHOI/tammarpg/commit/4732a687f209dfe3ff504d0c24c8875beb6e244b) 버전의 Node.js SDK에서 측정했습니다.

**발행자 1개, 소비자 1개, PostgreSQL 1개에 각각 1 vCPU와 메모리 1 GiB를 배정했습니다.** Apple M5에서 Linux arm64 컨테이너로 Node.js 22.23.2와 PostgreSQL 17.12를 실행했습니다. 큐는 하나이며 각 메시지에 무작위 Base64 문자열 256바이트를 담았습니다. 두 라이브러리 모두 PostgreSQL의 변경 로그 설정은 `max_wal_size = 6GB`로 통일했습니다.

발행과 소비를 동시에 시작해 모든 메시지의 발행과 완료 확인(ACK)이 끝날 때까지 **초당 완료 건수**를 측정했습니다. 두 라이브러리 모두 디스크에 기록하고 발행자와 소비자가 큐에 쓰는 DB 연결을 각각 최대 10개로 제한했습니다. 외부 서비스 호출, 재시도, 속도 제한, 주기적 정리는 제외했습니다.

### 단건과 64건 벌크

소비자는 tammarpg의 `consumeEvents`·`ackEvents`(단건은 `consumeEvent`·`ackEvent`)와 pg-boss의 `fetch`·`complete`를 직접 호출했습니다.

자동 묶음을 끄고 예열한 뒤 매회 즉시 작업 8,192건을 처리했습니다. 회차별 편차가 컸던 tammarpg 단건 동시 64건은 24회, 나머지는 8회 측정한 중앙값입니다. 단건은 프로세스마다 동시 요청을 1건 또는 64건으로 제한했습니다. 벌크는 64건씩 발행하고 소비자도 한 번에 최대 64건을 가져와 완료를 확인했습니다.

단건 요청 64개가 같은 큐에 몰려도 `Queue` 인스턴스 하나가 동시에 실행하는 발행 쿼리는 기본 2개입니다. 가져오기와 완료 확인도 같은 큐의 소비자 그룹마다 합쳐서 최대 2개로 제한합니다. `singleConcurrency`로 이 한도를 조정할 수 있습니다. 각 요청은 따로 커밋합니다.

| 라이브러리 | 단건 · 동시 1건 | 단건 · 동시 64건 | 벌크 64건 |
| --- | ---: | ---: | ---: |
| tammarpg 1.0.0 | **3,093** | **3,808** | **90,427** |
| pg-boss 12.42.1 | 1,752 | 790 | 28,856 |

### 자동 묶음과 메모리 사용량

자동 64건과 512건은 `publishEvent`를 각각 64번, 512번 동시에 호출한 결과입니다. 벌크 512건은 `publishEvents`를 한 번 호출했습니다. 소비자도 표에 적힌 수만큼 한 번에 가져오도록 요청했습니다. 방식별로 프로세스를 다섯 번 새로 띄웠습니다. 매번 예열 후 65,536건씩 다섯 번 처리했고, 표에는 총 25회의 중앙값을 적었습니다.

SDK는 본문을 최대 64건씩 묶고 용량이 충분히 줄어들 때만 Zstd로 압축합니다. 이번 측정에서는 512건을 8묶음으로 압축해 SQL 한 번으로 저장했습니다. 소비자는 DB에서 묶음당 한 행씩 받아 개별 메시지로 풀었습니다. 한 묶음의 완료 확인 토큰 64개가 순서대로 모두 들어오면 SDK는 첫 번째 토큰만 DB에 보냅니다.

| 발행 방식 | 완료/초 | DB 대기 시 | DB 정리 후 | 발행자 RSS | 소비자 RSS |
| --- | ---: | ---: | ---: | ---: | ---: |
| tammarpg · 자동 64건, 압축 끔 | 90,522 | 28.5 | 11.1 | 149.2 | 79.7 |
| tammarpg · 자동 64건 | 84,731 | 25.6 | 11.3 | 157.8 | 83.1 |
| tammarpg · 자동 512건 | 198,050 | 25.7 | 11.3 | 166.1 | 86.6 |
| tammarpg · 벌크 512건 | **232,237** | 25.9 | 11.3 | 172.0 | 86.8 |
| pg-boss · 벌크 512건 | 38,017 | 30.8 | 32.1 | 162.7 | 95.2 |

크기와 메모리 단위는 MiB입니다.

- **DB 대기 시 / 정리 후**는 큐 데이터와 인덱스가 차지한 디스크 용량입니다. 별도 시험에서 65,536건이 모두 대기할 때 한 번, 처리 후 `VACUUM FULL`로 미사용 공간을 회수한 뒤 한 번 측정했습니다. tammarpg는 본문을 지우고 중복 방지 이력만 남겼습니다. 기본 보관 기간은 24시간입니다. pg-boss는 완료된 작업 전체를 24시간 보관하도록 설정했습니다.
- **RSS**는 각 프로세스가 실제로 사용한 메모리입니다. 매번 새 프로세스를 띄우고, 각 회차 최댓값의 중앙값을 구했습니다. 자동 512건은 21회, 나머지는 7회 측정했습니다. 발행자 메모리에는 미리 준비한 입력 데이터가 포함됩니다.

### 큐 4만 개 환경에서의 처리량

같은 Mac에서 Node.js 22.21.1과 PostgreSQL 17.12를 컨테이너 없이 실행했습니다. 매번 DB와 프로세스를 새로 띄워 세 차례 측정했습니다. 처리 시간과 정리 시간은 각각 중앙값입니다.

큐 4만 개를 200개씩 200개 그룹으로 나눴습니다. 두 큐에 각각 2,097,152건을 발행하면서 개별 큐 또는 그룹 단위로 작업 가져오기를 12차례 멈췄다가 재개했습니다. 다른 큐 200개에서는 작업 12,800건이 만료됐습니다.

압축하기 쉬운 224바이트 본문을 256건씩 발행하고 최대 64건씩 처리했습니다. 총 4,194,304건을 **14.66초**에 처리했고 누락과 중복은 없었습니다. 남은 본문 정리에는 1.54초가 더 걸렸습니다.

발행과 소비를 한 프로세스에서 실행했습니다. 100ms마다 메모리 사용량을 기록했고, 세 차례 측정한 최대 RSS의 중앙값은 **165.8MiB**였습니다.
