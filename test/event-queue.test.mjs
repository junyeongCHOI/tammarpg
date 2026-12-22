import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { randomBytes } from 'node:crypto'
import { readFileSync } from 'node:fs'
import test, { after, before } from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'
import pg from 'pg'
import { render, target } from '../scripts/install-events.mjs'

// Any database whose user may create databases and roles; the tests build and drop their own.
const admin = process.env.TAMMARPG_EVENT_QUEUE_DATABASE
const skip = !admin
const bun = process.versions.bun
const moduleUrl = name => new URL(bun ? `../src/${name}.ts` : `../dist/${name}.js`, import.meta.url).href
const { EventQueue, uuidv7 } = await import(moduleUrl('event-queue'))
const { Queue } = await import(moduleUrl('queue'))

const suffix = randomBytes(6).toString('hex')
const database = `tammarpg_events_${suffix}`
const owner = `tammarpg_owner_${suffix}`
const app = `tammarpg_App_${suffix}` // Upper case, so every statement must quote it.

// Bun runs these tests on Bun.sql, Node.js on pg behind the same template tag, unsafe() and begin().
function connect(role, max = 2) {
  if (bun) return new Bun.SQL({ adapter: 'postgres', database, max, connection: { role } })
  const pool = new pg.Pool({ database, max, options: `-c role=${role}` })
  const handle = client => {
    const unsafe = (text, values) => client.query(text, values).then(({ rows }) => rows)
    return Object.assign((parts, ...values) => unsafe(parts.reduce((text, part, i) => `${text}$${i}${part}`), values), { unsafe })
  }
  return Object.assign(handle(pool), { end: () => pool.end(), async begin(run) {
    const client = await pool.connect()
    try {
      await client.query('BEGIN')
      const result = await run(handle(client))
      await client.query('COMMIT')
      return result
    } catch (error) {
      await client.query('ROLLBACK')
      throw error
    } finally {
      client.release()
    }
  } })
}

const first = async (sql, text, values = []) => Object.values((await sql.unsafe(text, values))[0])[0]
const event = (payload, more) => ({ eventId: uuidv7(), type: 'test.event', payload: Buffer.from(payload), ...more })
const between = (value, low, high) => assert.ok(value !== null && value >= low && value <= high, `${value} not in ${low}..${high}`)
class Rollback extends Error {}

let root, setup, sql, queue, lanes = 0
async function lane(options) {
  await setup.unsafe('INSERT INTO tammarpg.lane(lane_id) VALUES($1::bigint)', [++lanes])
  await new EventQueue(setup).createConsumerGroup(lanes, 'work', options)
  return lanes
}

before(async () => {
  if (skip) return
  root = new pg.Client({ database: admin })
  await root.connect()
  for (const role of [owner, app]) await root.query(`CREATE ROLE "${role}"`)
  await root.query(`CREATE DATABASE "${database}" OWNER "${owner}"`)
  setup = connect(owner, 1)
  sql = connect(app)
  queue = new EventQueue(sql)
  await setup.begin(async tx => {
    const settings = "SELECT current_setting('search_path')||current_setting('TimeZone')"
    await tx.unsafe("SET LOCAL TIME ZONE 'Asia/Seoul'")
    const caller = await first(tx, settings)
    const install = tx.unsafe(readFileSync(target, 'utf8'))
    await (bun ? install.simple() : install)
    assert.equal(await first(tx, settings), caller)
    await tx.unsafe('SELECT tammarpg.grant_events($1::text::regrole)', [`"${app}"`])
  })
})

after(async () => {
  if (skip) return
  await sql?.end()
  await setup?.end()
  await root.query(`DROP DATABASE IF EXISTS "${database}"`)
  for (const role of [owner, app]) await root.query(`DROP ROLE IF EXISTS "${role}"`)
  await root.end()
})

test('the committed events-only install matches its sources', () => {
  assert.equal(readFileSync(target, 'utf8'), render(), 'run npm run build:sql')
})

test('EventQueue never loads pg', () => {
  const loaded = name => execFileSync(process.execPath, [bun ? '-e' : '--input-type=module', ...(bun ? [] : ['-e']),
    `import { createRequire } from 'node:module'; await import(${JSON.stringify(moduleUrl(name))});
     console.log(Object.keys(createRequire(${JSON.stringify(import.meta.url)}).cache).some(x => x.includes('/node_modules/pg/')))`],
    { encoding: 'utf8' }).trim()
  assert.equal(loaded('queue'), 'true')
  assert.equal(loaded('event-queue'), 'false')
})

test('the events-only install is self-contained and partition-free', { skip }, async () => {
  const missing = await setup.unsafe(`SELECT DISTINCT p.proname,r.name FROM pg_proc p
    CROSS JOIN LATERAL (SELECT (regexp_matches(p.prosrc,'tammarpg\\.(\\w+)','g'))[1] AS name) r
    WHERE p.pronamespace='tammarpg'::regnamespace
      AND NOT EXISTS(SELECT FROM pg_class c WHERE c.relnamespace=p.pronamespace AND c.relname=r.name)
      AND NOT EXISTS(SELECT FROM pg_proc f WHERE f.pronamespace=p.pronamespace AND f.proname=r.name)`, [])
  // _settle_groups looks this one up before using it.
  assert.deepEqual(missing.map(row => ({ ...row })), [{ proname: '_settle_groups', name: 'lane_reserve' }])
  assert.equal(await first(setup, `SELECT count(*)::integer FROM pg_class
    WHERE relnamespace='tammarpg'::regnamespace AND (relkind='p' OR relispartition)`), 0)
})

test('publish and ACK commit or roll back with the caller', { skip }, async () => {
  const id = await lane({ maxRetries: 1 })
  const kept = event('kept')
  await assert.rejects(sql.begin(async tx => {
    assert.equal(await new EventQueue(tx).publishEvent(id, event('lost')), true)
    throw new Rollback()
  }), Rollback)
  assert.equal(await queue.eventWaitMs(id, 'work'), null)
  assert.deepEqual(await queue.consumeEvents(id, 'work', 10), [])

  await sql.begin(tx => new EventQueue(tx).publishEvent(id, kept))
  assert.equal(await queue.publishEvent(id, kept), false)
  await assert.rejects(queue.publishEvent(id, { ...kept, payload: Buffer.from('other') }))
  assert.equal(await queue.eventWaitMs(id, 'work'), 0)

  const [claimed, ...rest] = await queue.consumeEvents(id, 'work', 10, { worker: 'w1' })
  assert.equal(rest.length, 0)
  assert.deepEqual([claimed.eventId, claimed.type, claimed.payload.toString(), claimed.attempt, claimed.scheduledAt],
    [kept.eventId, 'test.event', 'kept', 1, null])
  await assert.rejects(sql.begin(async tx => {
    assert.equal(await new EventQueue(tx).ackEvent(id, 'work', claimed.receipt), true)
    throw new Rollback()
  }), Rollback)
  between(await queue.eventWaitMs(id, 'work'), 890_000, 901_000)
  assert.equal(await sql.begin(tx => new EventQueue(tx).ackEvent(id, 'work', claimed.receipt)), true)
  assert.equal(await queue.eventWaitMs(id, 'work'), null)
  assert.equal(await queue.failEvent(id, 'work', claimed.receipt, 'late'), false)

  // A claim made inside a rolled-back transaction leaves the event untouched.
  await queue.publishEvent(id, event('again'))
  await assert.rejects(sql.begin(async tx => {
    assert.equal((await new EventQueue(tx).consumeEvents(id, 'work', 1)).length, 1)
    throw new Rollback()
  }), Rollback)
  const [again] = await queue.consumeEvents(id, 'work', 1)
  assert.equal(again.attempt, 1)
  assert.equal(await queue.ackEvents(id, 'work', [again.receipt]), 1)
})

test('payload bytes survive raw, compressed and escaped storage, and match Queue', { skip }, async () => {
  const id = await lane()
  const all = Buffer.from(Array.from({ length: 256 }, (_, i) => i))
  const magic = Buffer.from('895450470d0a1a0a00ff', 'hex')
  const bodies = [Buffer.alloc(0), all, magic, randomBytes(4096), Buffer.alloc(100_000, all), all.subarray(100, 130)]
  const sent = bodies.map(payload => event(payload, { required: ['work', 'a,"b" \\ 한글'] }))
  for (const item of sent) assert.equal(await queue.publishEvent(id, item), true)
  const received = await queue.consumeEvents(id, 'work', 100)
  assert.equal(received.length, sent.length)
  for (const { eventId, payload } of received) {
    assert.ok(Buffer.isBuffer(payload) && payload.equals(sent.find(x => x.eventId === eventId).payload))
  }
  assert.equal(await queue.ackEvents(id, 'work', received.map(x => x.receipt)), sent.length)

  const other = new Queue({ database, options: `-c role=${owner}`, max: 1 })
  try {
    for (const item of sent) assert.equal(await other.publishEvent(id, item), false)
    const bulk = Array.from({ length: 70 }, (_, i) => event(Buffer.alloc(300, i)))
    assert.equal(await other.publishEvents(id, bulk), 70)
    for (let left = 70; left > 0;) {
      const part = await queue.consumeEvents(id, 'work', 30)
      for (const { eventId, payload } of part) assert.ok(payload.equals(bulk.find(x => x.eventId === eventId).payload))
      assert.equal(await queue.ackEvents(id, 'work', part.map(x => x.receipt)), part.length)
      left -= part.length
      assert.ok(part.length > 0)
    }
  } finally {
    await other.close()
  }
})

test('nextEvents claims both modes, oldest due first, and otherwise says how long to wait', { skip }, async () => {
  const id = await lane({ maxRetries: 1 })
  assert.deepEqual(await queue.nextEvents(id, 'work', 10), { events: [], acked: 0, waitMs: null })
  const at = ms => ({ scheduledAt: new Date(Date.now() + ms) })
  const [early, now, later] = [event('early', at(40)), event('now'), event('later', at(3_600_000))]
  for (const item of [early, later]) await queue.publishEvent(id, item)
  between((await queue.nextEvents(id, 'work', 10)).waitMs, 0, 1_000)
  await sleep(80)
  await queue.publishEvent(id, now)
  const one = await queue.nextEvents(id, 'work', 1, { worker: 'w1' })
  assert.deepEqual([one.events.map(x => x.eventId), one.acked, one.waitMs], [[early.eventId], 0, null])
  assert.ok(one.events[0].scheduledAt instanceof Date)
  await queue.failEvent(id, 'work', one.events[0].receipt, 'again')
  const two = await queue.nextEvents(id, 'work', 10)
  assert.deepEqual(two.events.map(x => [x.payload.toString(), x.attempt]), [['now', 1]])
  // The hour-long schedule is the only wait left once these leases are gone.
  between((await queue.nextEvents(id, 'work', 10)).waitMs, 1, 1_000)
  await assert.rejects(queue.nextEvents(id, 'unknown', 1))
  await assert.rejects(queue.nextEvents(id, 'work', 0))

  // A full pack, a compressed frame and split singles share one reply.
  const mixed = await lane()
  const pool = new Queue({ database })
  const items = n => Array.from({ length: n }, (_, i) => event(`${n}:${i}:`.padEnd(200, 'x')))
  const sent = [...items(12), ...items(64), ...items(3)]
  await pool.publishEvents(mixed, sent.slice(0, 12))
  await pool.publishEvents(mixed, sent.slice(12, 76))
  for (const item of sent.slice(76)) await pool.publishEvent(mixed, item)
  assert.equal(await pool.eventWaitMs(mixed, 'work'), 0)
  await pool.close()
  const got = new Map()
  let receipts = [], reply
  do {
    reply = await queue.nextEvents(mixed, 'work', 1000, { receipts })
    assert.equal(reply.acked, receipts.length)
    receipts = reply.events.map(x => x.receipt)
    for (const x of reply.events) got.set(x.eventId, x.payload.toString())
  } while (reply.events.length)
  assert.deepEqual([...got].sort(), sent.map(x => [x.eventId, x.payload.toString()]).sort())
  assert.equal(reply.waitMs, null)

  // An expired event that maintenance has not removed yet must not make its mode look the oldest.
  const stale = await lane()
  const [due, fresh] = [event('due', at(20)), event('fresh')]
  await queue.publishEvent(stale, event('expired'), 1)
  await queue.publishEvent(stale, due)
  await sleep(40)
  await queue.publishEvent(stale, fresh)
  for (const item of [due, fresh]) assert.equal((await queue.nextEvents(stale, 'work', 1)).events[0].eventId, item.eventId)
})

test('nextEvents never makes an ACK wait for a rate limit', { skip }, async () => {
  const id = await lane({ capacity: 100 })
  for (const name of ['a', 'b', 'c']) await queue.publishEvent(id, event(name))
  const [a] = (await queue.nextEvents(id, 'work', 1)).events
  await sql.begin(async tx => {
    // This claim holds the group's counter until it commits.
    const [b] = (await new EventQueue(tx).nextEvents(id, 'work', 1)).events
    assert.equal(b.payload.toString(), 'b')
    await setup.unsafe("SET lock_timeout='200ms'")
    const other = new EventQueue(setup)
    assert.deepEqual(await other.nextEvents(id, 'work', 1, { receipts: [a.receipt] }), { events: [], acked: 1, waitMs: 0 })
    await setup.unsafe('RESET lock_timeout')
  })
  assert.equal((await queue.nextEvents(id, 'work', 1)).events[0].payload.toString(), 'c')
})

test('nextEvents ACKs first and commits or rolls back both with the caller', { skip }, async () => {
  const id = await lane({ maxRetries: 1 })
  const [a, b] = [event('a'), event('b')]
  for (const item of [a, b]) await queue.publishEvent(id, item)
  const [{ receipt }] = (await queue.nextEvents(id, 'work', 1)).events
  let undone
  await assert.rejects(sql.begin(async tx => {
    undone = await new EventQueue(tx).nextEvents(id, 'work', 1, { receipts: [receipt] })
    throw new Rollback()
  }), Rollback)
  assert.deepEqual([undone.acked, undone.events[0].eventId], [1, b.eventId])
  assert.equal(await queue.ackEvent(id, 'work', undone.events[0].receipt), false)
  const next = await sql.begin(tx => new EventQueue(tx).nextEvents(id, 'work', 1, { receipts: [receipt] }))
  assert.deepEqual([next.acked, next.events[0].eventId, next.events[0].attempt], [1, b.eventId, 1])
  // The wait must not count the lease that this very call ends.
  assert.deepEqual(await queue.nextEvents(id, 'work', 1, { receipts: [next.events[0].receipt] }),
    { events: [], acked: 1, waitMs: null })

  // A rejected receipt claims nothing, and says that there is something to claim.
  await queue.publishEvent(id, event('c'))
  assert.deepEqual(await queue.nextEvents(id, 'work', 1, { receipts: [uuidv7()] }), { events: [], acked: 0, waitMs: 0 })
  const [c] = (await queue.nextEvents(id, 'work', 1)).events
  await queue.publishEvent(id, event('d'))
  // An administrator holding the lane delays the claim, not the ACK.
  await setup.begin(async tx => {
    await tx.unsafe('SELECT FROM tammarpg.lane WHERE lane_id=$1::bigint FOR UPDATE', [id])
    assert.deepEqual(await queue.nextEvents(id, 'work', 1, { receipts: [c.receipt] }), { events: [], acked: 1, waitMs: 0 })
  })
  assert.equal((await queue.nextEvents(id, 'work', 1)).events[0].payload.toString(), 'd')
})

test('eventWaitMs follows schedules, retries, leases, expiry and pauses', { skip }, async () => {
  const id = await lane({ filters: ['test.*'], ackTimeoutMs: 400, maxRetries: 1, retryDelayMs: 300 })
  assert.equal(await queue.eventWaitMs(id, 'work', true), null)
  await queue.publishEvent(id, event('later', { scheduledAt: new Date(Date.now() + 3_600_000) }))
  between(await queue.eventWaitMs(id, 'work', true), 3_590_000, 3_601_000)
  await queue.publishEvent(id, event('far', { scheduledAt: new Date(Date.now() + 40 * 86_400_000) }))
  await queue.publishEvent(id, event('soon', { scheduledAt: new Date(Date.now() + 300) }))
  assert.equal(await queue.eventWaitMs(id, 'work'), null)
  assert.deepEqual(await queue.consumeEvents(id, 'work', 10, { scheduled: true }), [])
  const claim = async scheduled => {
    await sleep(await queue.eventWaitMs(id, 'work', scheduled) + 2)
    return queue.consumeEvents(id, 'work', 10, { scheduled })
  }
  const [soon, ...none] = await claim(true)
  assert.deepEqual([soon.payload.toString(), none.length], ['soon', 0])

  // A failure waits for the retry delay. The last attempt leaves nothing to wake for, even once its lease ends.
  assert.equal(await queue.failEvent(id, 'work', soon.receipt, 'boom'), true)
  between(await queue.eventWaitMs(id, 'work', true), 1, 300)
  const [retry] = await claim(true)
  assert.deepEqual([retry.eventId, retry.attempt], [soon.eventId, 2])
  const hour = [3_580_000, 3_601_000]
  between(await queue.eventWaitMs(id, 'work', true), ...hour)
  // The database's clock decides when a lease ends, and the test's own may be ahead of it.
  await setup.unsafe('SELECT pg_sleep(extract(epoch FROM $1::timestamptz-clock_timestamp())+0.005)', [retry.ackDueAt.toISOString()])
  between(await queue.eventWaitMs(id, 'work', true), ...hour)
  assert.equal(await queue.ackEvent(id, 'work', retry.receipt), false)
  const [dead] = await queue.deadLetters(id, 'work')
  assert.deepEqual([dead.eventId, dead.reason, dead.payload.toString(), dead.attempt], [soon.eventId, 'ack_timeout', 'soon', 2])
  assert.equal(await queue.redriveEvents(id, 'work', [soon.eventId]), 1)
  assert.equal(await queue.eventWaitMs(id, 'work', true), 0)

  // A crashed worker's event comes back after its lease and the retry delay, in the first read.
  await queue.publishEvent(id, event('crash'))
  assert.equal((await claim(false)).length, 1)
  between(await queue.eventWaitMs(id, 'work'), 401, 700)
  assert.equal((await claim(false))[0].attempt, 2)

  const brief = await lane()
  await queue.publishEvent(brief, event('brief'), 1)
  await sleep(5)
  assert.equal(await queue.eventWaitMs(brief, 'work'), null)
  await queue.publishEvent(brief, event('held'))
  await setup.unsafe('SELECT tammarpg.pause_consumer_group($1::bigint,$2::text)', [brief, 'work'])
  assert.equal(await queue.eventWaitMs(brief, 'work'), null)
  await setup.unsafe('SELECT tammarpg.resume_consumer_group($1::bigint,$2::text)', [brief, 'work'])
  assert.equal(await queue.eventWaitMs(brief, 'work'), 0)
  const capped = await lane()
  await queue.publishEvent(capped, event('capped', { scheduledAt: new Date(Date.now() + 40 * 86_400_000) }))
  assert.equal(await queue.eventWaitMs(capped, 'work', true), 2 ** 31 - 1)
  await assert.rejects(queue.eventWaitMs(capped, 'unknown'))
})

test('eventWaitMs waits for the next window of a spent rate limit', { skip }, async () => {
  const windowSeconds = 1_000_000_000 // The current window ends in 2033.
  const own = await lane({ capacity: 1, windowSeconds })
  const shared = await lane()
  await setup.unsafe("SELECT tammarpg.create_group('shared',1,make_interval(secs=>$1::integer))", [windowSeconds])
  await setup.unsafe("SELECT tammarpg.attach_group($1::bigint,'shared')", [shared])
  for (const id of [own, shared]) {
    for (const body of ['first', 'second']) await queue.publishEvent(id, event(body))
    assert.equal(await queue.eventWaitMs(id, 'work'), 0)
    assert.equal((await queue.consumeEvents(id, 'work', 10)).length, 1)
    assert.equal(await queue.eventWaitMs(id, 'work'), 2 ** 31 - 1)
    assert.deepEqual(await queue.consumeEvents(id, 'work', 10), [])
  }
  await setup.unsafe("SELECT tammarpg.set_group_rate('shared',2,make_interval(secs=>$1::integer))", [windowSeconds])
  assert.equal(await queue.eventWaitMs(shared, 'work'), 0)
  assert.equal((await queue.consumeEvents(shared, 'work', 10)).length, 1)

  // One claim prepays a block of permits, which a lane with a second key or its own credits cannot spend.
  await setup.unsafe("SELECT tammarpg.create_group('prepaid',160,make_interval(secs=>$1::integer))", [windowSeconds])
  await setup.unsafe("SELECT tammarpg.configure_group_scale('prepaid',10)", [])
  const [single, double, scaled] = [await lane(), await lane(), await lane()]
  for (const id of [single, scaled]) await setup.unsafe("SELECT tammarpg.attach_group($1::bigint,'prepaid')", [id])
  await setup.unsafe("SELECT tammarpg.set_lane_groups($1::bigint,ARRAY['prepaid','shared'])", [double])
  for (const id of [single, double]) await queue.publishEvent(id, event('one'))
  assert.equal((await queue.consumeEvents(single, 'work', 1)).length, 1)
  assert.equal(await first(setup, "SELECT sum(remaining)::integer FROM tammarpg.group_credit WHERE group_key='prepaid'"), 9)
  assert.equal(await queue.eventWaitMs(double, 'work'), 2 ** 31 - 1)
  assert.deepEqual(await queue.consumeEvents(double, 'work', 1), [])
  await setup.unsafe('SELECT tammarpg.configure_scale($1::bigint,1)', [scaled])
  for (let i = 0; i <= 150; i++) await queue.publishEvent(scaled, event('many'))
  assert.equal((await queue.consumeEvents(scaled, 'work', 1000)).length, 150)
  assert.equal(await queue.eventWaitMs(scaled, 'work'), 2 ** 31 - 1)
  assert.deepEqual(await queue.consumeEvents(scaled, 'work', 1), [])
  await queue.publishEvent(single, event('two'))
  assert.equal(await queue.eventWaitMs(single, 'work'), 0)
  assert.equal((await queue.consumeEvents(single, 'work', 1)).length, 1)
})

test('the README consumer outlives a failing handler', { skip }, async () => {
  const [code, ...translated] = ['', '.ko', '.ja', '.zh-CN'].map(language => {
    const text = readFileSync(new URL(`../README${language}.md`, import.meta.url), 'utf8')
    return text.match(/```js\n(import \{ sql \} from 'bun'\n[^]*?)```/)[1].replace(/ +\/\/ .*/g, '')
  })
  for (const other of translated) assert.equal(other, code)

  await setup.unsafe('CREATE TABLE public.orders(id integer PRIMARY KEY,billed boolean NOT NULL DEFAULT false)', [])
  await setup.unsafe(`GRANT SELECT,INSERT,UPDATE ON public.orders TO "${app}"`, [])
  await setup.unsafe('INSERT INTO tammarpg.lane(lane_id) VALUES(42)', [])
  await queue.createConsumerGroup(42, 'billing', { maxRetries: 1, retryDelayMs: 50 })
  await sql.unsafe('INSERT INTO public.orders(id) VALUES(8),(9)', [])
  const bad = event('not a number')
  for (const item of [bad, event('8'), event('9', { scheduledAt: new Date(Date.now() + 400) })]) await queue.publishEvent(42, item)

  // Only the first run is started here; the retry and the scheduled event rely on its timer.
  const AsyncFunction = (async () => {}).constructor
  const { run, stop } = await new AsyncFunction('sql', 'EventQueue', 'uuidv7',
    `${code.replace(/^import .*\n/gm, '')}\nreturn { run, stop: () => clearTimeout(timer) }`)(sql, EventQueue, uuidv7)
  try {
    await run()
    await sleep(1000)
    assert.equal(await first(sql, 'SELECT string_agg(id::text,$1::text ORDER BY id) FROM public.orders WHERE billed', [',']), '7,8,9')
    const dead = await queue.deadLetters(42, 'billing')
    assert.deepEqual(dead.map(x => [x.eventId, x.attempt]), [[bad.eventId, 2]])
    assert.match(dead[0].reason, /not a number/)
  } finally {
    stop()
  }
})

test('maintenance removes finished events and old IDs but keeps dead letters', { skip }, async () => {
  const id = await lane()
  const [done, dead, recent] = [event('done'), event('dead'), event('recent')]
  for (const item of [done, dead, recent]) await queue.publishEvent(id, item)
  const claimed = await queue.consumeEvents(id, 'work', 10)
  for (const { eventId, receipt } of claimed) {
    if (eventId === dead.eventId) await queue.failEvent(id, 'work', receipt, 'broken')
    else await queue.ackEvent(id, 'work', receipt)
  }
  // Per event: undefined once the ID is gone, else [payload kept, deliveries].
  const stored = async () => {
    const rows = await setup.unsafe(`SELECT e.event_id,e.payload IS NOT NULL AS body,
      (SELECT count(*)::integer FROM tammarpg.consumer_delivery d WHERE d.event_id=e.event_id) AS deliveries
      FROM tammarpg.shared_event e WHERE e.event_id=ANY($1::uuid[])`, [[done.eventId, dead.eventId, recent.eventId]])
    const found = new Map(rows.map(row => [row.event_id, [row.body, row.deliveries]]))
    return [done, dead, recent].map(item => found.get(item.eventId))
  }
  await queue.maintain()
  assert.deepEqual(await stored(), [[false, 0], [true, 1], [false, 0]])
  assert.equal(await queue.publishEvent(id, done), false)

  await setup.unsafe("UPDATE tammarpg.shared_event SET closed_at=closed_at-interval '25 hours' WHERE event_id=$1::uuid", [done.eventId])
  assert.equal(await queue.maintain(48), 0)
  assert.equal(await queue.maintain(), 1)
  assert.deepEqual(await stored(), [undefined, [true, 1], [false, 0]])
  await assert.rejects(queue.maintain(23))

  assert.equal((await queue.deadLetters(id, 'work')).length, 1)
  assert.equal(await queue.discardEvents(id, 'work', [dead.eventId]), 1)
  await queue.maintain()
  assert.deepEqual(await stored(), [undefined, [false, 0], [false, 0]])
})

test('the application role reaches the schema only through the granted functions', { skip }, async () => {
  const denied = error => (error.errno ?? error.code) === '42501'
  await assert.rejects(sql.unsafe('SELECT 1 FROM tammarpg.shared_event', []), denied)
  await assert.rejects(sql.unsafe("SELECT tammarpg.drop_consumer_group(1,'work')", []), denied)
  await assert.rejects(sql.unsafe("SELECT tammarpg.grant_events('public'::regrole)", []))
  assert.equal(typeof await queue.createConsumerGroup(1, 'late', { filters: ['a.b', 'c.*'], capacity: 5n }), 'bigint')
})
