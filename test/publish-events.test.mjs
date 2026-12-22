import assert from 'node:assert/strict'
import { randomBytes } from 'node:crypto'
import { readFileSync } from 'node:fs'
import test, { after, before } from 'node:test'
import pg from 'pg'
import { target } from '../scripts/install-events.mjs'

// Any database whose user may create databases; the tests build and drop their own.
const admin = process.env.TAMMARPG_EVENT_QUEUE_DATABASE
const skip = !admin
const bun = process.versions.bun
const { EventQueue, uuidv7 } = await import(bun ? '../src/event-queue.ts' : '../dist/event-queue.js')
const database = `tammarpg_publish_${randomBytes(6).toString('hex')}`

// Bun runs these tests on Bun.sql, Node.js on pg.
function connect() {
  if (bun) return new Bun.SQL({ adapter: 'postgres', database, max: 1 })
  const pool = new pg.Pool({ database, max: 1 })
  const unsafe = (text, values) => pool.query(text, values).then(({ rows }) => rows)
  return { unsafe, end: () => pool.end(), async begin(run) {
    await unsafe('BEGIN')
    try {
      const result = await run({ unsafe })
      await unsafe('COMMIT')
      return result
    } catch (error) {
      await unsafe('ROLLBACK')
      throw error
    }
  } }
}

let root, sql, lanes = 0
before(async () => {
  if (skip) return
  root = new pg.Client({ database: admin })
  await root.connect()
  await root.query(`CREATE DATABASE "${database}"`)
  const install = new pg.Client({ database })
  await install.connect()
  await install.query(readFileSync(target, 'utf8'))
  await install.end()
  sql = connect()
})
after(async () => {
  if (skip) return
  await sql?.end()
  await root.query(`DROP DATABASE IF EXISTS "${database}"`)
  await root.end()
})

async function lane() {
  await sql.unsafe('INSERT INTO tammarpg.lane(lane_id) VALUES($1::bigint)', [++lanes])
  await new EventQueue(sql).createConsumerGroup(lanes, 'all')
  await new EventQueue(sql).createConsumerGroup(lanes, 'some', { filters: ['test.*'] })
  return lanes
}

const event = (payload, more) => ({ eventId: uuidv7(), type: 'test.event', payload: Buffer.from(payload), ...more })
const events = (count, more) => Array.from({ length: count }, (_, i) => event(`body ${i}`, more))
const later = new Date(Date.now() + 3_600_000)
const magic = Buffer.from('895450470d0a1a0a00ff', 'hex')
const all = Buffer.from(Array.from({ length: 256 }, (_, i) => i))

// Each case returns the events published first, one by one, then the call under test.
const cases = {
  'every payload form, type, schedule and lifetime': () => ({ ttl: 60_000, call: [
    event(''), event(all), event(magic), event(Buffer.alloc(5000, all)), event('a,"b" \\ {NULL} 한글'),
    event('named null', { type: 'test.null' }), event('null', { type: 'null' }),
    event('later', { scheduledAt: later }), event('now', { scheduledAt: null })] }),
  'more than one pack': () => ({ call: events(100) }),
  'a scheduled pack with a lifetime': () => ({ ttl: 1000, call: events(8, { scheduledAt: later }) }),
  'packs in which some or all are already published': () => {
    const call = events(130)
    return { first: [call[3], ...call.slice(64, 128)], call }
  },
  'rows in which some are already published': () => {
    const call = [...events(3), event('later', { scheduledAt: later })]
    return { first: [call[0], call[3]], call }
  },
  'only events that are already published': () => {
    const call = events(9)
    return { first: call, call }
  },
  'copies of one event in the call': () => {
    const call = events(9)
    return { call: [call[0], ...call, { ...call[4], eventId: call[4].eventId.toUpperCase() }, call[8]] }
  },
  'required consumers that are filtered out or not registered': () => (
    { call: events(10, { type: 'other', required: ['some', 'a,"b" \\ 한글'] }) }),
  'a type no group accepts': id => ({ setup: `SELECT tammarpg.drop_consumer_group(${id},'all')`,
    call: [...events(9), event('lost', { type: 'other' })] }),
  'a pack no group accepts': id => ({ setup: `SELECT tammarpg.drop_consumer_group(${id},'all')`,
    call: events(9, { type: 'other' }) }),
  'an ID that has other contents': () => {
    const call = events(9)
    return { first: [{ ...call[5], payload: Buffer.from('other') }], call }
  },
  'an ID that has another time': () => {
    const call = events(3)
    return { first: [{ ...call[1], scheduledAt: later }], call }
  },
  'an ID given other contents in the same call': () => {
    const call = events(9)
    return { call: [...call, { ...call[2], type: 'test.other' }] }
  },
}

const singly = async (queue, id, call, ttl) => {
  const flags = []
  for (const item of call) flags.push(await queue.publishEvent(id, item, ttl))
  return flags
}
const together = (queue, id, call, ttl) => queue.publishEvents(id, call, ttl)

// What the call returned or threw, then what every group reads and how long each event lives.
async function outcome(build, publish, transaction) {
  const id = await lane()
  const { setup, first = [], call, ttl } = build(id)
  if (setup) await sql.unsafe(setup, [])
  const queue = new EventQueue(sql)
  await singly(queue, id, first)
  const run = handle => publish(new EventQueue(handle), id, call, ttl)
  const result = await (transaction ? sql.begin(run) : run(sql)).catch(error => (error.errno ?? error.code))
  await sql.unsafe('UPDATE tammarpg.consumer_delivery SET visible_at=now() WHERE scheduled', [])
  await sql.unsafe('UPDATE tammarpg.consumer_pack SET visible_at=now() WHERE scheduled', [])
  const groups = await sql.unsafe('SELECT group_name AS name,provisional FROM tammarpg.consumer_group WHERE lane_id=$1::bigint ORDER BY 1', [id])
  const read = {}
  for (const { name, provisional } of groups) {
    if (provisional) await queue.createConsumerGroup(id, name)
    const seen = read[name] = []
    for (const scheduled of [false, true]) {
      for (let part; (part = await queue.consumeEvents(id, name, 1000, { scheduled })).length;) {
        seen.push(...part.map(x => [x.type, x.payload.toString('hex'), x.scheduledAt?.getTime()].join()))
      }
    }
    seen.sort()
  }
  const lives = await sql.unsafe(`SELECT (expires_at-coalesce(scheduled_at,created_at))::text AS life,count(*)::integer AS events
    FROM tammarpg.shared_event WHERE lane_id=$1::bigint GROUP BY 1 ORDER BY 1`, [id])
  return { result, read, lives: lives.map(row => ({ ...row })) }
}

for (const [name, build] of Object.entries(cases)) {
  test(`publishEvents matches publishEvent: ${name}`, { skip }, async () => {
    const expected = await outcome(build, singly, true)
    assert.deepEqual(await outcome(build, together, true), expected)
    assert.deepEqual(await outcome(build, together, false), expected)
    if (Array.isArray(expected.result)) assert.ok(Object.values(expected.read).flat().length > 0)
    else assert.equal(expected.result, '22023')
  })
}

test('publishEvents sends one statement and rolls back with the caller', { skip }, async () => {
  const id = await lane()
  const call = events(100)
  let statements = 0
  const counted = handle => ({ unsafe: (text, values) => { statements++; return handle.unsafe(text, values) } })
  await assert.rejects(sql.begin(async tx => {
    assert.deepEqual(await new EventQueue(counted(tx)).publishEvents(id, call), Array(100).fill(true))
    throw new Error('undo')
  }), /undo/)
  assert.equal(statements, 1)
  assert.deepEqual(await new EventQueue(sql).publishEvents(id, call), Array(100).fill(true))
})

test('publishEvents rejects a call it cannot send as one statement', async () => {
  const queue = new EventQueue({ unsafe: () => assert.fail('sent') })
  await assert.rejects(queue.publishEvents(1, []), RangeError)
  await assert.rejects(queue.publishEvents(1, events(1001)), RangeError)
  await assert.rejects(queue.publishEvents(1, [event('a'), event('b', { required: ['audit'] })]), /same required consumers/)
  await assert.rejects(queue.publishEvents(1, [event('a'), { ...event('b'), payload: 'text' }]), TypeError)
})
