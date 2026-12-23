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
const load = name => import(bun ? `../src/${name}.ts` : `../dist/${name}.js`)
const { EventQueue, uuidv7 } = await load('event-queue')
const { Queue } = await load('queue')
const { PayloadCodec } = await load('codec')
const { runEventWorkers } = await load('event-workers')
const database = `tammarpg_undecodable_${randomBytes(6).toString('hex')}`

const magic = Buffer.from('895450470d0a1a0a', 'hex')
const marked = Buffer.concat([magic, Buffer.from('not an envelope')])
const envelope = new PayloadCodec().encode(marked)
const event = (payload, more) => ({ eventId: uuidv7(), type: 'test.event', payload: Buffer.from(payload), ...more })

let root, sql, lanes = 0
const queues = []
const open = options => {
  const queue = new Queue({ database, max: 2, ...options })
  queues.push(queue)
  return queue
}
async function lane(options) {
  await sql.query('INSERT INTO tammarpg.lane(lane_id) VALUES($1::bigint)', [++lanes])
  await open().createConsumerGroup(lanes, 'work', options)
  return lanes
}
before(async () => {
  if (skip) return
  root = new pg.Client({ database: admin })
  await root.connect()
  await root.query(`CREATE DATABASE "${database}"`)
  sql = new pg.Client({ database })
  await sql.connect()
  await sql.query(readFileSync(target, 'utf8'))
})
after(async () => {
  if (skip) return
  await Promise.all(queues.map(queue => queue.close()))
  await sql?.end()
  await root.query(`DROP DATABASE IF EXISTS "${database}"`)
  await root.end()
})

// SQL producers and clients without the codec can store bodies that no reader accepts.
const store = (id, payload, eventId = uuidv7()) =>
  sql.query("SELECT tammarpg.publish_event($1,$2,'test.event',$3)", [id, eventId, payload]).then(() => eventId)

test('a codec that does not compress still escapes the reserved prefixes', () => {
  const codec = new PayloadCodec({}, false)
  for (const body of [marked, envelope]) {
    assert.equal(codec.canStoreRaw(body), false)
    assert.ok(!codec.encode(body).equals(body))
    assert.ok(codec.decode(codec.encode(body)).equals(body))
  }
  const large = Buffer.alloc(100_000)
  assert.equal(codec.encode(large), large)
  assert.ok(codec.canStoreRaw(large))
  for (const text of ['~pqz1:', '~pqz1:z', '~pqz1:rx', 'plain', 'x'.repeat(10_000)]) {
    assert.equal(codec.encodeText(text), text.startsWith('~') ? '~pqz1:r' + text : text)
    assert.equal(codec.decodeText(codec.encodeText(text)), text)
  }
})

test("'decode' mode round-trips reserved prefixes on every publish path", { skip }, async () => {
  const reader = open()
  for (const autoBatch of [true, false]) {
    const id = await lane()
    const writer = open({ compression: 'decode', autoBatch })
    const sent = [marked, envelope, Buffer.from('plain'), Buffer.alloc(5000), marked, envelope].map(body => event(body))
    assert.deepEqual(await Promise.all(sent.slice(0, 4).map(item => writer.publishEvent(id, item))), [true, true, true, true])
    assert.equal(await writer.publishEvents(id, sent.slice(4)), 2)
    assert.equal(await writer.publishEvents(id, sent), 0)
    for (const queue of [reader, writer]) {
      const got = await queue.consumeEvents(id, 'work', 3)
      assert.equal(got.length, 3)
      for (const { eventId, payload } of got) assert.ok(payload.equals(sent.find(x => x.eventId === eventId).payload))
    }
  }
})

test('one undecodable event fails alone and becomes a listed dead letter', { skip }, async () => {
  const queue = open()
  for (const reader of [queue, open({ compression: 'decode' }), new EventQueue({
    unsafe: (text, values) => sql.query(text, values).then(({ rows }) => rows),
  })]) {
    const id = await lane()
    const good = [event('one'), event('two')]
    await queue.publishEvent(id, good[0])
    const bad = await store(id, marked)
    await queue.publishEvent(id, good[1])
    const got = await reader.consumeEvents(id, 'work', 10)
    assert.deepEqual(got.map(x => x.payload.toString()), ['one', 'two'])
    assert.equal(await reader.ackEvents(id, 'work', got.map(x => x.receipt)), 2)
    const [letter, ...rest] = await reader.deadLetters(id, 'work')
    assert.equal(rest.length, 0)
    assert.deepEqual([letter.eventId, letter.payload.length], [bad, 0])
    assert.match(letter.payloadError, /cannot be decoded/)
    assert.equal(letter.reason, letter.payloadError)
    assert.equal(await reader.discardEvents(id, 'work', [bad]), 1)
  }
})

test('retries apply to an undecodable event, and nextEvents asks to be called again', { skip }, async () => {
  const id = await lane({ maxRetries: 1, retryDelayMs: 0 })
  const queue = new EventQueue({ unsafe: (text, values) => sql.query(text, values).then(({ rows }) => rows) })
  await store(id, marked)
  for (let i = 0; i < 2; i++) {
    assert.deepEqual(await queue.nextEvents(id, 'work', 10), { events: [], acked: 0, waitMs: 0 })
  }
  assert.deepEqual(await queue.nextEvents(id, 'work', 10), { events: [], acked: 0, waitMs: null })
  assert.equal((await queue.deadLetters(id, 'work'))[0].attempt, 2)
})

test('a broken frame costs its own events, whole or split', { skip }, async () => {
  const queue = open()
  for (const limit of [1000, 5]) {
    const id = await lane()
    const batches = [0, 1].map(n => Array.from({ length: 64 }, (_, i) => event(`${n} ${i} `.repeat(40))))
    for (const batch of batches) assert.equal(await queue.publishEvents(id, batch), 64)
    const { rowCount } = await sql.query(`UPDATE tammarpg.shared_frame SET data=set_byte(data,20,get_byte(data,20)#255)
      WHERE frame_id=(SELECT min(pack_id) FROM tammarpg.shared_event WHERE lane_id=$1)`, [id])
    assert.equal(rowCount, 1)
    const seen = []
    for (let n; (n = await queue.processEvents(id, 'work', item => { seen.push(item.eventId) }, { limit })););
    assert.deepEqual(seen.sort(), batches[1].map(x => x.eventId).sort())
    const letters = await queue.deadLetters(id, 'work', 1000)
    assert.deepEqual(letters.map(x => x.eventId).sort(), batches[0].map(x => x.eventId).sort())
    assert.ok(letters.every(x => x.payloadError && !x.payload.length))
  }
})

test('workers keep running past undecodable events', { skip }, async () => {
  const queue = open()
  const id = await lane()
  for (let i = 0; i < 20; i++) await store(id, marked)
  await queue.publishEvent(id, event('last'))
  const stop = new AbortController()
  const seen = []
  await runEventWorkers(queue, 'work', item => {
    seen.push(item.payload.toString())
    stop.abort()
  }, { limit: 4, signal: AbortSignal.any([stop.signal, AbortSignal.timeout(10_000)]) })
  assert.deepEqual(seen, ['last'])
  assert.equal((await queue.deadLetters(id, 'work')).length, 20)
})
