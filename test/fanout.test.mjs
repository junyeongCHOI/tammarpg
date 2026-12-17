import assert from 'node:assert/strict'
import { randomBytes, randomUUID } from 'node:crypto'
import test from 'node:test'
import pg from 'pg'

const modulePath = name => process.versions.bun ? `../src/${name}.ts` : `../dist/${name}.js`
const { Queue } = await import(modulePath('index'))
const { compactFrame } = await import(modulePath('frames'))
const { byteaArray, unpackBodies } = await import(modulePath('arrays'))
const { FrameCodec } = await import(modulePath('codec'))

test('frame compaction preserves offsets, empty payloads and the high mask bit', () => {
  const bodies = Array.from({length: 64}, (_, i) => Buffer.alloc(i === 1 ? 0 : 4096, i))
  const codec = new FrameCodec()
  const wire = codec.encode(byteaArray(bodies))
  const next = compactFrame(wire, -8n)
  assert.ok(next && next.length < wire.length)
  const decoded = unpackBodies(codec.decodeFrame(next), true)
  assert.equal(decoded.length, 64)
  assert.deepEqual(decoded.slice(0, 3), bodies.slice(0, 3))
  assert.ok(decoded.slice(3).every(b => !b.length))
})

const database = process.env.TAMMARPG_FANOUT_DATABASE
test('three groups drain independently, including a split, retry and stale ACK', { skip: !database }, async () => {
  const db = new pg.Client({database})
  await db.connect()
  const queue = new Queue({database})
  const lane = randomBytes(5).readUIntBE(0, 5)
  const groups = ['one', 'two', 'three']
  const events = Array.from({length: 512}, (_, i) => ({
    eventId: randomUUID(), type: 'test', payload: Buffer.from(randomBytes(i ? 192 : 9).toString('base64')),
  }))
  const byId = new Map(events.map(e => [e.eventId, e.payload]))
  const maintained = async () => {
    for (let i = 0; i < 50; i++) if (!(await queue.maintainConsumerEvents())) return
    assert.fail('maintenance did not drain')
  }
  try {
    await db.query('INSERT INTO tammarpg.lane(lane_id) VALUES($1)', [lane])
    for (const group of groups) await queue.createConsumerGroup(lane, group)
    assert.equal(await queue.publishEvents(lane, events), 512)
    const deliveries = await Promise.all(groups.map(g => queue.consumeEvents(lane, g, 512)))
    for (const batch of deliveries) {
      assert.equal(batch.length, 512)
      assert.equal(new Set(batch.map(e => e.eventId)).size, 512)
      for (const event of batch) assert.deepEqual(event.payload, byId.get(event.eventId))
    }
    const receipts = batch => batch.map(e => e.receipt)
    const slow = deliveries[2]
    const failed = slow.find(e => e.eventId === events[0].eventId)
    assert.equal(await queue.ackEvents(lane, 'two', receipts(deliveries[0])), 0)
    assert.ok(await queue.failEvent(lane, 'three', failed.receipt, 'retry'))
    for (const i of [0, 1]) assert.equal(await queue.ackEvents(lane, groups[i], receipts(deliveries[i])), 512)
    assert.equal(await queue.ackEvents(lane, 'three', receipts(slow)), 511)
    const size = async () => (await db.query(
      'SELECT octet_length(f.data) AS bytes FROM tammarpg.shared_frame f JOIN tammarpg.shared_event e ON e.pack_id=f.frame_id WHERE e.event_id=$1',
      [failed.eventId])).rows[0]?.bytes ?? 0
    const before = await size()
    await maintained()
    const after = await size()
    assert.ok(after > 0 && after < before / 2, `${before} -> ${after}`)
    assert.equal(await queue.ackEvent(lane, 'three', failed.receipt), false)
    assert.deepEqual((await queue.deadLetters(lane, 'three'))[0].payload, events[0].payload)
    assert.ok(await queue.redriveEvent(lane, 'three', failed.eventId))
    const retried = await queue.consumeEvent(lane, 'three')
    assert.deepEqual(retried.payload, events[0].payload)
    assert.ok(await queue.ackEvent(lane, 'three', retried.receipt))
    await maintained()
    assert.equal(await size(), 0)
    assert.equal(await queue.publishEvents(lane, events), 0)
  } finally {
    await queue.close()
    await db.end()
  }
})

test('workers skip locked frames and recover a rolled back claim without crossing a quota', { skip: !database }, async () => {
  const db = new pg.Client({ database })
  await db.connect()
  const queue = new Queue({ database, statement_timeout: 3000 })
  const lane = randomBytes(5).readUIntBE(0, 5)
  const events = Array.from({ length: 512 }, (_, i) => ({
    eventId: randomUUID(), type: 'test', payload: Buffer.alloc(256, i),
  }))
  try {
    await db.query('INSERT INTO tammarpg.lane(lane_id) VALUES($1)', [lane])
    await queue.createConsumerGroup(lane, 'shared')
    await queue.createConsumerGroup(lane, 'limited', { capacity: 32, windowSeconds: 60 })
    assert.equal(await queue.publishEvents(lane, events), 512)
    await db.query('BEGIN')
    const locked = await db.query("SELECT member_ids,receipt FROM tammarpg.consume_event_frames($1,'shared',250)", [lane])
    assert.equal(locked.rowCount, 3)
    const claimed = await queue.consumeEvents(lane, 'shared', 512)
    assert.equal(claimed.length, 320)
    await db.query('ROLLBACK')
    const recovered = await queue.consumeEvents(lane, 'shared', 512)
    assert.deepEqual(new Set(recovered.map(e => e.eventId)), new Set(locked.rows.flatMap(r => r.member_ids)))
    const all = claimed.concat(recovered)
    assert.deepEqual(new Set(all.map(e => e.eventId)), new Set(events.map(e => e.eventId)))
    assert.equal(await queue.ackEvent(lane, 'shared', locked.rows[0].receipt), false)
    assert.equal(await queue.ackEvents(lane, 'shared', all.map(e => e.receipt)), 512)
    const limited = await queue.consumeEvents(lane, 'limited', 512)
    assert.equal(limited.length, 32)
    assert.equal(await queue.ackEvents(lane, 'limited', limited.map(e => e.receipt)), 32)
  } finally {
    await db.end()
    await queue.close()
  }
})
