import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import test from 'node:test'
import pg from 'pg'

const { Queue } = await import(process.versions.bun ? '../src/queue.ts' : '../dist/queue.js')
const { BufferedLane } = await import(process.versions.bun ? '../src/buffered.ts' : '../dist/buffered.js')

test('direct and bulk writes share capacity, snapshot data, and drain on close', async () => {
  const original = pg.Pool.prototype.query
  const pending = []
  pg.Pool.prototype.query = config => new Promise((resolve, reject) => pending.push({ config, resolve, reject }))
  const queue = new Queue({ autoBatch: false, compression: false, maxPending: 3, maxPendingBytes: 300 })
  const event = (payload) => ({ eventId: randomUUID(), type: 'test', payload })
  try {
    const body = Buffer.alloc(40, 1)
    const single = queue.publishEvent(1, event(body))
    body.fill(3)
    const batch = queue.publishEvents(1, [event(body), event(body)])
    await assert.rejects(queue.publishEvent(1, event(Buffer.alloc(0))), /capacity/)
    await assert.rejects(queue.sendAtBatch(1, [randomUUID()], [Buffer.alloc(300)], new Date()), /capacity/)
    assert.equal(pending.length, 2)
    assert.equal(pending[0].config.values[3][0], 1)

    pending[0].reject(new Error('write failed'))
    await assert.rejects(single, /write failed/)
    await assert.rejects(queue.publishEvent(1, event(Buffer.alloc(200))), /capacity/)
    const replacement = queue.publishEvent(1, event(body))
    assert.equal(pending.length, 3)

    let closed = false
    const closing = queue.close().then(() => { closed = true })
    await assert.rejects(queue.publishEvent(1, event(body)), /closed/)
    assert.equal(closed, false)
    pending[1].resolve({ rows: [[2]] })
    pending[2].resolve({ rows: [[true]] })
    assert.deepEqual(await Promise.all([batch, replacement]), [2, true])
    await closing
  } finally {
    pg.Pool.prototype.query = original
  }
})

test('automatic and explicit buffers count together and an unused lane closes with its parent', async () => {
  const original = pg.Pool.prototype.query
  const originalFlush = BufferedLane.prototype.flush
  const sent = []
  let flushes = 0
  BufferedLane.prototype.flush = function () { flushes++; return originalFlush.call(this) }
  pg.Pool.prototype.query = async config => {
    sent.push(config.name)
    return { rows: [[config.name === 'tammarpg_enqueue_buffered' ? [1] : [true]]] }
  }
  const queue = new Queue({ autoBatch: { maxWaitMs: 1000 }, compression: false, maxPending: 2 })
  try {
    const idle = queue.buffered(1)
    for (let i = 1; i <= 1000; i++) queue.buffered(i)
    const buffered = queue.buffered(2, { maxWaitMs: 1000 })
    const accepted = [
      queue.publishEvent(1, { eventId: randomUUID(), type: 'test', payload: Buffer.from('x') }),
      buffered.enqueue(randomUUID(), Buffer.from('y')),
    ]
    await assert.rejects(queue.enqueue(1, randomUUID(), 'z'), /capacity/)
    await queue.flush()
    assert.deepEqual(await Promise.all(accepted), [true, true])
    assert.deepEqual(sent.sort(), ['tammarpg_enqueue_buffered', 'tammarpg_publish_events_mask'])
    assert.equal(flushes, 1)
    await queue.close()
    await assert.rejects(idle.enqueue(randomUUID(), Buffer.alloc(0)), /closed/)
    await assert.rejects(idle.process(() => {}), /closed/)
  } finally {
    pg.Pool.prototype.query = original
    BufferedLane.prototype.flush = originalFlush
  }
})

test('one homogeneous bulk call sends 512 events in one compressed request', async () => {
  const original = pg.Pool.prototype.query
  const sent = []
  pg.Pool.prototype.query = async config => {
    sent.push(config.name)
    return { rows: [[[true]]] }
  }
  const queue = new Queue()
  try {
    const payload = Buffer.alloc(256, 7)
    const events = Array.from({ length: 512 }, () => ({ eventId: randomUUID(), type: 'test', payload }))
    assert.equal(await queue.publishEvents(1, events), 512)
    assert.deepEqual(sent, ['tammarpg_publish_frames'])
    await queue.close()
  } finally {
    pg.Pool.prototype.query = original
  }
})

test('exported block and frame bodies do not pin a large sibling', async () => {
  const { byteaArray, decodeBlock, decodeScheduledBlock, unpackBodies } =
    await import(process.versions.bun ? '../src/arrays.ts' : '../dist/arrays.js')
  const bytes = byteaArray([Buffer.from('ok'), Buffer.alloc(1024 * 1024)])
  const args = ['block', 0, 'receipt', 2, bytes, null, new Date()]
  const bodies = [
    decodeBlock(...args).body(0),
    decodeScheduledBlock(false, ...args, new Date(), 0).body(0),
    unpackBodies(bytes, true, 2)[0],
  ]
  for (const body of bodies) {
    assert.equal(body.toString(), 'ok')
    assert.notEqual(body.buffer, bytes.buffer)
    assert.ok(body.buffer.byteLength < bytes.length)
  }
})
