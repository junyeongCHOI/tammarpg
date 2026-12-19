import assert from 'node:assert/strict'
import { createHash, randomUUID } from 'node:crypto'
import test from 'node:test'

const modulePath = name => process.versions.bun ? `../src/${name}.ts` : `../dist/${name}.js`
const { bodyDigests, byteaArray, readId, unpackBodies, uuidArray } = await import(modulePath('arrays'))
const { hashBatch } = await import('#sha256')
const { AutoBatcher } = await import(modulePath('auto-batch'))
const { PayloadCodec } = await import(modulePath('codec'))
const { eventBatch, frameReceiptStarts, expandFrameReceiptStarts } = await import(modulePath('events'))
const { EventFrames } = await import(modulePath('frames'))
const { uuidv7 } = await import(modulePath('ids'))

test('buffered IDs round-trip without retaining a mutable view', () => {
  const ids = ['00000000-0000-0000-0000-000000000000', 'abcdef01-2345-6789-abcd-ef0123456789']
  const bytes = uuidArray(ids.map(id => id.toUpperCase()))
  const result = ids.map((_, i) => readId(bytes, 24 + i * 20))
  bytes.fill(0xff)
  assert.equal(readId(bytes), 'ffffffff-ffff-ffff-ffff-ffffffffffff')
  assert.deepEqual(result, ids)
  assert.throws(() => readId(bytes, bytes.length - 15))
  assert.throws(() => uuidArray(['Ā' + ids[0].slice(1)]))
})

test('each digest covers the original bytes regardless of frame boundaries', () => {
  const bodies = [Buffer.alloc(0), Buffer.from([0, 128, 255]), Buffer.alloc(16384, 7)]
  const grouped = [byteaArray(bodies.slice(0, 2)), byteaArray(bodies.slice(2))]
  const result = bodyDigests(grouped, 3, Buffer.alloc(512, 0xff))
  assert.deepEqual(result, bodyDigests([byteaArray(bodies)], 3))
  assert.deepEqual(unpackBodies(result), bodies.map(body => createHash('sha256').update(body).digest()))
  assert.throws(() => bodyDigests([grouped[0].subarray(0, -1)], 2))
  assert.throws(() => bodyDigests(grouped, 4))
})

test('native hashing rejects malformed or overlapping buffers without losing the next batch', { skip: !hashBatch }, () => {
  const input = byteaArray([Buffer.from('ok')]).subarray(20)
  const output = Buffer.alloc(36)
  assert.throws(() => hashBatch(input.subarray(1), output), RangeError)
  assert.throws(() => hashBatch(input, output.subarray(1)), RangeError)
  input.copy(output)
  assert.throws(() => hashBatch(output.subarray(0, input.length), output), RangeError)
  hashBatch(input, output)
  assert.equal(output.readUInt32BE(), 32)
  assert.deepEqual(output.subarray(4), createHash('sha256').update('ok').digest())
})

test('automatic publishing snapshots payloads and splits duplicate UUIDs', async () => {
  const batches = []
  const auto = new AutoBatcher({ maxWaitMs: 1000 }, async batch => {
    batches.push(unpackBodies(batch.bodies))
    return [batches.length === 1]
  })
  const id = '12345678-1234-4234-8234-abcdefabcdef'
  const payload = Buffer.from([1])
  const a = auto.push('event', 1, id, payload, null, null, 'x')
  payload[0] = 2
  const b = auto.push('event', 1, id.toUpperCase(), payload, null, null, 'x')
  await auto.close()
  assert.deepEqual(await Promise.all([a, b]), [true, false])
  assert.deepEqual(batches, [[Buffer.from([1])], [Buffer.from([2])]])
})

test('only complete, ordered and distinct receipt groups can be compacted', () => {
  const starts = ['00000000-0000-8000-8000-000000000001', '00000000-0000-8000-8000-000000001001']
  const all = expandFrameReceiptStarts(starts)
  assert.deepEqual(frameReceiptStarts(all.slice(0, 64)), starts.slice(0, 1))
  assert.deepEqual(frameReceiptStarts(all), starts)
  assert.equal(frameReceiptStarts(all.slice(1)), undefined)
  assert.equal(frameReceiptStarts(all.concat(all)), undefined)
  all[10] = all[11]
  assert.equal(frameReceiptStarts(all), undefined)
})

test('overlapping SQL calls keep their digests and compressed bytes until the reply', async () => {
  const frames = new EventFrames(new PayloadCodec(), {})
  const gate = Promise.withResolvers()
  const publish = (value, submit) => {
    const events = Array.from({ length: 128 }, () => ({
      eventId: randomUUID(), type: 'type', payload: Buffer.alloc(256, value),
    }))
    const batch = eventBatch(1, events, null)
    return frames.publish(batch, uuidArray(batch.ids), true, submit)
  }
  await publish(1, async () => [true])
  let waiting = false
  const pending = publish(2, async (name, _, args) => {
    assert.equal(name, 'tammarpg_publish_frames')
    const data = args.slice(3, 5)
    const before = data.map(body => Buffer.from(body))
    waiting = true
    await gate.promise
    assert.deepEqual(data, before)
    return [false]
  })
  assert.ok(waiting)
  assert.equal(await publish(3, async () => [true]), true)
  gate.resolve()
  assert.equal(await pending, false)
})

test('invalid event types are rejected inside a homogeneous run', () => {
  const event = { eventId: randomUUID(), type: 'ok', payload: Buffer.alloc(1) }
  assert.throws(() => eventBatch(1, [event, event, { ...event, type: 'a..b' }], null))
})

test('uuidv7 returns time-ordered version-7 IDs', async () => {
  const first = uuidv7()
  await new Promise(resolve => setTimeout(resolve, 2))
  const second = uuidv7()
  assert.match(first, /^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/)
  assert.ok(first.slice(0, 13) < second.slice(0, 13))
  assert.ok(Math.abs(parseInt(first.slice(0, 8) + first.slice(9, 13), 16) - Date.now()) < 1000)
})
