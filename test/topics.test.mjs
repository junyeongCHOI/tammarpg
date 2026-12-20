import assert from 'node:assert/strict'
import { randomBytes, randomUUID } from 'node:crypto'
import test from 'node:test'
import pg from 'pg'

const modulePath = name => process.versions.bun ? `../src/${name}.ts` : `../dist/${name}.js`
const { Queue, runEventWorkers } = await import(modulePath('index'))
const { requiredConsumers } = await import(modulePath('events'))
const { topicPath } = await import(modulePath('topics'))
const { AutoBatcher } = await import(modulePath('auto-batch'))

test('required consumer sets are canonical and shared by value', () => {
  const a = requiredConsumers(['c', 'b', 'c'])
  assert.equal(a.key, 'b\nc')
  assert.equal(requiredConsumers(['b', 'c']), a)
  assert.equal(requiredConsumers([]), undefined)
  assert.equal(requiredConsumers(undefined), undefined)
  const names = ['x']
  const first = requiredConsumers(names)
  names[0] = 'y'
  assert.notEqual(requiredConsumers(names), first)
  assert.throws(() => requiredConsumers([' x']), TypeError)
  assert.throws(() => requiredConsumers(Array.from({length: 65}, (_, i) => 'n' + i)), RangeError)
})

test('topic paths match the SQL character set', () => {
  // U+00A0 is not a space under the C collation; U+0085 is a C1 control.
  for (const ok of ['a', 'a:b:c', 'orders:한국:paid', 'x.y-z_1', 'a\u00a0b']) assert.equal(topicPath(ok), ok)
  for (const bad of ['', ':a', 'a:', 'a::b', 'a b', 'a*', 'a\tb', 'a\u0085b', 'a\u009f', 'x'.repeat(1025)]) {
    assert.throws(() => topicPath(bad), TypeError)
  }
  assert.equal(topicPath('', true), '')
})

test('the batcher keeps required sets apart without slowing plain events', async () => {
  const sent = []
  const batcher = new AutoBatcher({maxWaitMs: 1}, async b => { sent.push(b); return b.ids.map(() => true) })
  const r = requiredConsumers(['audit'])
  await Promise.all([
    batcher.push('event', 1, randomUUID(), Buffer.from('a'), null, null, 't'),
    batcher.push('event', 1, randomUUID(), Buffer.from('b'), null, null, 't', r),
    batcher.push('event', 1, randomUUID(), Buffer.from('c'), null, null, 't'),
    batcher.push('event', 1, randomUUID(), Buffer.from('d'), null, null, 't', requiredConsumers(['audit'])),
  ])
  await batcher.close()
  assert.equal(sent.length, 2)
  assert.deepEqual(sent.map(b => b.ids.length + '/' + (b.required?.key ?? '')).sort(), ['2/', '2/audit'])
})

const database = process.env.TAMMARPG_TOPICS_DATABASE
const tag = () => randomBytes(4).toString('hex')

for (const compression of [false, 'pack']) {
  test(`required consumers keep events until they register (compression ${compression})`, { skip: !database }, async () => {
    const db = new pg.Client({database})
    await db.connect()
    const queue = new Queue({database, compression})
    const lane = randomBytes(5).readUIntBE(0, 5)
    const [b, c] = ['b' + tag(), 'c' + tag()]
    try {
      await db.query('INSERT INTO tammarpg.lane(lane_id) VALUES($1)', [lane])
      await queue.createConsumerGroup(lane, b, {filters: ['job.*']})
      const required = [b, c]
      const single = {eventId: randomUUID(), type: 'job.a', payload: Buffer.from('single'), required}
      const batch = Array.from({length: 100}, (_, i) => ({
        eventId: randomUUID(), type: i % 3 ? 'job.a' : 'other.x', payload: Buffer.from('p' + i), required,
      }))
      assert.equal(await queue.publishEvent(lane, single), true)
      assert.equal(await queue.publishEvents(lane, batch), 100)
      // Concurrent single publications go through the batcher and its frames.
      const burst = Array.from({length: 128}, (_, i) => ({
        eventId: randomUUID(), type: 'job.a', payload: Buffer.alloc(512, i), required: [c, b],
      }))
      assert.ok((await Promise.all(burst.map(e => queue.publishEvent(lane, e)))).every(Boolean))
      await assert.rejects(queue.publishEvents(lane, [
        {eventId: randomUUID(), type: 'job.a', payload: Buffer.from('x'), required: [b]},
        {eventId: randomUUID(), type: 'job.a', payload: Buffer.from('y')},
      ]), /same required consumers/)
      assert.deepEqual(await queue.consumeEvents(lane, c, 10), [])
      await assert.rejects(queue.resumeConsumerGroup(lane, c), {code: '55000'})

      const drain = async group => {
        const seen = new Map()
        for (let batch; (batch = await queue.consumeEvents(lane, group, 1000)).length;) {
          for (const e of batch) seen.set(e.eventId, e.payload)
          await queue.ackEvents(lane, group, batch.map(e => e.receipt))
        }
        return seen
      }
      assert.equal((await drain(b)).size, 229)
      for (let i = 0; i < 50 && await queue.maintainConsumerEvents(); i++);

      await queue.createConsumerGroup(lane, c, {filters: []})
      const late = await drain(c)
      assert.equal(late.size, 229)
      assert.deepEqual(late.get(single.eventId), Buffer.from('single'))
      assert.deepEqual(late.get(burst[7].eventId), Buffer.alloc(512, 7))
      for (let i = 0; i < 50 && await queue.maintainConsumerEvents(); i++);
      const {rows: [{open}]} = await db.query(
        'SELECT count(*)::int AS open FROM tammarpg.shared_event WHERE lane_id=$1 AND payload IS NOT NULL', [lane])
      assert.equal(open, 0)
    } finally {
      await queue.close()
      await db.end()
    }
  })
}

test('subscriptions, limits, holds, weights and drops follow topic prefixes', { skip: !database }, async () => {
  const queue = new Queue({database})
  const root = 't' + tag()
  const [sink, paid] = ['sink' + tag(), 'paid' + tag()]
  try {
    const kr = await queue.topic(`${root}:kr:paid`)
    assert.equal(await queue.topic(`${root}:kr:paid`), kr)
    const [us, refund] = await Promise.all([queue.topic(`${root}:us:paid`), queue.topic(`${root}:kr:refund`)])
    assert.equal(await queue.createSubscription(sink, [`${root}:**`]), 3)
    assert.equal(await queue.createSubscription(paid, [`${root}:*:paid`], {maxRetries: 2}), 2)
    assert.equal(await queue.createSubscription(paid, [`${root}:*:paid`], {maxRetries: 2}), 0)
    await assert.rejects(queue.createSubscription(paid, [`${root}:**`]), /another definition/)
    const jp = await queue.topic(`${root}:jp:paid`)
    assert.deepEqual((await queue.topicLanes(root)).map(t => t.path),
      ['jp:paid', 'kr:paid', 'kr:refund', 'us:paid'].map(p => `${root}:${p}`))
    assert.deepEqual((await queue.topicLanes(root, {after: `${root}:kr:paid`, limit: 1})).map(t => t.lane), [refund])

    await queue.setTopicLimit(root, 5, 60)
    await queue.setTopicLimit(`${root}:kr`, 2, 60)
    const publish = lane => queue.publishEvents(lane, Array.from({length: 10}, () =>
      ({eventId: randomUUID(), type: 'e', payload: Buffer.from('x')})))
    for (const lane of [kr, us, jp]) assert.equal(await publish(lane), 10)
    assert.equal((await queue.consumeEvents(kr, sink, 10)).length, 2)
    assert.equal((await queue.consumeEvents(us, sink, 10)).length, 3)
    assert.equal((await queue.consumeEvents(jp, sink, 10)).length, 0)
    await queue.clearTopicLimit(root)
    await queue.clearTopicLimit(`${root}:kr`)

    await queue.pauseConsumerGroup(us, paid)
    await queue.pauseTopic(root, paid)
    const later = await queue.topic(`${root}:cn:paid`)
    assert.equal(await publish(later), 10)
    assert.deepEqual(await queue.consumeEvents(later, paid, 10), [])
    assert.equal((await queue.consumeEvents(later, sink, 10)).length, 10)
    await queue.resumeTopic(root, paid)
    assert.equal((await queue.consumeEvents(later, paid, 10)).length, 10)
    assert.deepEqual(await queue.consumeEvents(us, paid, 10), [])
    await queue.resumeConsumerGroup(us, paid)
    assert.equal((await queue.consumeEvents(us, paid, 1)).length, 1)

    await queue.setTopicWeight(`${root}:kr`, 4)
    const page = await queue.readyEventLanes(sink, {limit: 1000})
    const at = page.lanes.indexOf(kr)
    assert.ok(at >= 0 && page.weights?.[at] === 4)
    await queue.setTopicWeight(`${root}:kr`, null)

    assert.equal(await queue.dropTopicEvents(root, {group: sink, batchSize: 3}), 8 + 7 + 10)
    assert.equal(await queue.dropTopicEvents(root, {types: ['e']}), 10 + 9 + 10)
    assert.equal(await queue.dropEvents(kr), 0)
    await queue.dropConsumerGroup(kr, sink)
    // Claims on the dropped group report an unknown group.
    await assert.rejects(queue.consumeEvents(kr, sink, 10), {code: 'P0002'})
    assert.ok(await queue.dropSubscription(sink))
    assert.ok(!(await queue.dropSubscription(sink)))
  } finally {
    await queue.close()
  }
})

test('discovery skips another name\'s backlog, and a subtree hold outlasts an ancestor resume', { skip: !database }, async () => {
  const queue = new Queue({database})
  const root = 't' + tag()
  const [busy, late] = ['busy' + tag(), 'late' + tag()]
  try {
    await queue.createSubscription(busy, [`${root}:**`], {filters: ['a.*']})
    // An unregistered required consumer gets a group on each topic right after this subscription's.
    const lanes = []
    for (let i = 0; i < 300; i++) {
      const lane = await queue.topic(`${root}:${i % 2 ? 'kr' : 'us'}:t${i}`)
      lanes.push(lane)
      await queue.publishEvent(lane, {eventId: randomUUID(), type: 'z', payload: Buffer.alloc(1), required: [late]})
    }
    const active = [lanes[7], lanes[150], lanes[299]]
    for (const lane of active) await queue.publishEvent(lane, {eventId: randomUUID(), type: 'a.e', payload: Buffer.alloc(1)})
    // One page of 128 finds every ready lane among 300 interleaved backlogs.
    const page = await queue.readyEventLanes(busy, {limit: 128})
    assert.deepEqual(new Set(page.lanes), new Set(active))
    assert.equal(page.next, null)

    await queue.pauseTopic(`${root}:kr`, busy)
    await queue.pauseTopic(root)
    await queue.resumeTopic(root)
    assert.deepEqual(new Set((await queue.readyEventLanes(busy)).lanes), new Set([lanes[150]]))
    assert.deepEqual((await queue.readyEventLanes(late)).lanes, [])
    await queue.resumeTopic(`${root}:kr`, busy)
    assert.deepEqual(new Set((await queue.readyEventLanes(busy)).lanes), new Set(active))
  } finally {
    await queue.close()
  }
})

test('weighted lanes take proportionally longer worker turns', { skip: !database }, async () => {
  const db = new pg.Client({database})
  await db.connect()
  const queue = new Queue({database})
  const group = 'w' + tag()
  const [heavy, light] = [randomBytes(5).readUIntBE(0, 5), randomBytes(5).readUIntBE(0, 5)]
  try {
    await db.query('INSERT INTO tammarpg.lane(lane_id) VALUES($1),($2)', [heavy, light])
    for (const lane of [heavy, light]) {
      await queue.createConsumerGroup(lane, group)
      await queue.publishEvents(lane, Array.from({length: 400}, () => ({eventId: randomUUID(), type: 'e', payload: Buffer.alloc(8)})))
    }
    await queue.setLaneWeight(heavy, 3)
    const order = []
    const stop = new AbortController()
    await runEventWorkers(queue, group, (_, lane) => {
      order.push(lane)
      if (order.length === 320) stop.abort()
    }, {max: 1, burst: 1, limit: 20, signal: stop.signal})
    const counts = count => order.filter(lane => lane === count).length
    assert.ok(counts(heavy) >= 2.5 * counts(light), `${counts(heavy)} vs ${counts(light)}`)
  } finally {
    await queue.close()
    await db.end()
  }
})

test('the server caps required sets, and a drop finishes while publishers still name the group', { skip: !database }, async () => {
  const db = new pg.Client({database})
  await db.connect()
  const queue = new Queue({database, autoBatch: false})
  const lane = randomBytes(5).readUIntBE(0, 5)
  const names = Array.from({length: 65}, (_, i) => `n${i}`)
  try {
    await db.query('INSERT INTO tammarpg.lane(lane_id) VALUES($1)', [lane])
    for (const name of names) await queue.createConsumerGroup(lane, name)
    // Every name exists, so only the explicit cap rejects the 65th.
    await assert.rejects(db.query("SELECT tammarpg.publish_event($1,$2,'e','\\x00'::bytea,NULL,NULL,$3)",
      [lane, randomUUID(), names]), {code: '22023'})
    await assert.rejects(db.query("SELECT tammarpg.publish_events($1,ARRAY[$2::uuid],ARRAY['e'],ARRAY['\\x00'::bytea],NULL,NULL,$3)",
      [lane, randomUUID(), names]), {code: '22023'})

    let publishing = true
    const publisher = (async () => {
      while (publishing) {
        await queue.publishEvent(lane, {eventId: randomUUID(), type: 'e', payload: Buffer.alloc(8), required: ['n0']})
      }
    })()
    await new Promise(resolve => setTimeout(resolve, 50))
    const started = performance.now()
    await queue.dropConsumerGroup(lane, 'n0', 100)
    assert.ok(performance.now() - started < 5000)
    publishing = false
    await publisher
    // A publisher that names it again reserves a provisional group.
    const {rows: [row]} = await db.query(
      'SELECT provisional FROM tammarpg.consumer_group WHERE lane_id=$1 AND group_name=$2', [lane, 'n0'])
    assert.equal(row?.provisional, true)
  } finally {
    await queue.close()
    await db.end()
  }
})
