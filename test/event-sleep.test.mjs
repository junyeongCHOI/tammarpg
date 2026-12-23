import assert from 'node:assert/strict'
import { randomBytes } from 'node:crypto'
import { readFileSync } from 'node:fs'
import test, { after, before } from 'node:test'
import { setTimeout as delay } from 'node:timers/promises'
import pg from 'pg'
import { target } from '../scripts/install-events.mjs'

// Any database whose user may create databases; the tests build and drop their own.
const admin = process.env.TAMMARPG_EVENT_QUEUE_DATABASE
const skip = !admin
const moduleUrl = name => new URL(process.versions.bun ? `../src/${name}.ts` : `../dist/${name}.js`, import.meta.url).href
const { Queue, runEventWorkers, uuidv7 } = await import(moduleUrl('index'))
const { EventQueue } = await import(moduleUrl('event-queue'))

const database = `tammarpg_sleep_${randomBytes(6).toString('hex')}`
let root, db, queue, lanes = 0
const query = async (text, values) => (await db.query(text, values)).rows
const one = async (text, values) => Object.values((await query(text, values))[0])[0]

before(async () => {
  if (skip) return
  root = new pg.Client({ database: admin })
  await root.connect()
  await root.query(`CREATE DATABASE ${database}`)
  db = new pg.Pool({ database, max: 6 })
  await query(`BEGIN;${readFileSync(target, 'utf8')};COMMIT`)
  queue = new Queue({ database })
})
after(async () => {
  if (skip) return
  await queue.close()
  await db.end()
  // Closed sessions take a moment to exit, and FORCE would raise an error in their clients.
  for (let i = 0; i < 100; i++) {
    const { rows } = await root.query('SELECT FROM pg_stat_activity WHERE datname=$1', [database])
    if (!rows.length) break
    await delay(20)
  }
  await root.query(`DROP DATABASE ${database} WITH (FORCE)`)
  await root.end()
})

async function lane(group, options) {
  await query('INSERT INTO tammarpg.lane(lane_id) VALUES($1)', [++lanes])
  await queue.createConsumerGroup(lanes, group, options)
  return lanes
}
const event = more => ({ eventId: uuidv7(), type: 't.x', payload: Buffer.from('body'), ...more })
async function publish(id, more) {
  const e = event(more)
  assert.equal(await queue.publishEvents(id, [e]), 1)
  return e.eventId
}
async function until(check, message, ms = 5000) {
  for (const end = performance.now() + ms; !await check();) {
    assert.ok(performance.now() < end, message)
    await delay(5)
  }
}

test('cancels an event that waits, and only then', { skip }, async () => {
  const id = await lane('work', { maxRetries: 1, retryDelayMs: 60000 })
  await queue.createConsumerGroup(id, 'other')
  const direct = new EventQueue({ unsafe: query })
  const first = await publish(id)
  assert.equal(await queue.cancelEvent(id, first, 'work'), 'cancelled')
  assert.equal(await queue.cancelEvent(id, first, 'work'), 'not_waiting')
  assert.equal((await queue.consumeEvents(id, 'work', 10)).length, 0)
  assert.equal((await queue.consumeEvents(id, 'other', 10)).length, 1)
  assert.equal(await direct.cancelEvent(id, first), 'processing')

  // One busy group keeps the others too.
  const second = await publish(id)
  const [taken] = await queue.consumeEvents(id, 'work', 1)
  assert.equal(taken.eventId, second)
  assert.equal(await queue.cancelEvent(id, second), 'processing')
  assert.equal(await queue.cancelEvent(id, second, 'work'), 'processing')
  // A failed attempt waits for its retry.
  await queue.failEvent(id, 'work', taken.receipt, 'boom')
  assert.equal(await direct.cancelEvent(id, second), 'cancelled')
  assert.equal(await one(`SELECT count(*)::integer FROM tammarpg.consumer_delivery WHERE event_id=$1 AND state<>'discarded'`, [second]), 0)
  assert.equal(await queue.publishEvents(id, [event({ eventId: second })]), 0)

  const later = await publish(id, { scheduledAt: new Date(Date.now() + 3600e3) })
  assert.equal(await queue.cancelEvent(id, later), 'cancelled')
  assert.equal(await queue.cancelEvent(id, uuidv7()), 'not_waiting')
  await assert.rejects(queue.cancelEvent(id, later, 'nobody'), { code: '22023' })
  await assert.rejects(async () => queue.cancelEvent(id, 'nope'))
  await direct.maintain()
  assert.equal(await one('SELECT closed_at IS NOT NULL FROM tammarpg.shared_event WHERE event_id=$1', [later]), true)
})

test('cancels one member of a pack or frame', { skip }, async () => {
  const id = await lane('work')
  for (const payload of [() => randomBytes(8), () => Buffer.alloc(200, 'x')]) {
    const events = Array.from({ length: 64 }, () => event({ payload: payload() }))
    assert.equal(await queue.publishEvents(id, events), 64)
    assert.equal(await queue.cancelEvent(id, events[7].eventId), 'cancelled')
    const got = await queue.consumeEvents(id, 'work', 100)
    assert.deepEqual(got.map(e => e.eventId).sort(), events.filter((_, i) => i !== 7).map(e => e.eventId).sort())
    assert.equal(await queue.cancelEvent(id, events[0].eventId), 'processing')
    assert.equal(await queue.ackEvents(id, 'work', got.map(e => e.receipt)), 63)
  }
})

test('an event is either cancelled or delivered', { skip }, async () => {
  const id = await lane('work')
  await queue.createConsumerGroup(id, 'other')
  const delivered = new Set(), cancelled = new Set()
  const ids = []
  for (let round = 0; round < 20; round++) {
    const events = Array.from({ length: 20 }, (_, i) => event({ type: round % 2 ? 't.x' : `t.x${i}` }))
    await queue.publishEvents(id, events)
    ids.push(...events.map(e => e.eventId))
    await Promise.all([
      ...['work', 'other', 'work', 'other'].map(async group => {
        for (let i = 0; i < 6; i++) for (const e of await queue.consumeEvents(id, group, 3)) delivered.add(e.eventId)
      }),
      ...events.map(async e => { if (await queue.cancelEvent(id, e.eventId) === 'cancelled') cancelled.add(e.eventId) }),
    ])
  }
  for (const group of ['work', 'other']) {
    for (let got; (got = await queue.consumeEvents(id, group, 100)).length;) for (const e of got) delivered.add(e.eventId)
  }
  assert.ok(cancelled.size && delivered.size, `${cancelled.size} cancelled, ${delivered.size} delivered`)
  for (const e of ids) assert.ok(cancelled.has(e) !== delivered.has(e))
})

test('retries without a limit', { skip }, async () => {
  const policy = { maxRetries: null, retryDelayMs: 0, retryMaxMs: 0 }
  const id = await lane('work', policy)
  await queue.createConsumerGroup(id, 'work', policy)
  await assert.rejects(queue.createConsumerGroup(id, 'work', { ...policy, maxRetries: 100 }), { code: '22023' })
  await assert.rejects(query(`SELECT tammarpg.create_consumer_group($1,'x',p_max_retries=>2147483647)`, [id]), { code: '22023' })
  await publish(id)
  for (let attempt = 1; attempt <= 150; attempt++) {
    const [e] = await queue.consumeEvents(id, 'work', 1)
    assert.equal(e.attempt, attempt)
    assert.ok(await queue.failEvent(id, 'work', e.receipt, 'again'))
  }
  // The counter stops at its maximum instead of overflowing.
  await query(`UPDATE tammarpg.consumer_delivery SET attempt=2147483646 WHERE state='ready'
    AND group_id=(SELECT group_id FROM tammarpg.consumer_group WHERE lane_id=$1)`, [id])
  for (let i = 0; i < 3; i++) {
    const [e] = await queue.consumeEvents(id, 'work', 1)
    assert.equal(e.attempt, 2147483647)
    await queue.failEvent(id, 'work', e.receipt, 'again')
  }
  assert.equal(await queue.createSubscription('endless', ['endless:**'], policy), 0)
  assert.equal(await one(`SELECT max_retries FROM tammarpg.subscription WHERE group_name='endless'`), 2147483647)
})

// Runs a sleeping worker with sessions of its own, which must stay untouched while it sleeps.
async function worker(group, options, run) {
  const name = `sleep-${randomBytes(4).toString('hex')}`
  const source = new Queue({ database, application_name: name, max: 4, idleTimeoutMillis: 0 })
  const stop = new AbortController()
  const seen = []
  const done = runEventWorkers(source, group, e => {
    seen.push({ id: e.eventId, at: Date.now(), attempt: e.attempt })
  }, { idleMs: 10, sleep: true, signal: stop.signal, max: 4, ...options })
  done.catch(() => {})
  const sessions = () => query(`SELECT pid,state_change::text FROM pg_stat_activity WHERE application_name=$1 ORDER BY pid`, [name])
  const asleep = async () => {
    await until(() => one('SELECT count(*)::integer FROM tammarpg.event_sleeper WHERE group_name=$1', [group]), 'never slept')
    // Its check for open transactions may still be running.
    let last
    await until(async () => {
      const now = JSON.stringify(await sessions())
      const same = now === last
      last = now
      await delay(60)
      return same
    }, 'never settled')
  }
  const silent = async ms => {
    const before = await sessions()
    assert.ok(before.length)
    await delay(ms)
    assert.deepEqual(await sessions(), before)
  }
  try {
    await run({ seen, asleep, silent, name, handled: (id, ms) => until(() => seen.some(e => e.id === id), `${id} not handled`, ms) })
  } finally {
    stop.abort()
    await done.finally(() => source.close())
  }
  assert.equal(await one('SELECT count(*)::integer FROM tammarpg.event_sleeper WHERE group_name=$1', [group]), 0)
}

test('an idle worker sends no queries until an event is published', { skip }, async () => {
  const id = await lane('quiet')
  await worker('quiet', {}, async ({ seen, asleep, silent, handled }) => {
    await asleep()
    await silent(700)
    for (const batch of [1, 8, 64]) {
      const events = Array.from({ length: batch }, () => event())
      const start = Date.now()
      await queue.publishEvents(id, events)
      await handled(events.at(-1).eventId)
      assert.ok(seen.at(-1).at - start < 1000)
      await asleep()
    }
    const mixed = Array.from({ length: 5 }, (_, i) => event({ type: `t.${i}` }))
    await queue.publishEvents(id, mixed)
    await handled(mixed[0].eventId)
    await asleep()
    const { eventId } = event()
    await query(`SELECT tammarpg.publish_event($1,$2,'t.x','x',p_required=>ARRAY['quiet'])`, [id, eventId])
    await handled(eventId)
    await asleep()
    await silent(300)
  })
  assert.equal(await one('SELECT last_value=0 FROM tammarpg.event_sleepers'), true)
})

test('sleeps until the next scheduled time, and wakes for an earlier one', { skip }, async () => {
  const id = await lane('timed')
  const late = await publish(id, { scheduledAt: new Date(Date.now() + 2500) })
  await worker('timed', { scheduled: true }, async ({ seen, asleep, silent, handled }) => {
    await asleep()
    const early = new Date(Date.now() + 1200)
    const next = await publish(id, { scheduledAt: early })
    await delay(300)
    await asleep()
    await silent(300)
    await handled(next)
    assert.ok(seen[0].at - early >= -5 && seen[0].at - early < 500, `${seen[0].at - early} ms late`)
    await handled(late)
    // An immediate event is for the other mode.
    await asleep()
    await publish(id)
    await silent(300)
  })
})

test('sleeps until a retry or the end of a lease', { skip }, async () => {
  const id = await lane('again', { maxRetries: null, retryDelayMs: 600, ackTimeoutMs: 1500 })
  // Taken by another worker. Nothing runs maintenance here.
  const lost = await publish(id)
  const [lease] = await queue.consumeEvents(id, 'again', 1)
  await worker('again', {}, async ({ seen, asleep, silent, handled }) => {
    await asleep()
    await silent(300)
    await handled(lost)
    assert.equal(seen[0].attempt, 2)
    assert.ok(seen[0].at - lease.ackDueAt >= 595 && seen[0].at - lease.ackDueAt < 1000, `${seen[0].at - lease.ackDueAt} ms`)
  })
  const failed = await publish(id)
  const [taken] = await queue.consumeEvents(id, 'again', 1)
  await worker('again', {}, async ({ seen, asleep, handled }) => {
    await asleep()
    // The retry comes before the end of the lease.
    const at = Date.now()
    assert.equal(await queue.failEvent(id, 'again', taken.receipt, 'boom'), true)
    await handled(failed)
    assert.ok(seen[0].at - at >= 595 && seen[0].at - at < 1000, `${seen[0].at - at} ms`)
    assert.ok(seen[0].at < taken.ackDueAt)
  })
})

test('wakes when a policy change or redrive makes work claimable', { skip }, async () => {
  const id = await lane('policy', { maxRetries: 0 })
  await queue.createGroup('shared', null)
  await queue.attachGroup(id, 'shared')
  await worker('policy', {}, async ({ seen, asleep, silent, handled }) => {
    const cases = [
      [() => queue.pauseConsumerGroup(id, 'policy'), () => queue.resumeConsumerGroup(id, 'policy')],
      [() => queue.pauseGroup('shared'), () => queue.resumeGroup('shared')],
      [() => queue.pauseGroup('shared'), () => queue.detachGroup(id, 'shared')],
    ]
    for (const [hold, release] of cases) {
      await hold()
      const held = await publish(id)
      await delay(300)
      await asleep()
      await silent(300)
      assert.ok(!seen.some(e => e.id === held))
      await release()
      await handled(held, 1000)
    }
    // One event per hour, then no limit.
    await queue.setConsumerRate(id, 'policy', 1, 3600)
    const [a, b] = [await publish(id), await publish(id)]
    await delay(500)
    await asleep()
    await silent(300)
    await queue.setConsumerRate(id, 'policy', null)
    await Promise.all([handled(a, 1000), handled(b, 1000)])
  })
  const dead = await publish(id)
  const [taken] = await queue.consumeEvents(id, 'policy', 1)
  await queue.failEvent(id, 'policy', taken.receipt, 'dead')
  await worker('policy', {}, async ({ asleep, handled }) => {
    await asleep()
    assert.equal(await queue.redriveEvent(id, 'policy', dead), true)
    await handled(dead, 1000)
  })
})

test('misses nothing from transactions that overlap falling asleep', { skip }, async () => {
  const id = await lane('overlap')
  await worker('overlap', {}, async ({ asleep, handled }) => {
    const client = await db.connect()
    try {
      const { eventId } = event()
      await client.query('BEGIN')
      await client.query(`SELECT tammarpg.publish_event($1,$2,'t.x','x')`, [id, eventId])
      await delay(700)
      await client.query('COMMIT')
      await handled(eventId, 1000)
      await asleep()
    } finally {
      client.release()
    }
  })
})

test('misses nothing published while falling asleep', { skip }, async () => {
  const id = await lane('falling')
  await worker('falling', {}, async ({ handled }) => {
    for (let i = 0; i < 12; i++) {
      await delay(230 + Math.random() * 60)
      const e = await publish(id)
      await handled(e, 1000)
    }
  })
})

test('survives the loss of its listening session', { skip }, async () => {
  const id = await lane('lost')
  await worker('lost', {}, async ({ asleep, handled, name }) => {
    await asleep()
    assert.equal(await one(`SELECT count(pg_terminate_backend(pid))::integer FROM pg_stat_activity
      WHERE application_name=$1 AND query LIKE '%event_sleep%'`, [name]), 1)
    await delay(400)
    await asleep()
    await handled(await publish(id), 1000)
  })
  // A sleeper left by a dead session is removed without a notification.
  await query(`INSERT INTO tammarpg.event_sleeper VALUES(1,'lost',false,'infinity')`)
  await query('SELECT tammarpg._mark_sleepers()')
  await publish(id)
  assert.equal(await one('SELECT count(*)::integer FROM tammarpg.event_sleeper'), 0)
})

test('one notification serves a burst', { skip }, async () => {
  const id = await lane('burst')
  const listener = await db.connect()
  let notified = 0
  listener.on('notification', () => notified++)
  const channel = await listener.query(`SELECT tammarpg.listen_events('burst')`)
  assert.equal(Object.values(channel.rows[0]).length, 1)
  await listener.query(`SELECT * FROM tammarpg.arm_event_sleep('burst',false)`)
  const { rows: [check] } = await listener.query(`SELECT * FROM tammarpg.check_event_sleep('burst',false)`)
  assert.deepEqual([check.holders, check.wait_ms], [[], null])
  for (let i = 0; i < 50; i++) await publish(id)
  await listener.query('SELECT 1')
  assert.equal(notified, 1)
  listener.release(true)
})

test('closing the queue ends a sleep', { skip }, async () => {
  await lane('closing')
  const source = new Queue({ database })
  const done = runEventWorkers(source, 'closing', () => {}, { idleMs: 10, sleep: true })
  const failed = done.then(() => undefined, error => error)
  await until(() => one(`SELECT count(*)::integer FROM tammarpg.event_sleeper WHERE group_name='closing'`), 'never slept')
  await delay(100)
  await source.close()
  const result = await Promise.race([failed, delay(2000, 'stuck')])
  assert.ok(result instanceof Error, String(result))
  assert.equal(await one(`SELECT count(*)::integer FROM tammarpg.event_sleeper WHERE group_name='closing'`), 0)
})

test('granted roles can cancel, sleep and wake a sleeper', { skip }, async () => {
  const suffix = randomBytes(4).toString('hex')
  const [publisher, consumer] = [`sleep_pub_${suffix}`, `sleep_work_${suffix}`]
  await query(`CREATE ROLE ${publisher} LOGIN; CREATE ROLE ${consumer} LOGIN`)
  try {
    const grants = readFileSync(new URL('../sql/grant.sql', import.meta.url), 'utf8')
      .replace(/^\\.*$/gm, '').replaceAll(':"publisher"', publisher).replaceAll(':"worker"', consumer)
    await query(grants)
    const id = await lane('granted')
    const publish = new Queue({ database, user: publisher })
    const work = new Queue({ database, user: consumer })
    const stop = new AbortController()
    let seen
    const done = runEventWorkers(work, 'granted', e => { seen = e.eventId }, { idleMs: 10, sleep: true, signal: stop.signal })
    done.catch(() => {})
    try {
      await until(() => one(`SELECT count(*)::integer FROM tammarpg.event_sleeper WHERE group_name='granted'`), 'never slept')
      const later = event({ scheduledAt: new Date(Date.now() + 3600e3) })
      await publish.publishEvents(id, [later])
      assert.equal(await publish.cancelEvent(id, later.eventId), 'cancelled')
      await assert.rejects(work.cancelEvent(id, later.eventId), { code: '42501' })
      const now = event()
      await publish.publishEvents(id, [now])
      await until(() => seen === now.eventId, 'not handled', 1000)
    } finally {
      stop.abort()
      await done.finally(() => Promise.all([publish.close(), work.close()]))
    }
  } finally {
    await query(`DROP OWNED BY ${publisher},${consumer}; DROP ROLE ${publisher},${consumer}`)
  }
})
