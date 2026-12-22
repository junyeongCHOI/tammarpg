import assert from 'node:assert/strict'
import { createHash, randomBytes, randomUUID } from 'node:crypto'
import test from 'node:test'
import pg from 'pg'

// Use a dedicated database with sql/install.sql already applied.
const database = process.env.TAMMARPG_EVENT_RETENTION_DATABASE
const modulePath = name => process.versions.bun ? `../src/${name}.ts` : `../dist/${name}.js`
const { byteaArray } = await import(modulePath('arrays'))
const { FrameCodec } = await import(modulePath('codec'))

const first = async (db, sql, values) => (await db.query(sql, values)).rows[0]
const value = async (db, sql, values) => Object.values(await first(db, sql, values))[0]
const count = (db, sql, values) => value(db, sql, values).then(Number)
const connection = () => new pg.Client({ database })

async function lane(db, groups) {
  const id = randomBytes(5).readUIntBE(0, 5)
  await db.query('INSERT INTO tammarpg.lane(lane_id) VALUES($1)', [id])
  for (const [name, required = false, retries = 0] of groups) {
    await db.query('SELECT tammarpg.create_consumer_group($1,$2,p_required=>$3,p_max_retries=>$4)',
      [id, name, required, retries])
  }
  return id
}

async function publishFrame(db, id) {
  const ids = Array.from({ length: 64 }, () => randomUUID())
  const bodies = Array.from({ length: 64 }, (_, i) => Buffer.alloc(256, i))
  const signatures = bodies.map(body => createHash('sha256').update(body).digest())
  const frame = new FrameCodec().encode(byteaArray(bodies))
  const flags = await value(db, "SELECT tammarpg.publish_frame($1,$2,'event.test',$3,$4)",
    [id, ids, signatures, frame])
  assert.deepEqual(flags, Array(64).fill(true))
  const packId = await value(db, 'SELECT pack_id FROM tammarpg.shared_event WHERE event_id=$1', [ids[0]])
  return { ids, packId }
}

async function claim(db, id, name, limit) {
  const { rows } = await db.query('SELECT * FROM tammarpg.consume_event_frames($1,$2,$3)', [id, name, limit])
  return rows.map(x => x.receipt)
}

const ack = (db, id, name, receipts) =>
  value(db, 'SELECT tammarpg.ack_events($1,$2,$3)', [id, name, receipts])

test('event retention preserves UUID history, resolution and dead-letter ordering', { skip: !database }, async () => {
  const db = connection()
  await db.connect()
  try {
    await db.query('BEGIN')

    const mixed = await lane(db, [['split'], ['whole']])
    const { ids, packId } = await publishFrame(db, mixed)
    assert.equal(await ack(db, mixed, 'split', await claim(db, mixed, 'split', 1)), 1)
    assert.equal(await ack(db, mixed, 'split', await claim(db, mixed, 'split', 63)), 63)
    const [wholeReceipt] = await claim(db, mixed, 'whole', 64)
    assert.equal(await value(db, 'SELECT tammarpg.ack_event_frames($1,$2,$3)', [mixed, 'whole', [wholeReceipt]]), 64)
    assert.equal(await value(db, 'SELECT tammarpg.fail_events($1,$2,$3,$4)', [mixed, 'whole', [wholeReceipt], 'late']), 0)
    assert.equal(await count(db, "SELECT count(*) FROM tammarpg.consumer_pack WHERE pack_id=$1 AND state='acked'", [packId]), 1)
    const prefix = wholeReceipt.slice(0, 33)
    assert.equal(await ack(db, mixed, 'whole', [wholeReceipt]), 1)
    assert.equal(await ack(db, mixed, 'whole', [wholeReceipt, wholeReceipt, prefix + '040', prefix + '041', prefix + '000']), 2)
    assert.equal(await count(db, "SELECT count(*) FROM tammarpg.consumer_pack WHERE pack_id=$1 AND state='acked'", [packId]), 1)
    const single = await lane(db, [['single']])
    const singleId = randomUUID()
    await db.query("SELECT tammarpg.publish_event($1,$2,'event.test','one'::bytea)", [single, singleId])
    assert.equal(await ack(db, single, 'single', await claim(db, single, 'single', 1)), 1)
    await db.query('SELECT tammarpg.maintain_consumer_events()')
    assert.deepEqual(await first(db, `
        SELECT (SELECT count(*) FROM tammarpg.closed_frame WHERE frame_id=$1)::int AS whole,
               (SELECT count(*) FROM tammarpg.shared_event
                  WHERE pack_id=$1 AND closed_at IS NOT NULL)::int AS individual,
               (SELECT count(*) FROM tammarpg.shared_frame WHERE frame_id=$1)::int AS bodies
      `, [packId]), { whole: 1, individual: 0, bodies: 0 })
    await db.query("UPDATE tammarpg.closed_frame SET closed_at=now()-interval '25 hours' WHERE frame_id=$1", [packId])
    await db.query("UPDATE tammarpg.shared_event SET closed_at=now()-interval '25 hours' WHERE event_id=$1", [singleId])
    await db.query('SELECT tammarpg._purge_consumer_history(1000,24)')
    assert.equal(await count(db, 'SELECT count(*) FROM tammarpg.shared_event WHERE event_id=ANY($1)', [[...ids, singleId]]), 0)

    const partial = await lane(db, [['partial']])
    const pending = await publishFrame(db, partial)
    const [poison] = await claim(db, partial, 'partial', 64)
    assert.equal(await value(db, 'SELECT tammarpg.fail_events($1,$2,$3,$4)', [partial, 'partial', [poison], 'failed']), 1)
    const suffix = Array.from({ length: 63 }, (_, i) => (i + 2).toString(16).padStart(3, '0'))
    assert.equal(await ack(db, partial, 'partial', suffix.map(i => poison.slice(0, 33) + i)), 63)
    await db.query('SELECT tammarpg.maintain_consumer_events()')
    assert.deepEqual(await first(db, 'SELECT remaining,removed,pending FROM tammarpg.shared_frame WHERE frame_id=$1',
      [pending.packId]), { remaining: 1, removed: '-2', pending: true })
    assert.equal(await value(db, 'SELECT tammarpg.discard_events($1,$2,$3)', [partial, 'partial', [pending.ids[0]]]), 1)
    await db.query('SELECT tammarpg.maintain_consumer_events()')
    assert.equal(await count(db, 'SELECT count(*) FROM tammarpg.shared_frame WHERE frame_id=$1', [pending.packId]), 0)

    const timeout = await lane(db, [['retryable', false, 1]])
    const retryable = await publishFrame(db, timeout)
    const [staleReceipt] = await claim(db, timeout, 'retryable', 64)
    await db.query("UPDATE tammarpg.consumer_pack SET ack_due_at=now()-interval '1 second' WHERE pack_id=$1",
      [retryable.packId])
    assert.equal(await value(db, 'SELECT tammarpg.fail_events($1,$2,$3,$4)',
      [timeout, 'retryable', [staleReceipt], 'expired']), 0)
    assert.equal(await value(db, 'SELECT tammarpg.discard_events($1,$2,$3)',
      [timeout, 'retryable', [retryable.ids[0]]]), 0)
    assert.equal(await count(db, 'SELECT count(*) FROM tammarpg.consumer_pack WHERE pack_id=$1', [retryable.packId]), 1)

    const expired = await lane(db, [['required', true], ['optional']])
    const at = await value(db, "SELECT now()-interval '1 day'")
    const batch = Array.from({ length: 25 }, () => Array.from({ length: 8 }, () => randomUUID()))
    const body = Buffer.from('expired')
    for (const ids of batch) {
      assert.equal(await value(db, "SELECT tammarpg.publish_events($1,$2,$3,$4,$5,interval '1 hour')",
        [expired, ids, Array(8).fill('event.test'), Array(8).fill(body), Array(8).fill(at)]), 8)
    }
    assert.equal(await value(db, 'SELECT tammarpg.redrive_events($1,$2,$3)', [expired, 'required', [batch[0][0]]]), 0)
    assert.equal(await value(db, 'SELECT tammarpg.discard_events($1,$2,$3)', [expired, 'optional', [batch[0][0]]]), 0)
    assert.equal(await count(db, `
      SELECT count(*) FROM tammarpg.consumer_pack c JOIN tammarpg.consumer_group g USING(group_id) WHERE g.lane_id=$1
    `, [expired]), 50)
    const ordered = batch.flat().sort()
    for (const reason of ['expired', 'ack_timeout']) {
      if (reason === 'ack_timeout') {
        await db.query(`
          UPDATE tammarpg.consumer_pack c SET state='inflight',ack_due_at=c.expires_at
          FROM tammarpg.consumer_group g WHERE g.group_id=c.group_id AND g.lane_id=$1 AND g.group_name='required'
        `, [expired])
      }
      for (const size of [1, 13]) {
        const actual = (await db.query("SELECT event_id,reason FROM tammarpg.consumer_dead_letters_wire($1,'required',$2)",
          [expired, size])).rows
        assert.deepEqual(actual, ordered.slice(0, size).map(event_id => ({ event_id, reason })))
      }
    }

    const raw = await lane(db, [['raw']])
    const rawIds = Array.from({ length: 8 }, () => randomUUID())
    const types = Array(8).fill('event.test')
    const bodies = Array.from({ length: 8 }, () => randomBytes(32 * 1024))
    const publish = 'SELECT tammarpg.publish_events_mask($1,$2,$3,$4)'
    assert.deepEqual(await value(db, publish, [raw, rawIds, types, bodies]), Array(8).fill(true))
    for (let i = 0; i < 4; i++) {
      assert.deepEqual(await value(db, publish, [raw, rawIds, types, bodies]), Array(8).fill(false))
    }
    const overlap = [...rawIds.slice(0, 6), randomUUID(), randomUUID()]
    assert.deepEqual(await value(db, publish, [raw, overlap, types, bodies]),
      [false, false, false, false, false, false, true, true])
    await db.query('SAVEPOINT conflicting_payload')
    await assert.rejects(value(db, publish, [raw, rawIds, types, [Buffer.alloc(1), ...bodies.slice(1)]]), { code: '22023' })
    await db.query('ROLLBACK TO conflicting_payload')
    assert.equal(await count(db, 'SELECT count(payload) FROM tammarpg.shared_event WHERE lane_id=$1', [raw]), 10)
  } finally {
    await db.query('ROLLBACK')
    await db.end()
  }
})

test('event maintenance reclaims the shared member list after concurrent splits', { skip: !database }, async () => {
  const [admin, a, b] = Array.from({ length: 3 }, connection)
  await Promise.all([admin.connect(), a.connect(), b.connect()])
  try {
    const id = await lane(admin, [['a'], ['b'], ['whole']])
    const { packId } = await publishFrame(admin, id)
    const whole = await claim(admin, id, 'whole', 64)
    assert.equal(await value(admin, 'SELECT tammarpg.ack_event_frames($1,$2,$3)', [id, 'whole', whole]), 64)
    await Promise.all([a.query('BEGIN'), b.query('BEGIN')])
    assert.equal((await claim(a, id, 'a', 1)).length, 1)
    assert.equal((await claim(b, id, 'b', 1)).length, 1)
    await admin.query('SELECT tammarpg.maintain_consumer_events()')
    await Promise.all([a.query('COMMIT'), b.query('COMMIT')])
    assert.equal(await count(admin, 'SELECT count(*) FROM tammarpg.consumer_pack WHERE pack_id=$1', [packId]), 0)
    assert.equal(await count(admin, 'SELECT count(*) FROM tammarpg.shared_pack WHERE pack_id=$1', [packId]), 1)
    await admin.query('CALL tammarpg.cron_maintenance(1,6,0,0)')
    assert.equal(await count(admin, 'SELECT count(*) FROM tammarpg.shared_pack WHERE pack_id=$1', [packId]), 0)
    assert.equal(await count(admin, 'SELECT remaining FROM tammarpg.shared_frame WHERE frame_id=$1', [packId]), 64)
  } finally {
    await Promise.all([admin.end(), a.end(), b.end()])
  }
})

test('scheduled maintenance purges history once the oldest closed entry passes the cutoff', { skip: !database }, async () => {
  const db = connection()
  await db.connect()
  try {
    const framed = await lane(db, [['whole']])
    const { ids, packId } = await publishFrame(db, framed)
    const [receipt] = await claim(db, framed, 'whole', 64)
    assert.equal(await value(db, 'SELECT tammarpg.ack_event_frames($1,$2,$3)', [framed, 'whole', [receipt]]), 64)
    const single = await lane(db, [['single']])
    const [old, fresh] = [randomUUID(), randomUUID()]
    for (const eventId of [old, fresh]) {
      await db.query("SELECT tammarpg.publish_event($1,$2,'event.test','one'::bytea)", [single, eventId])
    }
    assert.equal(await ack(db, single, 'single', await claim(db, single, 'single', 2)), 2)
    await db.query('SELECT tammarpg.maintain_consumer_events()')
    const kept = () => count(db, 'SELECT count(*) FROM tammarpg.shared_event WHERE event_id=ANY($1)', [[...ids, old, fresh]])
    assert.equal(await kept(), 66)

    // Only a frame is old enough, so the frame branch alone starts the purge.
    await db.query("UPDATE tammarpg.closed_frame SET closed_at=now()-interval '25 hours' WHERE frame_id=$1", [packId])
    await db.query('CALL tammarpg.cron_maintenance(1,6,24,0)')
    assert.equal(await count(db, 'SELECT count(*) FROM tammarpg.closed_frame WHERE frame_id=$1', [packId]), 0)
    assert.equal(await kept(), 2)

    // Then only a single event is old enough.
    await db.query("UPDATE tammarpg.shared_event SET closed_at=now()-interval '25 hours' WHERE event_id=$1", [old])
    await db.query('CALL tammarpg.cron_maintenance(1,6,24,0)')
    assert.deepEqual((await db.query('SELECT event_id FROM tammarpg.shared_event WHERE event_id=ANY($1)', [[old, fresh]]))
      .rows.map(r => r.event_id), [fresh])
  } finally {
    await db.end()
  }
})


test('keep_event_bodies closes small events in one row and keeps their IDs', { skip: !database }, async () => {
  const db = connection()
  await db.connect()
  try {
    await db.query('BEGIN')
    const id = await lane(db, [['one'], ['two']])
    const ids = Array.from({ length: 10 }, () => randomUUID())
    const [large, late, lone] = [randomUUID(), randomUUID(), randomUUID()]
    const publish = (eventId, body) => value(db, "SELECT tammarpg.publish_event($1,$2,'event.test',$3)", [id, eventId, body])
    for (const eventId of ids.slice(8)) await publish(eventId, Buffer.alloc(1024))
    await publish(large, Buffer.alloc(1025))
    assert.equal(await value(db, "SELECT tammarpg.publish_events($1,$2,array_fill('event.test'::text,ARRAY[8]),array_fill('x'::bytea,ARRAY[8]))",
      [id, ids.slice(0, 8)]), 8)
    const drain = async name => {
      for (let r; (r = await claim(db, id, name, 100)).length;) assert.equal(await ack(db, id, name, r), r.length)
    }
    const maintain = async bytes => {
      await db.query('SELECT tammarpg.keep_event_bodies($1)', [bytes])
      while (await value(db, 'SELECT tammarpg.maintain_consumer_events()'));
    }
    const state = () => first(db, `
        SELECT (SELECT count(*) FROM tammarpg.shared_event WHERE lane_id=$1 AND payload IS NOT NULL)::int AS bodies,
               (SELECT count(*) FROM tammarpg.shared_event WHERE lane_id=$1 AND closed_at IS NOT NULL)::int AS cleared,
               (SELECT array_agg(cardinality(event_ids)) FROM tammarpg.closed_frame WHERE event_ids&&$2) AS kept
      `, [id, [...ids, large, late, lone]])
    await drain('one')
    await maintain(1024)
    assert.deepEqual(await state(), { bodies: 11, cleared: 0, kept: null })
    await drain('two')
    await maintain(1024)
    assert.deepEqual(await state(), { bodies: 10, cleared: 1, kept: [10] })
    assert.equal(await publish(ids[9], Buffer.alloc(1024)), false)

    // A lone event gains nothing, so it closes as usual.
    await publish(lone, Buffer.alloc(1))
    await drain('one')
    await drain('two')
    await maintain(1024)
    assert.deepEqual(await state(), { bodies: 10, cleared: 2, kept: [10] })

    // Turning it off affects only events that close later.
    await publish(late, Buffer.alloc(1))
    await drain('one')
    await drain('two')
    await maintain(0)
    assert.deepEqual(await state(), { bodies: 10, cleared: 3, kept: [10] })
    await db.query("UPDATE tammarpg.closed_frame SET closed_at=now()-interval '25 hours' WHERE event_ids&&$1", [ids])
    await db.query('SELECT tammarpg._purge_consumer_history(1000,24)')
    assert.deepEqual(await state(), { bodies: 0, cleared: 3, kept: null })
  } finally {
    await db.query('ROLLBACK')
    await db.end()
  }
})
