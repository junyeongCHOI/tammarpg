import assert from 'node:assert/strict'
import { createHash, randomBytes } from 'node:crypto'
import test, { after, before } from 'node:test'
import pg from 'pg'
import { render } from '../scripts/install-events.mjs'

// Any database whose user may create databases; the tests build and drop their own.
const admin = process.env.TAMMARPG_EVENT_QUEUE_DATABASE
const skip = !admin
const { uuidv7, FrameCodec, byteaArray } = Object.assign({}, ...await Promise.all(['ids', 'codec', 'arrays'].map(name =>
  import(new URL(process.versions.bun ? `../src/${name}.ts` : `../dist/${name}.js`, import.meta.url)))))
const database = `tammarpg_plans_${randomBytes(6).toString('hex')}`
const codec = new FrameCodec()

let root, db, lanes = 0
const clients = []
const connect = async name => {
  const client = new pg.Client({ database: name })
  await client.connect()
  clients.push(client)
  return client
}
const rows = async (sql, values, on = db) => (await on.query(sql, values)).rows
const value = async (sql, values, on) => Object.values((await rows(sql, values, on))[0])[0]
const CLAIM = 'SELECT * FROM tammarpg.consume_events_wire($1,$2,$3)'
// Pages a call reads from the queue's own tables and indexes, inside a transaction. EXPLAIN would add the
// catalog pages a session reads again after DDL anywhere on the server empties its cache.
const READ = "SELECT sum(pg_stat_get_xact_blocks_fetched(oid))::int FROM pg_class WHERE relnamespace='tammarpg'::regnamespace"
async function pagesOf(on, sql, values) {
  const start = await value(READ, [], on)
  await on.query(sql, values)
  return await value(READ, [], on) - start
}
const claim = (lane, group, limit, on) => rows(CLAIM, [lane, group, limit], on)
const receipts = items => items.map(item => item.receipt)
const ack = (lane, group, items) => value('SELECT tammarpg.ack_events($1,$2,$3::uuid[])', [lane, group, receipts(items)])
const sha256 = data => createHash('sha256').update(data).digest()
const ids = count => Array.from({ length: count }, uuidv7)
const fill = (list, item) => list.map(() => item)
const encoded = 'SELECT tammarpg.publish_encoded_events($1,$2,$3,$4,$5,NULL,$6,$7)'
const publish = (lane, list, { types = fill(list, 'a'), bodies = list.map(id => Buffer.from(String(id))), at = null, required = null } = {}) =>
  value(encoded, [lane, list, types, bodies, at && fill(list, at), bodies.map(sha256), required])
const publishFrame = (lane, list, at = null) => {
  const bodies = list.map(id => Buffer.from(id))
  return value("SELECT tammarpg.publish_frame($1,$2,'a',$3,$4,$5)", [lane, list, bodies.map(sha256), codec.encode(byteaArray(bodies)), at])
}
async function lane(groups = { work: '' }, quotas = []) {
  await db.query('INSERT INTO tammarpg.lane(lane_id,quota_keys) VALUES($1,$2)', [++lanes, quotas])
  for (const [name, options] of Object.entries(groups)) {
    await db.query(`SELECT tammarpg.create_consumer_group($1,$2${options && ',' + options})`, [lanes, name])
  }
  return lanes
}

before(async () => {
  if (skip) return
  root = new pg.Client({ database: admin })
  await root.connect()
  await root.query(`CREATE DATABASE "${database}"`)
  db = await connect(database)
  await db.query('BEGIN')
  await db.query(render(false))
  await db.query('COMMIT')
})

after(async () => {
  if (skip) return
  for (const client of clients) await client.end()
  await root.query(`DROP DATABASE IF EXISTS "${database}"`)
  await root.end()
})

test("an idle group's calls read only its own leases", { skip }, async () => {
  const lease = async count => {
    const id = await lane({ work: "p_max_retries=>3,p_ack_timeout=>'1 hour'" })
    for (let i = 0; i < count; i += 1000) {
      const size = Math.min(1000, count - i)
      await publish(id, ids(size), { types: Array.from({ length: size }, (_, j) => `t${j % 2}`) })
      if (count > 1000) await publish(id, ids(960))
    }
    while ((await claim(id, 'work', 1000)).length);
    return id
  }
  await assert.rejects(rows("SELECT tammarpg.event_wait_ms($1,'work',NULL)", [await lane()]), { code: '22023' })
  // First with statistics from a nearly empty database, then with new ones.
  const idle = await lease(1)
  await publish(idle, ids(64))
  await claim(idle, 'work', 64)
  await db.query('VACUUM ANALYZE tammarpg.consumer_delivery,tammarpg.consumer_pack')
  const [busy] = [await lease(6000), await lease(6000)]
  for (const statistics of ['old', 'new']) {
    if (statistics === 'new') await db.query('ANALYZE tammarpg.consumer_delivery,tammarpg.consumer_pack')
    const on = await connect(database)
    await on.query('BEGIN')
    // While any database on the server has a transaction open, a claim also passes the index entries of finished events.
    for (const [sql, id, most] of [["event_wait_ms($1,'work')", idle, 30], ["consume_events_wire($1,'work')", idle, 30],
      ["next_events($1,'work')", idle, 50], ["next_events($1,'work')", busy, 400]]) {
      let pages = Infinity
      // The first call also plans.
      for (let i = 0; i < 2; i++) pages = Math.min(pages, await pagesOf(on, `SELECT * FROM tammarpg.${sql}`, [id]))
      assert.ok(pages < most, `${sql}, ${statistics} statistics: ${pages} pages`)
    }
    await on.query('ROLLBACK')
  }
})

test('ready lanes are looked up by key after many lanes appear', { skip }, async () => {
  for (let i = 0; i < 8; i++) await publish(await lane({ turns: '' }), ids(1))
  await db.query('VACUUM ANALYZE tammarpg.lane,tammarpg.consumer_group,tammarpg.consumer_delivery,tammarpg.consumer_pack')
  const old = await connect(database)
  const pages = {}
  const read = async () => {
    for (const call of ['ready_event_lanes', 'ready_event_turns']) {
      pages[call] = await pagesOf(old, `SELECT * FROM tammarpg.${call}('turns')`)
    }
  }
  await old.query('BEGIN')
  await read()
  await old.query('INSERT INTO tammarpg.lane(lane_id) SELECT i FROM generate_series(10001,15000) i')
  await old.query("SELECT count(tammarpg.create_consumer_group(i,'other')) FROM generate_series(10001,15000) i")
  await read()
  await old.query('ROLLBACK')
  for (const [call, count] of Object.entries(pages)) assert.ok(count < 500, `${call}: ${count} pages`)
})

test('a claim returns its events in the order it takes them', { skip }, async () => {
  const at = new Date(Date.now() - 1000)
  const senders = [[192, (id, list) => publish(id, list, { at })], [64, (id, list) => publishFrame(id, list, at)]]
  for (const [size, send] of senders) for (const limit of [10, 30, 100]) {
    const id = await lane(), batches = Array.from({ length: 4 }, () => ids(size)), seen = []
    for (const list of batches) await send(id, list)
    for (;;) {
      const items = await rows("SELECT * FROM tammarpg.consume_events_wire($1,'work',$2,true)", [id, limit])
      if (!items.length) break
      // A frame's data comes with the first of its rows.
      items.forEach((item, i) => assert.equal(item.frame_data !== null, item.frame_id !== null && items.findIndex(other => other.frame_id === item.frame_id) === i))
      seen.push(...items.map(item => item.event_id))
      assert.equal(await ack(id, 'work', items), items.length)
    }
    assert.equal(seen.length, 4 * size)
    for (const list of batches) assert.deepEqual(seen.filter(event => list.includes(event)), list)
  }
})

test('later events wait for older packs, but not for locked ones', { skip }, async () => {
  const at = new Date(Date.now() - 1000), other = await connect(database)
  for (const limit of [1, 10, 100]) {
    const id = await lane(), older = new Set(), list = ids(200)
    const take = async (count, on) => (await rows("SELECT * FROM tammarpg.consume_events_wire($1,'work',$2,true)", [id, count], on)).map(item => item.event_id)
    for (let i = 0; i < 3; i++) {
      const frame = ids(64)
      await publishFrame(id, frame, at)
      for (const event of frame) older.add(event)
    }
    await publish(id, list, { types: list.map((_, i) => `t${i % 2}`), at: new Date(+at + 20) })
    // Splits a pack, so separate events and whole packs share one time.
    for (const event of [...await take(10), ...await take(limit)]) assert.ok(older.delete(event))
    await other.query('BEGIN')
    try {
      while (older.size) for (const event of await take(64, other)) older.delete(event)
      const later = await take(limit)
      assert.ok(later.length && later.every(event => list.includes(event)), `limit ${limit}: ${later.length} events`)
    } finally { await other.query('ROLLBACK') }
  }
})

test('plans cached on nearly empty tables read as little of a backlog as new ones', { skip }, async () => {
  // Automatic statistics would replan the old session and hide the problem.
  const tables = ['lane', 'consumer_group', 'consumer_budget', 'consumer_delivery', 'consumer_pack', 'shared_event',
    'shared_pack', 'shared_frame', 'closed_frame'].map(name => `tammarpg.${name}`)
  for (const table of tables) await db.query(`ALTER TABLE ${table} SET (autovacuum_enabled=off)`)
  const id = await lane({ work: 'p_max_retries=>3', late: "p_ack_timeout=>'1 ms'" })
  await db.query("SELECT tammarpg.s1_put_batch($1,$2::uuid[],$3::bytea[])", [id, ids(1), ['x']])
  // Every plan is generic from the start, as after the fifth call.
  const [old, fresh] = [await connect(database), await connect(database)]
  for (const client of [old, fresh]) await client.query('SET plan_cache_mode=force_generic_plan')

  const mixed = count => publish(id, ids(count), { types: Array.from({ length: count }, (_, i) => `t${i % 2}`), bodies: Array(count).fill(Buffer.from('x')) })
  async function run(client, count) {
    const pages = {}
    const step = async (name, sql, ...values) => {
      await client.query('BEGIN')
      pages[name] = await pagesOf(client, sql, values)
      await client.query('COMMIT')
    }
    const settle = (name, call, items, ...more) => step(name, `SELECT tammarpg.${call}($1,'work',$2::uuid[]${more.length ? ',$3' : ''})`, id, receipts(items), ...more)
    await step('claim', CLAIM, id, 'work', count)
    await step('claim one', CLAIM, id, 'work', 1)
    await settle('ack', 'ack_events', await claim(id, 'work', count))
    await settle('ack one', 'ack_events', await claim(id, 'work', 1))
    await settle('fail', 'fail_events', await claim(id, 'work', count), 'no')
    for (const call of ['redrive_events', 'discard_events']) {
      const items = await claim(id, 'late', count)
      await db.query('SELECT pg_sleep(0.005)')
      if (call === 'redrive_events') await step('dead letters', "SELECT * FROM tammarpg.consumer_dead_letters_wire($1,'late',$2)", id, count)
      await step(call, `SELECT tammarpg.${call}($1,'late',$2::uuid[])`, id, items.map(item => item.event_id))
    }
    await claim(id, 'late', count)
    await db.query('SELECT pg_sleep(0.005)')
    await step('maintain', 'SELECT tammarpg._maintain_consumer_events($1,24)', count)
    await step('turns', "SELECT * FROM tammarpg.ready_event_turns('work')")
    const list = ids(count), bodies = fill(list, Buffer.from('x')), types = list.map((_, i) => `t${i % 2}`)
    for (const name of ['publish', 'publish again']) await step(name, encoded, id, list, types, bodies, null, bodies.map(sha256), null)
    const shard = await value('SELECT shard FROM tammarpg.s1_job WHERE lane_id=$1 LIMIT 1', [id])
    await step('s1_turn', "SELECT * FROM tammarpg.s1_turn($1,$2,false)", id, shard)
    return pages
  }
  await mixed(12)
  await db.query('VACUUM ANALYZE ' + [...tables, 'tammarpg.s1_job'].join(','))
  await run(old, 2)
  for (let i = 0; i < 12; i++) await mixed(1000)
  for (let i = 0; i < 6; i++) await db.query("SELECT tammarpg.s1_put_batch($1,$2::uuid[],$3::bytea[])", [id, ids(500), Array(500).fill('x')])
  // Leave every state behind: finished, leased and ready.
  for (let i = 0; i < 4; i++) {
    const items = await claim(id, 'work', 1000)
    if (i % 2) await ack(id, 'work', items)
  }
  await run(fresh, 64)
  const pages = await run(old, 64), now = await run(fresh, 64)
  const wide = () => Object.keys(now).filter(name => pages[name] > 2 * now[name] + 20)
  // Planning again reads pages too, but only once. A bad plan stays wide.
  for (let i = 0; i < 3 && wide().length; i++) {
    for (const [name, count] of Object.entries(await run(old, 64))) pages[name] = Math.min(pages[name], count)
  }
  assert.deepEqual(wide().map(name => `${name}: ${pages[name]} pages, ${now[name]} with a new plan`), [])
})

test('a claim that can return nothing writes nothing', { skip }, async () => {
  await db.query("SELECT tammarpg.set_quota('spent',3600,1),tammarpg.set_quota('open',3600,100)")
  const capped = "p_capacity=>1,p_window=>'1 hour'"
  const reader = await connect(database)
  // A row lock needs a transaction ID as much as a change does.
  const wrote = async (sql, values) => {
    await reader.query('BEGIN')
    const found = (await rows(sql, values, reader)).length
    const xid = await value('SELECT pg_current_xact_id_if_assigned()', [], reader)
    await reader.query('ROLLBACK')
    return [found, xid !== null]
  }
  const turns = async group => (await rows('SELECT lanes FROM tammarpg.ready_event_turns($1)', [group])).flatMap(row => row.lanes ?? []).map(Number)

  const empty = await lane()
  assert.deepEqual(await wrote(CLAIM, [empty, 'work', 64]), [0, false])
  for (const [id, group] of [[await lane({ capped }), 'capped'], [await lane({ quota: '' }, ['spent']), 'quota']]) {
    await publish(id, ids(3), { types: ['a', 'b', 'c'] })
    assert.deepEqual(await turns(group), [id])
    assert.equal((await claim(id, group, 64)).length, 1)
    assert.deepEqual(await wrote(CLAIM, [id, group, 64]), [0, false])
    assert.deepEqual(await wrote(CLAIM, [id, group, 1]), [0, false])
    assert.deepEqual(await turns(group), [])
  }
  const open = await lane({ open: '' }, ['open'])
  await publish(open, ids(2), { types: ['a', 'b'] })
  assert.deepEqual(await turns('open'), [open])
  assert.deepEqual(await wrote(CLAIM, [open, 'open', 64]), [2, true])
  await db.query("SELECT tammarpg.pause_consumer_group($1,'open')", [open])
  assert.deepEqual(await wrote(CLAIM, [open, 'open', 64]), [0, false])

  for (const [quota, count, changed] of [['spent', 0, false], ['open', 1, true]]) {
    const jobs = await lane({}, [quota])
    await db.query("SELECT tammarpg.enqueue_once($1,$2,'x')", [jobs, uuidv7()])
    assert.deepEqual(await wrote('SELECT * FROM tammarpg.consume_once($1)', [jobs]), [count, changed])
  }
})

test('an expired lease is still recovered by the claim that finds nothing else', { skip }, async () => {
  const id = await lane({ work: "p_ack_timeout=>'1 ms',p_max_retries=>1,p_retry_delay=>'0'" })
  const [event] = ids(1)
  await publish(id, [event])
  assert.equal((await claim(id, 'work', 1)).length, 1)
  await db.query('SELECT pg_sleep(0.005)')
  const [again] = [...await claim(id, 'work', 1), ...await claim(id, 'work', 1)]
  assert.deepEqual([again.event_id, again.attempt], [event, 2])
})

test('one event publishes with the answers of a batch', { skip }, async () => {
  const id = await lane({ work: "ARRAY['a']" })
  const [event, other] = ids(2)
  const at = new Date(Date.now() + 3_600_000)
  const code = expected => error => error.code === expected
  assert.deepEqual(await publish(id, [event], { at }), [true])
  assert.deepEqual(await publish(id, [event], { at }), [false])
  await assert.rejects(publish(id, [event]), code('22023'))
  await assert.rejects(publish(id, [event], { at, types: ['b'] }), code('22023'))
  await assert.rejects(publish(id, [event], { at, bodies: [Buffer.from('other')] }), code('22023'))
  await assert.rejects(publish(id, [other], { types: ['b'] }), /no subscriber/)
  await assert.rejects(publish(id, [other], { types: ['not valid'] }), code('22023'))
  await assert.rejects(publish(id, [null]), code('22023'))
  await assert.rejects(value(encoded, [id, [other], ['a'], ['x'], null, [Buffer.from('short')], null]), code('22023'))
  assert.deepEqual(await publish(id, [other], { types: ['b'], required: ['named'] }), [true])
  assert.equal(await value("SELECT provisional FROM tammarpg.consumer_group WHERE lane_id=$1 AND group_name='named'", [id]), true)
  // The signature is the caller's: it covers the bytes before encoding.
  const [signed] = ids(1), signature = sha256('original')
  assert.deepEqual(await value(encoded, [id, [signed], ['a'], ['packed'], null, [signature], null]), [true])
  const [got, ...rest] = await claim(id, 'work', 10)
  assert.deepEqual([got.event_id, got.payload.toString(), rest.length], [signed, 'packed', 0])
  assert.deepEqual(await value('SELECT signature FROM tammarpg.shared_event WHERE event_id=$1', [signed]), signature)
  assert.equal(await ack(id, 'work', [got]), 1)
  assert.equal(await ack(id, 'work', [got]), 1)
  assert.equal(await ack(id, 'named', [got]), 0)
})

test('a plain batch is claimed in 64-event packs or whole, in the published order', { skip }, async () => {
  const id = await lane({ small: '', large: '', capped: "p_capacity=>700,p_window=>'1 hour'" })
  const list = ids(1000), names = items => items.map(item => item.event_id)
  assert.ok((await publish(id, list)).every(Boolean))
  // Earlier releases read batchable as "a full frame", and one of their claims may still be running.
  assert.deepEqual((await rows(`SELECT count(*)::integer AS n,item_count,batchable FROM tammarpg.consumer_pack c
    JOIN tammarpg.consumer_group g USING(group_id) WHERE g.lane_id=$1 AND g.group_name='small' GROUP BY 2,3 ORDER BY 2`, [id])).map(row => ({ ...row })),
  [{ n: 1, item_count: 40, batchable: false }, { n: 15, item_count: 64, batchable: false }])
  // Where a pack lies in the table must not decide its turn.
  await db.query("WITH d AS (DELETE FROM tammarpg.consumer_pack WHERE state='ready' RETURNING *) INSERT INTO tammarpg.consumer_pack SELECT * FROM d ORDER BY pack_id*7919%1000")

  const seen = []
  for (;;) {
    const items = await claim(id, 'small', 64)
    if (!items.length) break
    assert.ok(items.length === 64 || items.length === 40)
    assert.equal(await ack(id, 'small', items), items.length)
    seen.push(...items)
  }
  const whole = await claim(id, 'large', 1000)
  for (const items of [seen, whole]) {
    assert.deepEqual(names(items), list)
    for (const item of items) assert.equal(item.payload.toString(), item.event_id)
  }
  assert.equal(await ack(id, 'large', whole), 1000)
  const split = () => value('SELECT count(*)::integer FROM tammarpg.consumer_delivery d JOIN tammarpg.consumer_group g USING(group_id) WHERE g.lane_id=$1', [id])
  assert.equal(await split(), 0)
  // A rate limit takes whole packs too and splits only the one it ends in.
  const some = await claim(id, 'capped', 1000)
  assert.deepEqual(names(some), list.slice(0, 700))
  assert.equal(await split(), 64)
  assert.equal(await ack(id, 'capped', some), 700)
  await db.query("SELECT tammarpg.set_consumer_rate($1,'capped',2000,'1 hour')", [id])
  assert.deepEqual([...names(await claim(id, 'capped', 1000)), ...names(await claim(id, 'capped', 1000))].sort(), list.slice(700).sort())
  // A replay with some new events keeps its flags in the caller's order.
  const more = [...ids(30), ...list.slice(100, 200), ...ids(30)]
  assert.deepEqual(await publish(id, more), more.map((_, i) => i < 30 || i >= 130))
})

test('small claims use up a pack before the next, and a claim locks only what it returns', { skip }, async () => {
  const id = await lane({ small: '', shared: '' }), list = ids(384)
  await publish(id, list)
  const names = items => items.map(item => item.event_id)
  const packs = []
  for (let i = 0; i < 384; i += 24) {
    const items = await claim(id, 'small', 24)
    assert.equal(await ack(id, 'small', items), 24)
    packs.push(...names(items).map(name => list.indexOf(name) >> 6).sort())
  }
  assert.deepEqual(packs, list.map((_, i) => i >> 6))
  await db.query('BEGIN')
  assert.deepEqual(names(await claim(id, 'shared', 150)), list.slice(0, 128))
  const other = await connect(database)
  assert.deepEqual((await rows("SELECT * FROM tammarpg.consume_events_wire($1,'shared',1000)", [id], other)).map(item => item.event_id), list.slice(128))
  await db.query('ROLLBACK')
})

test('a shared rate limit is spent across packs by one claim', { skip }, async () => {
  await db.query("SELECT tammarpg.set_quota('shared',3600,150)")
  const id = await lane({ work: '' }, ['shared']), list = ids(300)
  await publish(id, list)
  const items = await claim(id, 'work', 1000)
  assert.deepEqual(items.map(item => item.event_id), list.slice(0, 150))
  assert.equal(await value("SELECT used::integer FROM tammarpg.quota WHERE quota_key='shared'"), 150)
  assert.equal(await ack(id, 'work', items), 150)
})

test('one claim returns whole frames or plain events, never both', { skip }, async () => {
  const id = await lane()
  const at = new Date(Date.now() - 1000)
  await publishFrame(id, ids(64), at)
  await publish(id, ids(192), { at })
  await publishFrame(id, ids(64), at)
  let total = 0
  for (;;) {
    const items = await rows("SELECT * FROM tammarpg.consume_event_frames($1,'work',1000,true)", [id])
    if (!items.length) break
    assert.equal(new Set(items.map(item => item.member_ids === null)).size, 1)
    total += items[0].member_ids ? items.length * 64 : items.length
  }
  assert.equal(total, 320)
})

test('packs written before 1.6.0 are claimed whole or split as before', { skip }, async () => {
  const id = await lane()
  const list = ids(200)
  await publish(id, list)
  // Rebuild the single pack of an earlier release.
  await db.query(`WITH own AS (SELECT c.* FROM tammarpg.consumer_pack c JOIN tammarpg.consumer_group g USING(group_id) WHERE g.lane_id=$1),
    kept AS (UPDATE tammarpg.consumer_pack c SET item_count=200,batchable=false FROM (SELECT min(pack_id) AS pack_id FROM own) o WHERE c.pack_id=o.pack_id),
    list AS (UPDATE tammarpg.shared_pack s SET event_ids=$2::uuid[] FROM (SELECT min(pack_id) AS pack_id FROM own) o WHERE s.pack_id=o.pack_id),
    gone AS (DELETE FROM tammarpg.consumer_pack c USING own o WHERE c.pack_id=o.pack_id AND o.pack_id<>(SELECT min(pack_id) FROM own))
    UPDATE tammarpg.shared_event SET pack_id=(SELECT min(pack_id) FROM own) WHERE event_id=ANY($2::uuid[])`, [id, list])
  await db.query('BEGIN')
  assert.deepEqual((await claim(id, 'work', 1000)).map(item => item.event_id), list)
  await db.query('ROLLBACK')
  const items = await claim(id, 'work', 64)
  assert.equal(items.length, 64)
  assert.equal(await ack(id, 'work', items), 64)
  assert.equal((await claim(id, 'work', 1000)).length, 136)
})

test('leftover packs are removed without pg_cron even when no slice is idle', { skip }, async () => {
  const id = await lane()
  const leftover = () => value("INSERT INTO tammarpg.shared_pack(pack_id,event_ids) VALUES(nextval('tammarpg.consumer_pack_id'),$1) RETURNING pack_id", [ids(1)])
  const present = pack => value('SELECT EXISTS(SELECT FROM tammarpg.shared_pack WHERE pack_id=$1)', [pack])
  const finish = async () => {
    await publish(id, ids(1))
    await ack(id, 'work', await claim(id, 'work', 1))
  }
  while (await value('SELECT tammarpg.maintain_consumer_events()')) { /* settle what the other tests left */ }
  let pack = await leftover()
  await finish()
  assert.ok(await value('SELECT tammarpg.maintain_consumer_events()') > 0)
  assert.equal(await present(pack), true)
  assert.equal(await value('SELECT tammarpg.maintain_consumer_events()'), 0)
  assert.equal(await present(pack), false)
  pack = await leftover()
  await finish()
  assert.ok(await value('SELECT tammarpg.maintain_events()') > 0)
  assert.equal(await present(pack), false)
})

test('a claim walks past the entries of finished events once', { skip }, async () => {
  const id = await lane(), now = Date.now()
  await db.query('ALTER TABLE tammarpg.consumer_delivery SET (autovacuum_enabled=off)')
  // Every event has its own time, as when they are published one by one.
  const put = (count, from) => value(encoded, [id, ids(count), Array.from({ length: count }, (_, i) => `t${i % 2}`), Array(count).fill('x'),
    Array.from({ length: count }, (_, i) => new Date(from + i)), Array(count).fill(sha256('x')), null])
  const [first, second] = [await connect(database), await connect(database)]
  const sql = 'SELECT * FROM tammarpg.consume_events_wire($1,$2,$3,true)', limits = [1, 8]
  async function measure() {
    const pages = {}
    for (const limit of limits) {
      for (let i = 0; i < 3; i++) {
        // The oldest events are held by another claim, so this one has to look further.
        await first.query('BEGIN')
        await second.query('BEGIN')
        await rows(sql, [id, 'work', limit], first)
        pages[limit] = Math.min(pages[limit] ?? Infinity, await pagesOf(second, sql, [id, 'work', limit]))
        await first.query('ROLLBACK')
        await second.query('ROLLBACK')
      }
    }
    return pages
  }
  for (let i = 0; i < 20; i++) await put(1000, now - 60_000 + i * 1000)
  for (;;) {
    const items = await rows(sql, [id, 'work', 1000])
    if (!items.length) break
    await ack(id, 'work', items)
  }
  await put(500, now - 10_000)
  const walk = async () => {
    const [plan] = await rows(`EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) SELECT d.visible_at FROM tammarpg.consumer_delivery d
      WHERE d.group_id=(SELECT group_id FROM tammarpg.consumer_group WHERE lane_id=$1) AND d.state='ready' AND d.scheduled ORDER BY d.visible_at LIMIT 1`, [id])
    const top = plan['QUERY PLAN'][0].Plan
    return top['Shared Hit Blocks'] + top['Shared Read Blocks']
  }
  // Walking marks the entries dead, but only once no older transaction is open on the server. Compare in one state.
  let past = await walk(), dead
  for (let i = 0, before; i < 50 && past !== before; i++) {
    before = past
    dead = await measure()
    past = await walk()
  }
  await db.query('VACUUM tammarpg.consumer_delivery')
  const clean = await measure()
  assert.ok(past > 40, `${past} pages of finished entries`)
  for (const limit of limits) {
    assert.ok(dead[limit] - clean[limit] < 1.5 * past, `limit ${limit}: ${clean[limit]} pages after vacuum, ${dead[limit]} before, ${past} to walk once`)
  }
})
