import assert from 'node:assert/strict'
import test from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'

const { runEventWorkers, runWorkers } = await import(new URL(process.versions.bun
  ? '../src/index.ts' : '../dist/index.js', import.meta.url).href)

// Lanes in memory behind the two calls the workers make. `report` false stands for a wrapper that drops options.
// A `stale` lane is listed, but claims find nothing there, as when its only event has expired.
function memory(lanes, { report = true, rtt = 1, pack = 0, stale } = {}) {
  const calls = { scans: 0, claims: 0, peak: 0, handled: 0 }
  let running = 0
  return { calls, lanes, queue: {
    async readyEventLanes(group, { after, limit }) {
      calls.scans++
      const ready = [...lanes].filter(([lane, n]) => n > 0 && lane > after).map(([lane]) => lane).slice(0, limit)
      await sleep(rtt)
      return { lanes: ready, next: ready.length === limit ? BigInt(ready.at(-1)) : null }
    },
    async processEvents(lane, group, handle, options) {
      calls.claims++
      await sleep(rtt)
      const count = lane === stale ? 0 : Math.min(options.limit ?? 64, pack || Infinity, lanes.get(lane))
      lanes.set(lane, lanes.get(lane) - count)
      const [hook] = Object.getOwnPropertySymbols(options)
      if (report) options[hook](count, count > 0 && (count === (options.limit ?? 64) || pack > 0))
      if (!count) return 0
      calls.peak = Math.max(calls.peak, ++running)
      for (let i = 0; i < count; i++) await handle({ lane })
      running--
      calls.handled += count
      return count
    },
  } }
}

async function work(source, handle, options, until) {
  const stop = new AbortController()
  const run = runEventWorkers(source.queue, 'g', handle, { signal: stop.signal, ...options })
  try { await until() } finally { stop.abort() }
  await run
}

async function reached(check, ms = 5_000) {
  for (const end = performance.now() + ms; !check(); await sleep(1)) assert.ok(performance.now() < end, 'timed out')
}

test('one new event costs one claim, however many workers are idle', async () => {
  const source = memory(new Map([[1, 0], [2, 0]]))
  await work(source, () => {}, { min: 16, max: 16, idleMs: 5 }, async () => {
    for (let i = 1; i <= 20; i++) {
      source.lanes.set(1 + i % 2, 1)
      await reached(() => source.calls.handled === i)
      await sleep(12)
    }
  })
  assert.equal(source.calls.claims, 20)
})

for (const report of [true, false]) {
  test(`a backlog of slow events spreads over every worker${report ? '' : ' behind a wrapped queue'}`, async () => {
    for (const [lanes, options, pack] of [
      [[[1, 64]], { limit: 1 }, 0], // full batches
      [[[1, 64]], { limit: 64 }, 1], // short packs, which say nothing about the rest
      [[[1, 32], [2, 32]], { limit: 1 }, 0],
    ]) {
      const source = memory(new Map(lanes), { report, pack })
      const start = performance.now()
      await work(source, () => sleep(40), { min: 8, max: 8, idleMs: 10, ...options },
        () => reached(() => source.calls.handled === 64))
      assert.equal(source.calls.peak, 8)
      assert.ok(performance.now() - start < 1_000, 'eight workers need 320 ms, one 2560 ms')
    }
  })
}

test('an empty last page does not pause lanes that still have events', async () => {
  const source = memory(new Map([[1, 5], [2, 5], [3, 5], [4, 5]]))
  await work(source, () => {}, { min: 2, max: 2, limit: 1, burst: 1, pageSize: 2, idleMs: 1000 },
    () => reached(() => source.calls.handled === 20, 900))
})

test('a stuck claim does not keep other workers off its lane', async () => {
  const source = memory(new Map([[1, 0]]))
  const { processEvents } = source.queue
  let stuck
  source.queue.processEvents = (...args) => stuck ? processEvents(...args)
    : new Promise(resolve => { stuck = () => resolve(0) })
  await work(source, () => {}, { min: 4, max: 4, idleMs: 5 }, async () => {
    source.lanes.set(1, 1)
    await reached(() => source.calls.handled === 1)
    stuck()
  })
})

test('maxIdleMs spaces empty scans out until an event arrives', async () => {
  const source = memory(new Map([[1, 0]]))
  await work(source, () => {}, { min: 8, max: 8, idleMs: 10, maxIdleMs: 160 }, async () => {
    await sleep(800)
    assert.ok(source.calls.scans <= 9, `${source.calls.scans} scans`) // 10+20+40+80+160+160+160+160
    const at = performance.now()
    source.lanes.set(1, 1)
    await reached(() => source.calls.handled === 1)
    assert.ok(performance.now() - at < 400)
    const before = source.calls.scans
    await sleep(60)
    assert.ok(source.calls.scans - before >= 2, 'the delay starts over')
  })
  const fixed = memory(new Map())
  await work(fixed, () => {}, { idleMs: 10 }, () => sleep(400))
  assert.ok(fixed.calls.scans > 15, `${fixed.calls.scans} scans`)
  for (const maxIdleMs of [9, 0, 1.5, NaN]) {
    await assert.rejects(runEventWorkers(fixed.queue, 'g', () => {}, { idleMs: 10, maxIdleMs }), RangeError)
  }
})

test('lanes that list events nobody can claim back off like empty ones', async () => {
  for (const pageSize of [1, 128]) {
    const source = memory(new Map([[1, 1], [2, 0]]), { stale: 1 })
    await work(source, () => {}, { min: 8, max: 8, idleMs: 10, maxIdleMs: 160, pageSize }, async () => {
      await sleep(800)
      assert.ok(source.calls.claims <= 9, `${source.calls.claims} claims`)
      source.lanes.set(2, 20)
      await reached(() => source.calls.handled === 20, 400)
    })
  }
})

test('runWorkers backs off per shard and any hit resets it', async () => {
  const stop = new AbortController()
  let polls = 0, hit = false
  const run = runWorkers(async () => { polls++; return hit ? (hit = false, 1) : 0 },
    { signal: stop.signal, min: 16, idleMs: 10, maxIdleMs: 160 })
  await sleep(800)
  assert.ok(polls <= 9 * 16, `${polls} polls`)
  hit = true
  await reached(() => !hit)
  const before = polls
  await sleep(60)
  assert.ok(polls - before >= 32, `${polls - before} polls after a hit`)
  stop.abort()
  await run
})
