import assert from 'node:assert/strict';
import { Buffer } from 'node:buffer';
import { randomBytes } from 'node:crypto';

const { Queue } = await import(process.versions.bun ? '../../src/index.ts' : '../../dist/index.js');
const [mode, laneArg, group] = process.argv.slice(2);
const lane = BigInt(laneArg);
const count = 128;
const batch = 64;
const eventType = 'interop.binary';
const retainedIndex = 47;
// Consumers that must receive every event even though they register later.
const required = process.env.TAMMARPG_INTEROP_REQUIRED?.split(',');

function eventId(i) {
  const suffix = ((lane & 0xffffn) * 256n + BigInt(i)).toString(16).padStart(12, '0');
  return `12345678-90ab-4cde-8123-${suffix}`;
}

function payload(i) {
  const body = Buffer.alloc(256, 0xa5);
  body.writeUInt32BE(i);
  return body;
}

const queue = new Queue({
  autoBatch: mode === 'auto' ? { maxItems: batch, maxWaitMs: 1000 } : false,
  connectionTimeoutMillis: 10000,
  statement_timeout: 10000,
});
try {
  if (mode === 'prepare-compaction') {
    const items = Array.from({ length: batch }, (_, i) => {
      // Repeat independent random chunks so the frame compresses well but
      // removing 63 bodies frees substantially more than the frame header.
      const chunk = randomBytes(2048);
      return {
        eventId: eventId(i),
        type: eventType,
        payload: i === retainedIndex ? payload(i) : Buffer.concat([chunk, chunk]),
      };
    });
    assert.equal(await queue.publishEvents(lane, items), batch);
    const claimed = await queue.consumeEvents(lane, group, batch);
    assert.equal(claimed.length, batch);
    const retained = claimed.find(item => item.eventId === eventId(retainedIndex));
    assert(retained);
    assert.equal(await queue.failEvents(lane, group, [retained.receipt], 'compaction fixture'), 1);
    assert.equal(await queue.ackEvents(lane, group, claimed.filter(item => item !== retained).map(item => item.receipt)), batch - 1);
  } else if (mode === 'compact-and-recover') {
    assert.equal(await queue.maintainConsumerEvents(), 1);
    const id = eventId(retainedIndex);
    assert.equal(await queue.redriveEvents(lane, group, [id]), 1);
    const items = await queue.consumeEvents(lane, group, 1);
    assert.equal(items.length, 1);
    assert.equal(items[0].eventId, id);
    assert.equal(items[0].type, eventType);
    assert.equal(items[0].attempt, 1);
    assert.deepEqual(items[0].payload, payload(retainedIndex));
    assert.equal(await queue.ackEvents(lane, group, [items[0].receipt]), 1);
  } else if (mode === 'read') {
    const seen = new Set();
    while (seen.size < count) {
      // Claim one member first to split one frame. Larger claims can keep the other intact.
      const items = await queue.consumeEvents(lane, group, seen.size ? batch : 1);
      assert(items.length > 0 && seen.size + items.length <= count);
      for (const item of items) {
        const i = item.payload.readUInt32BE();
        assert(i < count && !seen.has(i), `unexpected event index ${i}`);
        assert.equal(item.eventId, eventId(i));
        assert.equal(item.type, eventType);
        assert.equal(item.attempt, 1);
        assert.deepEqual(item.payload, payload(i));
        seen.add(i);
      }
      assert.equal(await queue.ackEvents(lane, group, items.map(item => item.receipt)), items.length);
    }
    assert.deepEqual(await queue.consumeEvents(lane, group, 1), []);
    assert.equal(await queue.ackEvents(lane, group, ['00000000-0000-0000-0000-000000000000']), 0);
  } else {
    const items = Array.from({ length: count }, (_, i) => ({ eventId: eventId(i), type: eventType, payload: payload(i), required }));
    if (mode === 'bulk') {
      assert.equal(await queue.publishEvents(lane, items), count);
      assert.equal(await queue.publishEvents(lane, items), 0);
    } else {
      assert.equal(mode, 'auto');
      for (const expected of [true, false]) {
        for (let start = 0; start < count; start += batch) {
          const results = await Promise.all(items.slice(start, start + batch).map(item => queue.publishEvent(lane, item)));
          assert(results.every(added => added === expected));
        }
      }
    }
  }
} finally {
  await queue.close();
}
