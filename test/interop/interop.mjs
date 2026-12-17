import assert from 'node:assert/strict';
import { Buffer } from 'node:buffer';

const { Queue } = await import(process.versions.bun ? '../../src/index.ts' : '../../dist/index.js');
const [mode, laneArg, group] = process.argv.slice(2);
const lane = BigInt(laneArg);
const count = 128;
const batch = 64;
const eventType = 'interop.binary';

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
  if (mode === 'read') {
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
    const items = Array.from({ length: count }, (_, i) => ({ eventId: eventId(i), type: eventType, payload: payload(i) }));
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
