import assert from 'node:assert/strict';
import { spawn, execFileSync } from 'node:child_process';
import { once } from 'node:events';
import { createInterface } from 'node:readline';
import { test } from 'node:test';

// Apply sql/install.sql to the dedicated test database first.
const database = process.env.TAMMARPG_RETENTION_DATABASE;
const args = ['-XqAt', '-v', 'ON_ERROR_STOP=1', '-d', database];
const sql = (source) => execFileSync('psql', args, { input: source, encoding: 'utf8' }).trim();

async function withLock(source, operation) {
  const client = spawn('psql', args, { stdio: ['pipe', 'pipe', 'inherit'] });
  const lines = createInterface({ input: client.stdout });
  const exited = once(client, 'exit');
  try {
    client.stdin.write(`BEGIN;\n${source}\n\\echo READY\n`);
    for await (const line of lines) {
      if (line === 'READY') break;
    }
    assert.equal(client.exitCode, null, 'lock holder closed before running the assertion');
    operation();
  } finally {
    client.stdin.end('ROLLBACK;\n');
    assert.deepEqual(await exited, [0, null]);
  }
}

test('a locked payload partition leaves the next hour eligible', { skip: !database }, async () => {
  for (const [hours, prepare, retire] of [
    ['ttl_hour', 'prepare_ttl_hours', 'retire_ttl_hour'],
    ['schedule_hour', 'prepare_schedule_hours', 'retire_schedule_hour'],
    ['s1_hour', 'prepare_s1_hours', 'retire_s1_hour'],
  ]) {
    const hoursLeft = () => sql(`SELECT count(*) FROM tammarpg.${hours}
      WHERE starts_at<date_trunc('hour',now())-interval '2 hours';`);
    sql(`SELECT tammarpg.${prepare}(now()-interval '40 hours',2);`);
    assert.equal(hoursLeft(), '2');
    const partition = sql(`SELECT part FROM tammarpg.${hours} ORDER BY starts_at LIMIT 1;`);
    await withLock(`LOCK TABLE ONLY ${partition} IN ACCESS SHARE MODE;`, () => {
      assert.equal(sql(`SELECT dropped FROM tammarpg.${retire}(1);`), 't', hours);
      assert.equal(hoursLeft(), '1', hours);
      assert.equal(sql(`SELECT to_regclass('${partition}') IS NOT NULL;`), 't');
    });
  }
});

test('a locked S1 prepare still allows independent batch history to retire', { skip: !database }, async () => {
  sql(`INSERT INTO tammarpg.lane(lane_id) VALUES (801);
    SELECT tammarpg.enqueue_once(801,'00000000-0000-4000-8000-000000000801','history');
    SELECT tammarpg.ack_once(event_id,receipt) FROM tammarpg.consume_once(801);
    UPDATE tammarpg.once_job SET acked_at=now()-interval '26 hours' WHERE lane_id=801;`);
  await withLock('SELECT pg_advisory_xact_lock(170525,103);', () => {
    sql('CALL tammarpg.cron_maintenance(1,6,24,1);');
    assert.equal(sql('SELECT count(*) FROM tammarpg.once_job WHERE lane_id=801;'), '0');
  });
});

test('a locked sleep route leaves the next group eligible', { skip: !database }, async () => {
  sql(`INSERT INTO tammarpg.lane(lane_id) VALUES (802),(803);
    SELECT tammarpg.create_group('retention.first');
    SELECT tammarpg.create_group('retention.next');
    SELECT tammarpg.attach_group(802,'retention.first');
    SELECT tammarpg.attach_group(803,'retention.next');
    SELECT tammarpg.set_group_hibernation('retention.first',interval '0');
    SELECT tammarpg.set_group_hibernation('retention.next',interval '0');
    SELECT tammarpg.pause_group('retention.first');
    SELECT tammarpg.pause_group('retention.next');`);
  await withLock('SELECT lane_id FROM tammarpg.lane WHERE lane_id=802 FOR KEY SHARE;', () => {
    sql('CALL tammarpg.cron_groups();');
    assert.equal(sql('SELECT hibernate FROM tammarpg.lane WHERE lane_id=802;'), 'f');
    assert.equal(sql('SELECT hibernate FROM tammarpg.lane WHERE lane_id=803;'), 't');
  });
  // Exercise the route change after discovery has already selected it.
  sql(`UPDATE tammarpg.group_timer SET scan_due=NULL WHERE group_key='retention.first';
    UPDATE tammarpg.lane SET hibernate_run=now()-interval '1 second' WHERE lane_id=802;`);
  await withLock('SELECT lane_id FROM tammarpg.lane WHERE lane_id=802 FOR KEY SHARE;', () => {
    sql('CALL tammarpg.cron_groups();');
    assert.equal(sql('SELECT hibernate FROM tammarpg.lane WHERE lane_id=802;'), 'f');
  });
});
