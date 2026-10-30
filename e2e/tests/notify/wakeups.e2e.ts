// Wake-ups (E07): every transition that makes work claimable notifies its queue's shard channel,
// once per transaction, without a payload; no other transition does (contract, "Notifications").

import { expect, test } from '../../fixtures/index.ts';
import { BOOM, Engine } from '../engine/helpers.ts';
import { ALL_WAKE_CHANNELS, countByChannel, Listener, wakeChannels } from './helpers.ts';

const one = (channel: string | undefined) => [{ channel, payload: '' }];

async function readyCount(e: Engine, queue: string): Promise<number> {
  const row = await e.one<{ n: number }>("select count(*)::int as n from ripresa.tasks where queue = $1 and state = 'ready'", [queue]);
  return row.n;
}

test('an enqueue wakes its queue shard once per transaction, for one task or a batch of 100', async ({ db }) => {
  const e = await Engine.open(db);
  const listener = await Listener.open(db, ALL_WAKE_CHANNELS);
  const q = (await wakeChannels(db, ['q'])).get('q');
  expect(q).toMatch(/^ripresa_wake_([0-9]|[1-5][0-9]|6[0-3])$/);

  await e.enqueue('q', 'job', { n: 1 });
  expect(await listener.drain(e.client)).toEqual(one(q));

  const items = Array.from({ length: 100 }, (_, i) => ({ queue: 'q', task: 'job', payload: { i } }));
  expect(await e.query('select * from ripresa_v1.enqueue_many($1)', [JSON.stringify(items)])).toHaveLength(100);
  expect(await listener.drain(e.client)).toEqual(one(q));

  // Several enqueues in one transaction, one inside a released savepoint: still one.
  await e.query('begin');
  await e.enqueue('q', 'job', { n: 2 });
  await e.query('savepoint a');
  await e.enqueue('q', 'job', { n: 3 });
  await e.query('release savepoint a');
  await e.enqueue('q', 'job', { n: 4 });
  await e.query('commit');
  expect(await listener.drain(e.client)).toEqual(one(q));

  // A rolled-back enqueue sends nothing, and neither does a delayed one.
  await e.query('begin');
  await e.enqueue('q', 'job', {});
  await e.query('rollback');
  await e.enqueue('q', 'job', {}, { delay_ms: 60_000 });
  expect(await listener.drain(e.client)).toEqual([]);

  // A batch of 120 tasks over 40 queues: one notification per distinct shard.
  const queues = Array.from({ length: 40 }, (_, i) => `q${i}`);
  const shards = [...new Set((await wakeChannels(db, queues)).values())].sort();
  const batch = queues.flatMap((queue) => [0, 1, 2].map((i) => ({ queue, task: 'job', payload: { i } })));
  await e.query('select * from ripresa_v1.enqueue_many($1)', [JSON.stringify(batch)]);
  const notes = await listener.drain(e.client);
  console.log(`enqueue_many of 120 tasks over 40 queues: ${notes.length} notifications for ${shards.length} shards`);
  expect(Object.values(countByChannel(notes)).every((n) => n === 1)).toBe(true);
  expect(notes.map((n) => n.channel).sort()).toEqual(shards);
  expect(notes.every((n) => n.payload === '')).toBe(true);
});

test('tick promoting due tasks wakes their shard once, and nothing wakes before they are due', async ({ db }) => {
  const e = await Engine.open(db);
  const listener = await Listener.open(db, ALL_WAKE_CHANNELS);
  const q = (await wakeChannels(db, ['q'])).get('q');
  const items = Array.from({ length: 250 }, (_, i) => ({ queue: 'q', task: 'job', payload: { i }, options: { delay_ms: 60_000 } }));
  await e.query('select * from ripresa_v1.enqueue_many($1)', [JSON.stringify(items)]);
  await e.tick();
  expect(await listener.drain(e.client)).toEqual([]);
  expect(await readyCount(e, 'q')).toBe(0);

  // tick promotes within its work budget, so a slow machine may need several ticks for 250 rows:
  // drive it until every task is ready, and check each tick transaction on its own: exactly one
  // wake-up for the shard when it promoted something, none when it promoted nothing.
  await e.advance(60_000);
  let ticks = 0;
  let promoted = 0;
  while ((await readyCount(e, 'q')) < 250) {
    if (++ticks > 50) throw new Error(`250 due tasks not promoted after 50 ticks (${promoted} so far)`);
    const { report } = await e.tick(10_000);
    const n = Number(report.promote?.promoted ?? 0);
    promoted += n;
    expect(await listener.drain(e.client)).toEqual(n > 0 ? one(q) : []);
  }
  expect(promoted).toBe(250);
  console.log(`250 due tasks promoted by ${ticks} tick(s), one wake-up per promoting tick`);
});

test('a retry that becomes ready wakes its shard: at once, when tick promotes it, or after a lost lease', async ({ db }) => {
  const e = await Engine.open(db);
  await e.putQueue('now', { default_retry: { kind: 'fixed', delay_ms: 0 } });
  await e.putQueue('later', { default_retry: { kind: 'fixed', delay_ms: 5_000 } });
  const ch = await wakeChannels(db, ['now', 'later']);
  await e.enqueue('now', 'job', {});
  await e.enqueue('later', 'job', {});
  const listener = await Listener.open(db, ALL_WAKE_CHANNELS);

  const a = await e.claimOne('now');
  expect(await listener.drain(e.client)).toEqual([]);
  expect((await e.fail(a)).status).toBe('retry_scheduled');
  expect(await listener.drain(e.client)).toEqual(one(ch.get('now')));

  const b = await e.claimOne('later');
  expect((await e.fail(b)).status).toBe('retry_scheduled');
  expect(await listener.drain(e.client)).toEqual([]);
  await e.advance(5_000);
  await e.tick();
  expect(await readyCount(e, 'later')).toBe(1);
  expect(await listener.drain(e.client)).toEqual(one(ch.get('later')));

  // A lease that expires: tick reaps it and the immediate retry is ready.
  await e.claimOne('now', { leaseMs: 1_000 });
  await e.advance(1_000);
  await e.tick();
  expect(await readyCount(e, 'now')).toBe(1);
  expect(await listener.drain(e.client)).toEqual(one(ch.get('now')));
});

test('a release, a resume, an elapsed sleep, an unpause and a resolved wait each wake the shard once', async ({ db, invariants }) => {
  invariants.optOut('moves a claimed task to waiting and back to ready by hand, standing in for E06, which leaves its attempt running', ['I1']);
  const e = await Engine.open(db);
  const q = (await wakeChannels(db, ['q'])).get('q');
  for (let i = 0; i < 4; i++) await e.enqueue('q', 'job', { i });
  const listener = await Listener.open(db, ALL_WAKE_CHANNELS);
  const [a, b, c, d] = await e.claim('q', { limit: 4 });
  if (a === undefined || b === undefined || c === undefined || d === undefined) throw new Error('expected 4 claims');

  expect(await e.release(a)).toBe('ok');
  expect(await listener.drain(e.client)).toEqual(one(q));

  expect((await e.fail(b, BOOM, false)).status).toBe('failed');
  expect(await listener.drain(e.client)).toEqual([]);
  expect(await e.one('select ripresa_v1.resume($1) as s', [b.task_id])).toEqual({ s: 'resumed' });
  expect(await listener.drain(e.client)).toEqual(one(q));

  // A sleep whose wake_at has already passed makes the task ready at once.
  const past = new Date(e.now.getTime() - 1_000).toISOString();
  expect((await e.sleep(c, 0, 'nap', { wakeAt: past })).status).toBe('suspended');
  expect(await listener.drain(e.client)).toEqual(one(q));

  // A paused queue's ready tasks become claimable when it's unpaused.
  await e.putQueue('q', { paused: true });
  expect(await listener.drain(e.client)).toEqual([]);
  await e.putQueue('q', { paused: false });
  expect(await listener.drain(e.client)).toEqual(one(q));

  // waiting -> ready, as E06's wait functions will do it: the trigger covers functions that
  // don't exist yet. Going to waiting sends nothing.
  await db.query(
    `with l as (delete from ripresa.leases where task_id = $1)
     update ripresa.tasks set state = 'waiting', worker_id = null, lease_token = null where id = $1`,
    [d.task_id],
  );
  expect(await listener.drain(e.client)).toEqual([]);
  await db.query("update ripresa.tasks set state = 'ready' where id = $1", [d.task_id]);
  expect(await listener.drain(e.client)).toEqual(one(q));
});

test('transitions that make nothing claimable send no wake-up', async ({ db }) => {
  const e = await Engine.open(db);
  for (let i = 0; i < 6; i++) await e.enqueue('q', 'job', { i });
  const later = await e.enqueue('q', 'job', {}, { delay_ms: 60_000 });
  const listener = await Listener.open(db, ALL_WAKE_CHANNELS);

  await e.query("select ripresa_v1.register_worker($1, '{}')", ['00000000-0000-4000-8000-00000000000a']);
  await e.query('select ripresa_v1.heartbeat_worker($1)', ['00000000-0000-4000-8000-00000000000a']);
  const claimed = await e.claim('q', { limit: 6 });
  expect(claimed).toHaveLength(6);
  const [a, b, c, d, f, g] = claimed;
  if (!a || !b || !c || !d || !f || !g) throw new Error('expected 6 claims');
  expect((await e.renew(claimed)).every((r) => r.status === 'ok')).toBe(true);
  expect((await e.putCheckpoint(a, 0, 'step', 's', { ok: true })).status).toBe('stored');
  expect(await e.complete(a, { done: true })).toBe('ok');
  expect((await e.fail(b, BOOM, false)).status).toBe('failed');
  expect((await e.fail(c)).status).toBe('retry_scheduled');
  expect((await e.sleep(d, 0, 'nap', { delayMs: 60_000 })).status).toBe('suspended');
  expect(await e.cancel(f.task_id)).toBe('cancel_requested');
  expect(await e.acknowledgeCancel(f)).toBe('cancelled');
  expect(await e.quarantine(g)).toBe('quarantined');
  expect(await e.cancel(later)).toBe('cancelled');
  await e.putQueue('q', { paused: true, retention_ms: 1000 });
  await e.tick();
  expect(await listener.drain(e.client)).toEqual([]);
});
