// Wake arming, the producer's side (docs/design/wake-arming.md, section 3; 600_notify.sql): a
// transaction that makes work claimable notifies a shard only while a worker of it holds the arm
// key. Its decision, taken once per shard just before commit, tries that key shared and keeps it
// to the end of the transaction when no worker is armed. Workers here are bare sessions holding
// the key, as wake_arm leaves them; listeners that don't arm count what producers send.

import type pg from 'pg';

import { expect, test } from '../../fixtures/index.ts';
import { Engine } from '../engine/helpers.ts';
import { ALL_WAKE_CHANNELS, armShards, countByChannel, Listener, shardOf, wakeChannels } from './helpers.ts';

/** Whether `client` can take the shard's arm right now (and gives it back at once if so). */
async function canArm(client: pg.Client, channel: string): Promise<boolean> {
  const row = (
    await client.query<{ got: boolean }>(
      'select pg_try_advisory_lock(ripresa.lock_space(), 1000 + $1) as got',
      [shardOf(channel)],
    )
  ).rows[0];
  if (row?.got) await client.query('select pg_advisory_unlock(ripresa.lock_space(), 1000 + $1)', [shardOf(channel)]);
  return row?.got ?? false;
}

test('a busy system sends nothing: with no worker armed, no transition into ready notifies', async ({ db }) => {
  const e = await Engine.open(db);
  await e.putQueue('now', { default_retry: { kind: 'fixed', delay_ms: 0 } });
  const listener = await Listener.open(db, ALL_WAKE_CHANNELS, { arm: false });

  // Every kind of producer: enqueues (one task, a batch over many shards, a delayed one tick
  // promotes), a release, an immediate retry, a resume, an unpause.
  await e.enqueue('q', 'job', { n: 1 });
  const batch = Array.from({ length: 120 }, (_, i) => ({ queue: `q${i % 40}`, task: 'job', payload: { i } }));
  await e.query('select * from ripresa_v1.enqueue_many($1)', [JSON.stringify(batch)]);
  await e.enqueue('q', 'job', {}, { delay_ms: 1_000 });
  await e.advance(1_000);
  await e.tick();
  expect(await e.release(await e.claimOne('q'))).toBe('ok');
  await e.enqueue('now', 'job', {});
  expect((await e.fail(await e.claimOne('now'))).status).toBe('retry_scheduled');
  const doomed = await e.claimOne('q');
  expect((await e.fail(doomed, undefined, false)).status).toBe('failed');
  expect(await e.one('select ripresa_v1.resume($1) as s', [doomed.task_id])).toEqual({ s: 'resumed' });
  await e.putQueue('q', { paused: true });
  await e.putQueue('q', { paused: false });

  const notes = await listener.drain(e.client);
  console.log(`a busy workload with no worker armed: ${notes.length} wake-ups`);
  expect(notes).toEqual([]);
});

test('an armed shard is notified at the commit, once per transaction, and no other shard is', async ({ db }) => {
  const e = await Engine.open(db);
  const names = Array.from({ length: 20 }, (_, i) => `queue-${i}`);
  const map = await wakeChannels(db, names);
  const armed = 'queue-0';
  const other = names.find((n) => map.get(n) !== map.get(armed)) ?? '';
  const channel = map.get(armed) ?? '';
  const worker = await db.session();
  expect(await armShards(worker, [channel])).toBe(true);
  const listener = await Listener.open(db, ALL_WAKE_CHANNELS, { arm: false });

  await e.query('begin');
  await e.enqueue(armed, 'job', { n: 1 });
  await e.enqueue(other, 'job', { n: 2 });
  await e.enqueue(armed, 'job', { n: 3 });
  // Nothing is sent before the commit.
  expect(await listener.drain(worker)).toEqual([]);
  await e.query('commit');
  expect(await listener.drain(worker)).toEqual([{ channel, payload: '' }]);

  // Once the worker gives the arm up, the shard is silent again.
  await worker.query('select pg_advisory_unlock(ripresa.lock_space(), 1000 + $1)', [shardOf(channel)]);
  await e.enqueue(armed, 'job', { n: 4 });
  expect(await listener.drain(worker)).toEqual([]);
});

test('a producer holds its shard key from its decision to its end, and a rollback sends nothing', async ({ db }) => {
  const e = await Engine.open(db);
  const channel = (await wakeChannels(db, ['q'])).get('q') ?? '';
  const worker = await db.session();
  const listener = await Listener.open(db, ALL_WAKE_CHANNELS, { arm: false });

  // No worker armed: the decision takes the key shared, and no worker can arm until the end.
  await e.query('begin');
  await e.enqueue('q', 'job', { n: 1 });
  expect(await canArm(worker, channel)).toBe(true); // the decision is deferred to the commit
  await e.query('set constraints all immediate'); // ... or taken now, as an application may ask
  expect(await canArm(worker, channel)).toBe(false);
  await e.query('rollback');
  expect(await canArm(worker, channel)).toBe(true);
  expect(await e.query("select id from ripresa.tasks where state = 'ready'")).toEqual([]);

  // A worker armed: the decision notifies, and the rollback drops the notification with the rows.
  expect(await armShards(worker, [channel])).toBe(true);
  await e.query('begin');
  await e.enqueue('q', 'job', { n: 2 });
  await e.query('set constraints all immediate');
  await e.query('rollback');
  expect(await listener.drain(e.client)).toEqual([]);
});

test('enqueue_many decides once per shard, and an armed listener hears each shard once', async ({ db }) => {
  const e = await Engine.open(db);
  const listener = await Listener.open(db, ALL_WAKE_CHANNELS);
  const queues = Array.from({ length: 40 }, (_, i) => `q${i}`);
  const shards = [...new Set((await wakeChannels(db, queues)).values())].sort();
  await e.query("set track_functions = 'pl'");
  // The backend's pending call count: it isn't reset per transaction (PostgreSQL 15 and later keep
  // counting until a flush, which never happens inside a transaction block), hence the difference.
  const calls = async () =>
    (await e.one<{ n: number }>("select coalesce(pg_stat_get_xact_function_calls('ripresa.wake_decide(text)'::regprocedure), 0)::int as n")).n;
  const decisions = async (items: unknown[]) => {
    await e.query('begin');
    const before = await calls();
    await e.query('select * from ripresa_v1.enqueue_many($1)', [JSON.stringify(items)]);
    // The deferred decisions run now instead of at the commit, so this transaction counts them.
    await e.query('set constraints all immediate');
    const after = await calls();
    await e.query('commit');
    return after - before;
  };

  // 1,000 tasks of one queue: one decision, not one per row.
  expect(await decisions(Array.from({ length: 1000 }, (_, i) => ({ queue: 'q0', task: 'job', payload: { i } })))).toBe(1);
  expect(await listener.drain(e.client)).toEqual([{ channel: (await wakeChannels(db, ['q0'])).get('q0'), payload: '' }]);

  // 120 tasks over 40 queues: one decision per distinct shard.
  const batch = queues.flatMap((queue) => [0, 1, 2].map((i) => ({ queue, task: 'job', payload: { i } })));
  expect(await decisions(batch)).toBe(shards.length);
  const notes = await listener.drain(e.client);
  console.log(`enqueue_many of 120 tasks over 40 queues: ${notes.length} decisions and wake-ups for ${shards.length} shards`);
  expect(Object.values(countByChannel(notes)).every((n) => n === 1)).toBe(true);
  expect(notes.map((n) => n.channel).sort()).toEqual(shards);
});
