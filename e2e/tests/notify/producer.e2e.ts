// Wake arming, the producer's side (docs/design/wake-arming.md, section 3; 600_notify.sql): a
// transaction that makes work claimable notifies a shard only while a worker of it holds the arm
// key. Its decision, taken once per shard just before commit, tries that key shared and keeps it
// to the end of the transaction when no worker is armed. Workers here are bare sessions holding
// the key, as wake_arm leaves them; listeners that don't arm count what producers send.

import type pg from 'pg';

import { expect, test } from '../../fixtures/index.ts';
import { Engine } from '../engine/helpers.ts';
import { quoteIdent, withRoles } from '../security/helpers.ts';
import { ALL_WAKE_CHANNELS, armShards, countByChannel, Listener, shardOf, wakeChannels } from './helpers.ts';
import { JOB, WakeListener } from './wake.ts';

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

  // S-1: a session that holds the arm without being a worker (any session can, T29) is a sentinel
  // that never hands over. A worker that finds it armed covers; when that session lets go, nothing
  // hands over and the producers stay silent, so the covered worker's work waits for its safety
  // poll, as behind a dead sentinel (wake-arming.md, section 5).
  const covered = await WakeListener.open(db, [{ queue: armed, capabilities: [{ task: 'mail', version: 1 }] }], [channel]);
  expect(await armShards(worker, [channel])).toBe(true);
  expect(await covered.arm([channel])).toEqual([{ channel, key: 'cover', state: 'covered' }]);
  await worker.query('select pg_advisory_unlock(ripresa.lock_space(), 1000 + $1)', [shardOf(channel)]);
  await e.enqueue(armed, 'mail', {});
  await covered.settle(e.client);
  expect(covered.take(channel)).toEqual({ work: false, handover: false });
  expect(await listener.drain(worker)).toEqual([]);
  // The safety poll's check finds the work.
  expect(await covered.check([channel])).toEqual([{ channel, state: 'work' }]);
  expect(await covered.release()).toEqual([]);
});

test("N-1: marks of another transaction, or a session's leftover, skip none of its decisions: ripresa.wake_marks counts only after its transaction's id", async ({ db }) => {
  const e = await Engine.open(db);
  await e.putQueue('q7', {});
  const channel = (await wakeChannels(db, ['q7'])).get('q7') ?? '';
  const s = shardOf(channel) ?? -1;
  const listener = await Listener.open(db, [channel]);
  // The review's probe H, in every shape a mark has had (round 3's per shard, round 4's per queue,
  // and another transaction's id before it), set at session level.
  const earlier = (await e.one<{ x: string }>('select pg_current_xact_id()::text as x')).x;
  for (const marks of [`,${s},`, `,q7=${s},`, `${earlier},q7=${s},`]) {
    await e.query("select set_config('ripresa.wake_marks', $1, false)", [marks]);
    await e.enqueue('q7', 'job', { marks });
    expect(await listener.drain(e.client), marks).toEqual([{ channel, payload: '' }]);
  }
  // Set in the transaction before its first row, with another transaction's id, too.
  await e.query('begin');
  await e.query("select set_config('ripresa.wake_marks', $1, true)", [`${earlier},q7=${s},`]);
  await e.enqueue('q7', 'job', {});
  await e.query('commit');
  expect(await listener.drain(e.client)).toEqual([{ channel, payload: '' }]);
  await e.query('reset ripresa.wake_marks');
});

test('F2: a transaction that writes marks with its own id skips its own decision, deliberately, and only the poll recovers it', async ({ db }) => {
  const e = await Engine.open(db);
  await e.putQueue('q7', {});
  const channel = (await wakeChannels(db, ['q7'])).get('q7') ?? '';
  const s = shardOf(channel) ?? -1;
  const w = await WakeListener.open(db, [{ queue: 'q7', capabilities: JOB }], [channel]);
  expect(await w.arm([channel])).toEqual([{ channel, key: 'arm', state: 'armed' }]);
  await e.query('begin');
  const own = (await e.one<{ x: string }>('select pg_current_xact_id()::text as x')).x;
  await e.query("select set_config('ripresa.wake_marks', $1, true)", [`${own},q7=${s},`]);
  await e.enqueue('q7', 'job', {});
  await e.query('commit');
  // The armed sentinel hears nothing, and its safety poll's check finds the work.
  await w.settle(e.client);
  expect(w.take(channel)).toEqual({ work: false, handover: false });
  expect(await w.check([channel])).toEqual([{ channel, state: 'work' }]);
  expect(await w.release()).toEqual([]);
  // Arming again finds the work at once, as the worker's poll does.
  expect(await w.arm([channel])).toEqual([{ channel, key: 'arm', state: 'work' }]);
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

test('enqueue_many decides once per shard: one deferred trigger and one key per shard, then one wake-up per armed shard', async ({ db }) => {
  const e = await Engine.open(db);
  const queues = Array.from({ length: 40 }, (_, i) => `q${i}`);
  const shards = [...new Set((await wakeChannels(db, queues)).values())].sort();
  const shardNumbers = shards.map((c) => shardOf(c) ?? -1).sort((x, y) => x - y);
  const q0 = shardOf((await wakeChannels(db, ['q0'])).get('q0') ?? '');
  await e.query("set track_functions = 'pl'");
  // The backend's pending call count isn't reset per transaction (PostgreSQL 15 and later count
  // until a flush, which never happens inside a transaction block): hence the difference.
  const calls = async () =>
    (await e.one<{ n: number }>("select coalesce(pg_stat_get_xact_function_calls('ripresa.notify_ready()'::regprocedure), 0)::int as n")).n;
  const decide = async (items: unknown[]) => {
    await e.query('begin');
    const before = await calls();
    await e.query('select * from ripresa_v1.enqueue_many($1)', [JSON.stringify(items)]);
    // The deferred decisions run now instead of at the commit, so this transaction sees them.
    await e.query('set constraints all immediate');
    const decisions = (await calls()) - before;
    const keys = await e.query<{ shard: number }>(
      `select (objid::bigint - 1000)::int as shard from pg_locks
        where pid = pg_backend_pid() and locktype = 'advisory' and classid = ripresa.lock_space()::oid and mode = 'ShareLock'
        order by 1`,
    );
    await e.query('commit');
    return { decisions, keys: keys.map((k) => k.shard) };
  };
  const one = Array.from({ length: 1000 }, (_, i) => ({ queue: 'q0', task: 'job', payload: { i } }));
  const batch = queues.flatMap((queue) => [0, 1, 2].map((i) => ({ queue, task: 'job', payload: { i } })));

  // No worker armed: 1,000 tasks of one queue queue one decision, not one per row, and it keeps the
  // shard's key shared; 120 tasks over 40 queues, one per distinct shard.
  expect(await decide(one)).toEqual({ decisions: 1, keys: [q0] });
  expect(await decide(batch)).toEqual({ decisions: shards.length, keys: shardNumbers });

  // Every shard armed: each decision notifies instead, and takes no key; one wake-up per shard.
  const listener = await Listener.open(db, ALL_WAKE_CHANNELS);
  expect(await decide(batch)).toEqual({ decisions: shards.length, keys: [] });
  const notes = await listener.drain(e.client);
  console.log(`enqueue_many of 120 tasks over 40 queues: ${notes.length} decisions and wake-ups for ${shards.length} shards`);
  expect(Object.values(countByChannel(notes)).every((n) => n === 1)).toBe(true);
  expect(notes.map((n) => n.channel).sort()).toEqual(shards);
});

test('the decision runs at commit under the role that made the work ready: a producer, a worker, an administrator', async ({ db }) => {
  const channel = (await wakeChannels(db, ['q'])).get('q') ?? '';
  const listener = await Listener.open(db, [channel]);
  await withRoles(db, ['producer', 'worker', 'administrator'], async (roles) => {
    await db.query('select * from ripresa_v1.configure_grants($1)', [
      JSON.stringify({ producer: [roles.producer], worker: [roles.worker], administrator: [roles.administrator] }),
    ]);
    const s = await db.session();
    const as = async (role: string) => s.query(`set session authorization ${quoteIdent(roles[role] ?? '')}`);
    // Each transaction makes work ready, so its decision runs at its commit, outside the
    // ripresa_v1 function, as the session's role, which can't use the ripresa schema.
    await as('producer');
    await s.query("select task_id from ripresa_v1.enqueue('q', 'job', '{}')");
    await as('worker');
    const lease = (await s.query<{ task_id: string; epoch: string; lease_token: string }>(
      "select * from ripresa_v1.claim(gen_random_uuid(), 'q', '[{\"task\": \"job\", \"version\": 1}]', 1, null)",
    )).rows[0];
    expect((await s.query('select ripresa_v1.release($1, $2, $3) as status', [lease?.task_id, lease?.epoch, lease?.lease_token])).rows).toEqual([
      { status: 'ok' },
    ]);
    await as('administrator');
    await s.query(`select * from ripresa_v1.put_queue('q', '{"paused": true}')`);
    await s.query(`select * from ripresa_v1.put_queue('q', '{"paused": false}')`);
    await s.query('reset session authorization');
  });
  expect(await listener.drain(db.pool)).toEqual([0, 1, 2].map(() => ({ channel, payload: '' })));
});
