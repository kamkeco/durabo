// Wake shards are assigned, not hashed (epics/STATUS.md, "Wake-up shards are assigned, not
// hashed"; docs/design/wake-arming.md, section 1; 600_notify.sql): a queue name takes the next of
// the 64 shards when its queue is created, or when queue_channels is first asked for it, and keeps
// it. Every place that maps a queue to a shard reads the stored one: queue_channels, the
// producer's deferred decision (whose constants are written out, checked here against
// lock_space() and the stored shards), and wake_arm's and wake_check's test.

import { expect, test } from '../../fixtures/index.ts';
import { callBuffers } from '../claims/helpers.ts';
import { Engine } from '../engine/helpers.ts';
import { sqlError } from '../security/helpers.ts';
import { ALL_WAKE_CHANNELS, Listener, shardOf, wakeChannels } from './helpers.ts';
import { JOB, WakeListener } from './wake.ts';

const names = (n: number, prefix = 'tenant') => Array.from({ length: n }, (_, i) => `${prefix}-${i}.jobs`);

test('each new queue takes the next of the 64 shards: 64 queues on 64 distinct shards, in turn, and the 65th shares one', async ({ db }) => {
  const e = await Engine.open(db);
  const queues = names(65);
  // Created by put_queue, by a first enqueue, or named to queue_channels before either: each takes
  // the next shard, and a queue created after queue_channels named it keeps the shard it was given.
  for (const q of queues.slice(0, 32)) await e.putQueue(q, {});
  for (const q of queues.slice(32, 48)) await e.enqueue(q, 'job', {});
  const early = await wakeChannels(db, queues.slice(48, 64));
  for (const q of queues.slice(48, 64)) await e.putQueue(q, { paused: false });
  const map = await wakeChannels(db, queues.slice(0, 64));
  for (const q of queues.slice(48, 64)) expect(map.get(q)).toBe(early.get(q));
  expect([...map.values()].sort()).toEqual([...ALL_WAKE_CHANNELS].sort());
  const turns = queues.slice(0, 64).map((q) => shardOf(map.get(q) ?? '') ?? -1);
  expect(turns.slice(1).every((s, i) => s === ((turns[i] ?? -1) + 1) % 64)).toBe(true);
  // Configuring an existing queue takes no turn.
  for (const q of queues.slice(0, 8)) await e.putQueue(q, { paused: true });
  // The 65th shares the shard whose turn comes round again, the first queue's.
  const last = queues[64] ?? '';
  await e.enqueue(last, 'job', {});
  expect((await wakeChannels(db, [last])).get(last)).toBe(map.get(queues[0] ?? ''));
});

test('queues created at once take distinct shards, even once a rolled-back assignment has run the turns past the names (review 4, F1)', async ({ db }) => {
  const shard = async (name: string) =>
    (await db.one<{ shard: number }>('select shard from ripresa.wake_queue_shards where queue = $1', [name])).shard;
  const [s1, s2] = [await db.session(), await db.session()];
  // Two sessions each create a queue in an open transaction, then both commit: neither reads the
  // other's assignment, which isn't committed when it chooses.
  const atOnce = async (a: string, b: string) => {
    await s1.query('begin');
    await s2.query('begin');
    await s1.query('select * from ripresa_v1.put_queue($1)', [a]);
    await s2.query('select * from ripresa_v1.put_queue($1)', [b]);
    await s1.query('commit');
    await s2.query('commit');
    return [await shard(a), await shard(b)];
  };
  const rolledBack = async (names: string[]) => {
    await s1.query('begin');
    const rows = (await s1.query<{ channel: string }>('select channel from ripresa_v1.queue_channels($1)', [names])).rows;
    await s1.query('rollback');
    return rows.map((r) => shardOf(r.channel));
  };

  // P1: on a fresh install, two at once take shards 0 and 1.
  expect(await atOnce('a1', 'b1')).toEqual([0, 1]);
  // P3: a name asked of queue_channels in a transaction that rolled back had shard 2 and leaves it
  // free, but the next name takes the shard at its own turn, past the hole.
  expect(await rolledBack(['r1'])).toEqual([2]);
  await db.query(`select * from ripresa_v1.put_queue('e1')`);
  expect(await shard('e1')).toBe(3);
  // P2: 63 names rolled back run the turns round to e1's shard, which is taken. The first of two
  // queues created at once passes it for the next free shard, 4, which is the second's own turn's:
  // without the assignment key both took 4. Now the second finds 4's key held and takes 5.
  expect(await rolledBack(names(63, 'gone'))).toHaveLength(63);
  expect(await atOnce('c1', 'c2')).toEqual([4, 5]);
  // P2b: one after the other, the next two take the next free shards.
  await db.query(`select * from ripresa_v1.put_queue('c3')`);
  await db.query(`select * from ripresa_v1.put_queue('c4')`);
  expect([await shard('c3'), await shard('c4')]).toEqual([6, 7]);
  // Nothing holds an assignment key once its transaction has ended.
  expect(
    await db.one<{ n: number }>(
      `select count(*)::int as n from pg_locks
        where locktype = 'advisory' and database = (select oid from pg_database where datname = current_database())
          and classid::bigint = ripresa.lock_space() and objid::bigint between 1200 and 1263`,
    ),
  ).toEqual({ n: 0 });
});

test('assignments at SERIALIZABLE go by the turn alone: 30 pairs that each assign a new name at once all commit, a shard a name, and a turn on a held key takes the next free shard (section 1)', async ({ db }) => {
  const [s1, s2, s3] = [await db.session(), await db.session(), await db.session()];
  const failed: string[] = [];
  // Runs one statement of a transaction; false, with the failure noted, once one has failed.
  const step = async (s: typeof s1, tag: string, text: string, params: unknown[] = []) => {
    try {
      await s.query(text, params);
      return true;
    } catch (err) {
      failed.push(`${tag}: ${(err as { code?: string }).code ?? String(err)}`);
      await s.query('rollback');
      return false;
    }
  };
  // A pair: both transactions open at SERIALIZABLE, each assigns a new name (put_queue, or
  // queue_channels, a worker's first call), then both commit. When each read the 63 latest
  // assignments, it read the other's row, and one of the two failed with 40001 every time.
  for (let i = 0; i < 30; i++) {
    const assign = i % 2 === 0 ? 'select * from ripresa_v1.put_queue($1)' : 'select * from ripresa_v1.queue_channels(array[$1])';
    await s1.query('begin isolation level serializable');
    await s2.query('begin isolation level serializable');
    const ok1 = await step(s1, `pair ${i} a`, assign, [`ser-a${i}`]);
    const ok2 = await step(s2, `pair ${i} b`, assign, [`ser-b${i}`]);
    if (ok1) await step(s1, `pair ${i} a commit`, 'commit');
    if (ok2) await step(s2, `pair ${i} b commit`, 'commit');
  }
  expect(failed).toEqual([]);
  // Each name has one row and one shard, and no two share one: the turns ran 1 to 60.
  const pairs = await db.query<{ queue: string; shard: number }>(`select queue, shard from ripresa.wake_queue_shards where queue like 'ser-%'`);
  expect(pairs).toHaveLength(60);
  expect(new Set(pairs.map((r) => r.shard)).size).toBe(60);

  // 63 turns rolled back between two assignments at once bring the second's turn round to the
  // first's shard, whose assignment key the first holds: the second takes the next shard.
  await s1.query('begin isolation level serializable');
  expect(await step(s1, 'x', 'select * from ripresa_v1.put_queue($1)', ['ser-x'])).toBe(true);
  await s3.query('begin');
  await s3.query('select * from ripresa_v1.queue_channels($1)', [names(63, 'gone')]);
  await s3.query('rollback');
  await s2.query('begin isolation level serializable');
  expect(await step(s2, 'y', 'select * from ripresa_v1.put_queue($1)', ['ser-y'])).toBe(true);
  expect(await step(s1, 'x commit', 'commit')).toBe(true);
  expect(await step(s2, 'y commit', 'commit')).toBe(true);
  const xy = await db.query<{ queue: string; shard: number; turn: string }>(
    `select queue, shard, turn from ripresa.wake_queue_shards where queue in ('ser-x', 'ser-y') order by turn`,
  );
  const [x, y] = xy.map((r) => ({ shard: r.shard, turn: Number(r.turn) }));
  expect(x?.shard).toBe(((x?.turn ?? 0) - 1) % 64);
  expect((y?.turn ?? 0) - (x?.turn ?? 0)).toBe(64);
  expect(y?.shard).toBe(((x?.shard ?? 0) + 1) % 64);
  expect(failed).toEqual([]);
});

test('A2: an assignment that finds every candidate key held takes its first candidate without waiting, so two at once share a shard while 62 are free, and keep it after the key holder rolls back (section 1)', async ({ db }) => {
  const [a, b, c, e] = [await db.session(), await db.session(), await db.session(), await db.session()];
  const assign = (s: typeof a, queues: string[]) =>
    s.query<{ queue: string; channel: string }>('select queue, channel from ripresa_v1.queue_channels($1)', [queues]);
  const keysOf = async (s: typeof a) =>
    (
      await s.query<{ n: number }>(
        `select count(*)::int as n from pg_locks
          where pid = pg_backend_pid() and locktype = 'advisory' and granted
            and classid::bigint = ripresa.lock_space() and objid::bigint between 1200 and 1263`,
      )
    ).rows[0]?.n;
  // Astra's case (review 5, A2): 'seed' commits on shard 0 at turn 1. A transaction assigning 1,000
  // names holds all 64 assignment keys; 87 names rolled back bring the turns to 1,089, whose shard
  // is seed's.
  await assign(e, ['seed']);
  await a.query('begin');
  await assign(a, names(1000, 'bulk'));
  expect(await keysOf(a)).toBe(64);
  await e.query('begin');
  await assign(e, names(87, 'burn'));
  await e.query('rollback');
  // b and c each find every candidate's key held, and take their first candidate, shard 1: b's turn
  // is on seed's shard, so its first is the next, and c's turn is on shard 1. A lock_timeout turns
  // any wait for a key into an error: nothing waits.
  for (const s of [b, c]) {
    await s.query('begin');
    await s.query(`set local lock_timeout = '2s'`);
  }
  expect((await assign(b, ['b'])).rows).toEqual([{ queue: 'b', channel: 'ripresa_wake_1' }]);
  expect((await assign(c, ['c'])).rows).toEqual([{ queue: 'c', channel: 'ripresa_wake_1' }]);
  expect(await keysOf(b)).toBe(0);
  // The key holder rolls back, and both commit: three names on two shards, 62 free. A shared shard
  // costs latency, never a wake-up, so neither failed nor retried.
  await a.query('rollback');
  await b.query('commit');
  await c.query('commit');
  expect(await db.query('select queue, shard, turn::int as turn from ripresa.wake_queue_shards order by turn')).toEqual([
    { queue: 'seed', shard: 0, turn: 1 },
    { queue: 'b', shard: 1, turn: 1089 },
    { queue: 'c', shard: 1, turn: 1090 },
  ]);
});

test('two queue_channels calls at once that name the same new queues in opposite orders never deadlock, and each answers in its request order (review 4, F5)', async ({ db }) => {
  const [s1, s2] = [await db.session(), await db.session()];
  const channels = (s: typeof s1, queues: string[]) =>
    s.query<{ queue: string; channel: string }>('select queue, channel from ripresa_v1.queue_channels($1)', [queues]);
  // Each call is autocommit, as a worker's first call is. Every assignment's row stays locked to
  // the end of its call, and the other call's assignment of that name waits for it: in request
  // order the two calls each held a name the other waited for, and one failed with 40P01 after
  // deadlock_timeout, once in every round.
  const deadlocks: string[] = [];
  for (let round = 0; round < 40; round++) {
    const queues = Array.from({ length: 50 }, (_, i) => `n${round}_${i}`);
    const reversed = [...queues].reverse();
    const [a, b] = await Promise.allSettled([channels(s1, queues), channels(s2, reversed)]);
    for (const r of [a, b]) {
      if (r.status === 'rejected') deadlocks.push(`round ${round}: ${(r.reason as { code?: string }).code ?? String(r.reason)}`);
    }
    if (a.status === 'fulfilled' && b.status === 'fulfilled') {
      expect(a.value.rows.map((r) => r.queue)).toEqual(queues);
      expect(b.value.rows.map((r) => r.queue)).toEqual(reversed);
      const fromA = new Map(a.value.rows.map((r) => [r.queue, r.channel]));
      expect(b.value.rows.every((r) => fromA.get(r.queue) === r.channel)).toBe(true);
    }
  }
  expect(deadlocks).toEqual([]);
  // 2,000 names on 64 shards, still in turn: the 64 latest hold every shard.
  expect(
    await db.one<{ n: number }>(
      'select count(distinct shard)::int as n from (select shard from ripresa.wake_queue_shards order by turn desc limit 64) as l',
    ),
  ).toEqual({ n: 64 });
});

test('T30: names asked of queue_channels keep their rows and shards for good, at most 1,000 a call, and a refused call adds none', async ({ db }) => {
  const rows = async () => (await db.one<{ n: number }>('select count(*)::int as n from ripresa.wake_queue_shards')).n;
  const asked = names(1000, 'never');
  const first = await wakeChannels(db, asked);
  expect(await rows()).toBe(1000);
  expect(await sqlError(db.query('select * from ripresa_v1.queue_channels($1)', [names(1001, 'more')]))).toMatchObject({
    code: '22023',
  });
  expect(await rows()).toBe(1000);
  // None became a queue, and nothing prunes their names: asked again, each answers its shard.
  expect(await db.one<{ n: number }>('select count(*)::int as n from ripresa.queues')).toEqual({ n: 0 });
  expect(await wakeChannels(db, asked)).toEqual(first);
  expect(await rows()).toBe(1000);
});

test("a busy queue never holds back an idle queue's arm: two names the old hash put on one shard now have two", async ({ db }) => {
  const e = await Engine.open(db);
  const pair = await db.one<{ busy: string; idle: string }>(
    `with n as (select 'q-' || i as name, (hashtextextended('q-' || i, 0) & 9223372036854775807) % 64 as old
                from generate_series(0, 300) as i)
     select a.name as busy, b.name as idle from n as a join n as b on a.old = b.old and a.name < b.name
     order by a.name, b.name limit 1`,
  );
  await e.putQueue(pair.busy, {});
  await e.putQueue(pair.idle, {});
  const map = await wakeChannels(db, [pair.busy, pair.idle]);
  const busy = map.get(pair.busy) ?? '';
  const idle = map.get(pair.idle) ?? '';
  expect(busy).not.toBe(idle);

  // The busy queue's producer holds its shard's arm key shared, from its decision to its end (an
  // immediate decision here, in an open transaction).
  await e.query('begin');
  await e.enqueue(pair.busy, 'job', {});
  await e.query('set constraints all immediate');
  // The idle queue's worker arms at once and sleeps, instead of backing off until that commit...
  const w = await WakeListener.open(db, [{ queue: pair.idle, capabilities: JOB }], [idle]);
  expect(await w.arm([idle])).toEqual([{ channel: idle, key: 'arm', state: 'armed' }]);
  // ... and its producer's notification reaches it while the busy transaction is still open.
  await db.query(`select ripresa_v1.enqueue($1, 'job', '{}')`, [pair.idle]);
  await w.settle(db.pool);
  expect(w.take(idle)).toEqual({ work: true, handover: false });
  // Only the busy queue's own worker backs off.
  const b = await WakeListener.open(db, [{ queue: pair.busy, capabilities: JOB }], [busy]);
  expect(await b.arm([busy])).toEqual([{ channel: busy, key: null, state: 'retry' }]);
  await e.query('commit');
});

test('a queue deleted and created again keeps its shard: a worker that asked before hears it, and wake_arm finds its work', async ({ db }) => {
  const e = await Engine.open(db);
  for (const q of names(3)) await e.putQueue(q, {});
  const q = 'tenant-1.jobs';
  const channel = (await wakeChannels(db, [q])).get(q) ?? '';
  const w = await WakeListener.open(db, [{ queue: q, capabilities: JOB }], [channel]);
  // Nothing in the API deletes a queue: an operator's DELETE of one with no tasks. Queues created
  // meanwhile take the next shards, not this one's.
  await db.query('delete from ripresa.queues where name = $1', [q]);
  for (const other of names(2, 'later')) await e.putQueue(other, {});
  expect(await w.arm([channel])).toEqual([{ channel, key: 'arm', state: 'armed' }]);
  // Created again by its first enqueue: the same shard, and the armed worker is notified.
  await e.enqueue(q, 'job', {});
  await w.settle(db.pool);
  expect(w.take(channel)).toEqual({ work: true, handover: false });
  expect((await wakeChannels(db, [q])).get(q)).toBe(channel);
  expect(await w.release()).toEqual([]);
  expect(await w.arm([channel])).toEqual([{ channel, key: 'arm', state: 'work' }]);
  expect(await w.check([channel])).toEqual([{ channel, state: 'work' }]);
});

test("the deferred decision's written-out constants agree with lock_space() and the stored shards, on every shard", async ({ db }) => {
  const e = await Engine.open(db);
  const queues = names(64);
  for (const q of queues) await e.putQueue(q, {});
  const map = await wakeChannels(db, queues);
  const k = await db.one<{ space: string; arm: number }>('select ripresa.lock_space()::text as space, ripresa.wake_arm_key(0) as arm');
  for (const fn of ['notify_ready', 'notify_unpaused']) {
    const src = (await db.one<{ src: string }>(`select pg_get_functiondef('ripresa.${fn}()'::regprocedure) as src`)).src;
    expect(src).toContain(`pg_try_advisory_xact_lock_shared(${k.space}, ${k.arm} + `);
    expect(src).toContain(`pg_notify('ripresa_wake_' || `);
  }

  // No worker armed: each queue's decision takes its stored shard's arm key shared, and no other.
  for (const q of queues) {
    await e.query('begin');
    await e.enqueue(q, 'job', {});
    await e.query('set constraints all immediate');
    const keys = await e.query<{ key: string }>(
      `select classid::bigint || ':' || objid::bigint as key from pg_locks
        where pid = pg_backend_pid() and locktype = 'advisory' and mode = 'ShareLock'`,
    );
    expect(keys).toEqual([{ key: `${k.space}:${k.arm + (shardOf(map.get(q) ?? '') ?? -1)}` }]);
    await e.query('rollback');
  }

  // Every shard armed: one transaction readying a task on each queue notifies each stored channel
  // once, and an unpause notifies its queue's.
  const listener = await Listener.open(db, ALL_WAKE_CHANNELS);
  await e.query('select * from ripresa_v1.enqueue_many($1)', [JSON.stringify(queues.map((queue) => ({ queue, task: 'job', payload: {} })))]);
  expect((await listener.drain(e.client)).map((n) => n.channel).sort()).toEqual([...map.values()].sort());
  const fifth = queues[5] ?? '';
  await e.putQueue(fifth, { paused: true });
  await e.putQueue(fifth, { paused: false });
  expect(await listener.drain(e.client)).toEqual([{ channel: map.get(fifth), payload: '' }]);
});

test('an assignment reads the 63 latest, not every name: a queue created beside 3,000 costs what one beside 100 does, and the turns go on', async ({ db }) => {
  const add = (from: number, to: number) =>
    db.query(`insert into ripresa.queues (name, created_at, updated_at)
              select 'bulk-' || g, ripresa.now(), ripresa.now() from generate_series(${from}, ${to}) as g`);
  const s = await db.session();
  // An assignment's steady cost: the least of three calls, each rolled back, once the statistics
  // are fresh. A call that plans again (after an autoanalyze, or a cache flush under load) pays
  // catalog reads once: 57 more buffers after an ANALYZE, and once 805 in the full suite.
  const cost = async (name: string) => {
    await db.query('analyze ripresa.wake_queue_shards');
    const runs: number[] = [];
    for (let i = 0; i < 3; i++) runs.push(await callBuffers(s, `select ripresa.wake_assign('${name}-${i}')`));
    return Math.min(...runs);
  };
  await add(1, 100);
  const few = await cost('probe-a');
  await add(101, 3000);
  const many = await cost('probe-b');
  // Deeper indexes add a few buffers (10 here); counting every name read all its pages (44).
  expect(many - few).toBeLessThanOrEqual(20);
  // Still in turn: the 64 latest names hold the 64 shards.
  expect(
    await db.one<{ n: number }>(
      'select count(distinct shard)::int as n from (select shard from ripresa.wake_queue_shards order by turn desc limit 64) as l',
    ),
  ).toEqual({ n: 64 });
});
