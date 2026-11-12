// Rate limits in the claim (E09, contract: "Flow control (E09)", "Rate limits"; docs/design/rate-limits.md
// sections 2, 3a and 5; sql/ripresa/780_flow_rates.sql): every start spends a token of each bucket the
// task is under, after its slots; a task without a token is held by the bucket; joint admission; only
// a live task holds a bucket's room. The flow job's admission paths are round 2's: these tests admit
// with ripresa.flow_rate_admit, the joint admission they will call.

import { expect, test } from '../../fixtures/index.ts';
import { callBuffers, claimSql, lit, planProblems, statementPlans, T0 } from '../claims/helpers.ts';
import { type Claimed, Engine, sqlError } from '../engine/helpers.ts';
import { enqueueKeyed, lease, states } from './helpers.ts';

/** Bucket (queue, key)'s id ('' for the queue's own), or null before its first take. */
async function bucketId(e: Engine, key = '', queue = 'q'): Promise<string | null> {
  const rows = await e.query<{ id: string }>('select id::text from ripresa.flow_rates where queue = $1 and key = $2 and shard = 0', [queue, key]);
  return rows[0]?.id ?? null;
}

/** The bucket's available tokens now, with the queue's settings. */
async function tokens(e: Engine, key: string | null = null, queue = 'q'): Promise<number> {
  return (await e.one<{ n: number }>(
    `select (ripresa.flow_rate_state(q.name, coalesce($2, ''),
              case when $2::text is null then q.rate_limit else q.rate_limit_per_key end,
              case when $2::text is null then q.rate_interval_ms else q.rate_interval_ms_per_key end,
              case when $2::text is null then q.rate_burst else q.rate_burst_per_key end,
              ripresa.fence_now())).tokens as n
     from ripresa.queues as q where q.name = $1`,
    [queue, key],
  )).n;
}

/** The bucket's room now: its tokens less the rate-admitted tasks under it. */
async function room(e: Engine, key: string | null = null, queue = 'q'): Promise<number | null> {
  return (await e.one<{ n: number | null }>(
    `select (ripresa.flow_rate_room(q.name, coalesce($2, ''),
              case when $2::text is null then q.rate_limit else q.rate_limit_per_key end,
              case when $2::text is null then q.rate_interval_ms else q.rate_interval_ms_per_key end,
              case when $2::text is null then q.rate_burst else q.rate_burst_per_key end,
              ripresa.fence_now())).o_room as n
     from ripresa.queues as q where q.name = $1`,
    [queue, key],
  )).n;
}

/** Joint admission of bucket (queue, key)'s held tasks, as round 2's flow job will call it. */
async function admit(e: Engine, key = '', max = 100, queue = 'q'): Promise<number> {
  return (await e.one<{ n: number }>('select ripresa.flow_rate_admit($1, $2, ripresa.fence_now(), $3) as n', [queue, key, max])).n;
}

async function row(e: Engine, id: string): Promise<{ state: string; held_by: string | null; rate_admitted: boolean; flow_held: boolean }> {
  return e.one('select state, held_by::text, rate_admitted, flow_held from ripresa_test.tasks where id = $1', [id]);
}

/** Starts by attempts.started_at, in ms after the first. */
async function startTimes(e: Engine): Promise<number[]> {
  const rows = await e.query<{ ms: number }>(
    `select (extract(epoch from a.started_at - min(a.started_at) over ()) * 1000)::int as ms
     from ripresa.attempts as a order by a.started_at`,
  );
  return rows.map((r) => r.ms);
}

/** Whether every window of starts satisfies starts ≤ w·L/I + burst, multiplied out. */
function withinBound(ms: number[], limit: number, intervalMs: number, burst: number): boolean {
  for (let i = 0; i < ms.length; i++) {
    for (let j = i; j < ms.length; j++) {
      const w = (ms[j] as number) - (ms[i] as number);
      if ((j - i + 1) * intervalMs > limit * w + burst * intervalMs) return false;
    }
  }
  return true;
}

test.describe('rate limits in the claim', () => {
  test('burst then rate: 10 a second, burst 5, 20 tasks: 5 start at once, the rest are held by the bucket, then one each 100 ms', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { rate_limit: 10, rate_burst: 5 });
    const ids = await enqueueKeyed(e, 20, null);
    const first = await e.claim('q', { limit: 20 });
    expect(first.map((c) => c.task_id)).toEqual(ids.slice(0, 5));
    // Held, not retried: out of the ready structure, held by the bucket, and claims don't see them.
    const id = await bucketId(e);
    expect(await e.one("select count(*)::int as n from ripresa.tasks where state = 'held' and held_by = $1", [id])).toEqual({ n: 15 });
    expect(await e.claim('q', { limit: 20 })).toEqual([]);
    expect(await admit(e)).toBe(0);
    await e.advance(99);
    expect(await admit(e)).toBe(0);
    for (let k = 1; k <= 5; k++) {
      await e.advance(k === 1 ? 1 : 100);
      expect(await admit(e), `step ${k}`).toBe(1);
      expect((await e.claim('q', { limit: 20 })).map((c) => c.task_id), `step ${k}`).toEqual([ids[4 + k]]);
    }
    expect(withinBound(await startTimes(e), 10, 1000, 5)).toBe(true);
    expect(await startTimes(e)).toEqual([0, 0, 0, 0, 0, 100, 200, 300, 400, 500]);
  });

  test('spending: a release, a lost lease and a retry each make the next claim spend one more; a rolled-back claim spends none', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { rate_limit: 1, rate_interval_ms: 86_400_000, rate_burst: 10, default_retry: { kind: 'fixed', delay_ms: 0 } });
    await enqueueKeyed(e, 1, null);
    let c = await e.claimOne();
    expect(await tokens(e)).toBe(9);
    await e.release(lease(c));
    c = await e.claimOne();
    expect(await tokens(e)).toBe(8);
    await e.advance(11_000);
    await e.tick();
    c = await e.claimOne();
    expect(await tokens(e)).toBe(7);
    await e.fail(lease(c));
    await e.tick();
    const tat = await e.query('select tat::text from ripresa.flow_rates order by shard');
    await e.query('begin');
    c = await e.claimOne();
    await e.query('rollback');
    expect(await e.query('select tat::text from ripresa.flow_rates order by shard')).toEqual(tat);
    expect(await tokens(e)).toBe(7);
    c = await e.claimOne();
    expect(await tokens(e)).toBe(6);
    expect(Number(c.epoch)).toBe(4);
  });

  test('both limits: a task the slot limit stops spends no token; under both rates it is held by the queue\'s bucket first', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { max_running_per_key: 1, rate_limit: 10, rate_burst: 10 });
    const a = await enqueueKeyed(e, 2, 'a');
    expect((await e.claim('q', { limit: 10 })).map((c) => c.task_id)).toEqual([a[0]]);
    // a[1] parked on the key's slot limit, no token spent for it.
    expect(await tokens(e)).toBe(9);
    expect((await row(e, a[1] as string)).held_by).not.toBe(await bucketId(e));
    expect((await row(e, a[1] as string)).state).toBe('held');

    await e.putQueue('r', { rate_limit: 1, rate_burst: 1, rate_limit_per_key: 1, rate_burst_per_key: 1 });
    const b = await enqueueKeyed(e, 2, 'k', 'r');
    expect((await e.claim('r', { limit: 10 })).map((c) => c.task_id)).toEqual([b[0]]);
    expect(await row(e, b[1] as string)).toMatchObject({ state: 'held', held_by: await bucketId(e, '', 'r'), rate_admitted: false });
    expect(await tokens(e, null, 'r')).toBe(0);
    expect(await tokens(e, 'k', 'r')).toBe(0);
  });

  test("rate-only queues (Astra's S1): a rate with no slot option limits starts; a per-key rate limits keys, not keyless tasks", async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { rate_limit: 1, rate_burst: 1 });
    const ids = await enqueueKeyed(e, 2, null);
    const claimed = await e.claim('q', { limit: 2 });
    expect(claimed.map((c) => c.task_id)).toEqual([ids[0]]);
    expect(await states(e, ids)).toEqual(['running', 'held']);
    expect(await e.one("select count(*)::int as n from ripresa.flow_rates where queue = 'q'")).toEqual({ n: 1 });
    // A rate-only task holds no slot: its claim marks no flow_held, and its end frees nothing.
    expect((await row(e, ids[0] as string)).flow_held).toBe(false);
    expect(await e.complete(lease(claimed[0] as Claimed))).toBe('ok');
    expect(await e.one('select count(*)::int as n from ripresa.flow_keys')).toEqual({ n: 0 });

    await e.putQueue('p', { rate_limit_per_key: 1, rate_burst_per_key: 1 });
    const a = await enqueueKeyed(e, 2, 'a', 'p');
    const [b] = await enqueueKeyed(e, 1, 'b', 'p');
    const none = await enqueueKeyed(e, 3, null, 'p');
    const got = await e.claim('p', { limit: 10 });
    expect(got.map((c) => c.task_id).sort()).toEqual([a[0], b, ...none].sort());
    expect(await states(e, a)).toEqual(['running', 'held']);
    // Two buckets, a's and b's; none for the keyless tasks, which no limit applies to.
    expect(await e.query("select key from ripresa.flow_rates where queue = 'p' order by key")).toEqual([{ key: 'a' }, { key: 'b' }]);
  });

  test("joint admission (Astra's B1): queue 2 a second, key 1 a second, burst 1, five tasks of one key all start, about one a second, within both bounds", async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { rate_limit: 2, rate_burst: 1, rate_limit_per_key: 1, rate_burst_per_key: 1 });
    const ids = await enqueueKeyed(e, 5, 'k');
    expect((await e.claim('q', { limit: 1 })).map((c) => c.task_id)).toEqual([ids[0]]);
    // The next claim parks the rest on the queue's bucket, the first in lock order without a token.
    expect(await e.claim('q', { limit: 1 })).toEqual([]);
    const own = await bucketId(e);
    const key = await bucketId(e, 'k');
    expect(await e.query("select held_by::text from ripresa.tasks where state = 'held' group by held_by")).toEqual([{ held_by: own }]);
    const startsAt: number[] = [0];
    for (let step = 1; step <= 24; step++) {
      await e.advance(250);
      await admit(e, '');
      if (step === 2) {
        // The queue's bucket has a token, the key's none: its held tasks move to the key's list.
        expect(await e.query("select held_by::text from ripresa.tasks where state = 'held' group by held_by")).toEqual([{ held_by: key }]);
      }
      await admit(e, 'k');
      const got = await e.claim('q', { limit: 1 });
      if (got.length > 0) startsAt.push(step * 250);
    }
    expect(await states(e, ids)).toEqual(['running', 'running', 'running', 'running', 'running']);
    expect(startsAt).toEqual([0, 1000, 2000, 3000, 4000]);
    const ms = await startTimes(e);
    expect(withinBound(ms, 1, 1000, 1)).toBe(true);
    expect(withinBound(ms, 2, 1000, 1)).toBe(true);
  });

  test('a jointly admitted task a slot limit stops keeps its rate admission, and starts when the slot frees without a bucket parking it', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { max_running: 1, rate_limit: 1, rate_burst: 2 });
    const ids = await enqueueKeyed(e, 3, null);
    // ids[0] starts (slot and token); ids[1] parked by the slot; ids[2] too (the slot limit holds tasks).
    const [c0] = await e.claim('q', { limit: 10 });
    expect(c0?.task_id).toBe(ids[0]);
    // Make ids[1] rate-admitted while the slot holds it, as an admission before the slot park would.
    await e.query('update ripresa.tasks set rate_admitted = true where id = $1', [ids[1]]);
    expect(await room(e)).toBe(0);
    expect(await e.complete(lease(c0 as Claimed))).toBe('ok');
    // The free admitted ids[1] to the slot: still rate-admitted, and the claim starts it.
    expect(await row(e, ids[1] as string)).toMatchObject({ state: 'ready', rate_admitted: true });
    expect((await e.claim('q', { limit: 10 })).map((c) => c.task_id)).toEqual([ids[1]]);
    expect(await row(e, ids[1] as string)).toMatchObject({ state: 'running', rate_admitted: false });
  });

  test.describe("only a live task holds room (Astra's B2)", () => {
    /** A queue with 1 a second, burst 1: A admitted and ready, B held, the bucket full (room 0). */
    async function setup(e: Engine, opts: Record<string, unknown> = {}, enqueue: Record<string, unknown> = {}): Promise<{ a: string; b: string }> {
      await e.putQueue('q', { rate_limit: 1, rate_burst: 1, ...opts });
      const [x] = await enqueueKeyed(e, 1, null);
      const [a, b] = await enqueueKeyed(e, 2, null, 'q', enqueue);
      expect((await e.claim('q', { limit: 10 })).map((c) => c.task_id)).toEqual([x]);
      expect(await states(e, [a as string, b as string])).toEqual(['held', 'held']);
      await e.advance(1000);
      expect(await admit(e, '', 1)).toBe(1);
      expect(await row(e, a as string)).toMatchObject({ state: 'ready', rate_admitted: true });
      expect(await room(e)).toBe(0);
      expect(await admit(e)).toBe(0);
      return { a: a as string, b: b as string };
    }

    async function bRuns(e: Engine, a: string, b: string): Promise<void> {
      expect((await row(e, a)).rate_admitted).toBe(false);
      expect(await room(e)).toBe(1);
      expect(await admit(e)).toBe(1);
      expect((await e.claim('q', { limit: 10 })).map((c) => c.task_id)).toEqual([b]);
    }

    test('cancelled', async ({ db }) => {
      const e = await Engine.open(db);
      const { a, b } = await setup(e);
      await e.cancel(a);
      await bRuns(e, a, b);
      // Resumed after its cancellation: ready, unmarked, and parked again like any new task.
      expect((await e.one<{ s: string }>('select ripresa_v1.resume($1) as s', [a])).s).toBe('resumed');
      expect(await row(e, a)).toMatchObject({ state: 'ready', rate_admitted: false });
      expect(await e.claim('q', { limit: 10 })).toEqual([]);
      expect((await row(e, a)).state).toBe('held');
    });

    test('failed by its start deadline, by the deadlines job', async ({ db }) => {
      const e = await Engine.open(db);
      const { a, b } = await setup(e, {}, { deadlines: { start_ms: 1500 } });
      await e.advance(600);
      await e.tick();
      expect((await row(e, a)).state).toBe('failed');
      // B's own deadline passed too: the job fails it, held, as well.
      expect((await row(e, b)).state).toBe('failed');
      expect((await row(e, a)).rate_admitted).toBe(false);
      expect(await room(e)).toBe(1);
    });

    test('failed by its start deadline, by the claim that finds the ready head past it', async ({ db }) => {
      const e = await Engine.open(db);
      const { a, b } = await setup(e, {}, { deadlines: { start_ms: 1500 } });
      await e.advance(600);
      expect(await e.claim('q', { limit: 10 })).toEqual([]);
      expect(await row(e, a)).toMatchObject({ state: 'failed', rate_admitted: false });
      expect((await row(e, b)).state).toBe('held');
      expect(await room(e)).toBe(1);
    });

    test('quarantined', async ({ db }) => {
      const e = await Engine.open(db);
      const { a, b } = await setup(e);
      await e.query('begin');
      await e.query('select 1 from ripresa.tasks where id = $1 for no key update', [a]);
      expect((await e.one<{ s: string }>("select ripresa.quarantine_row($1, 'flow', 'XX000', 'forced', ripresa.fence_now()) as s", [a])).s).toBe('quarantined');
      await e.query('commit');
      expect((await row(e, a)).state).toBe('quarantined');
      await bRuns(e, a, b);
    });

    test('cancelled while held by a slot limit that keeps its marker', async ({ db }) => {
      const e = await Engine.open(db);
      await e.putQueue('q', { rate_limit: 1, rate_burst: 1, max_running: 1 });
      const [x] = await enqueueKeyed(e, 1, null);
      const [a, b] = await enqueueKeyed(e, 2, null);
      const [cx] = await e.claim('q', { limit: 10 });
      expect(cx?.task_id).toBe(x);
      // A admitted by the bucket, then parked by the slot limit with its marker kept.
      await e.query("update ripresa.tasks set state = 'ready', held_by = null, rate_admitted = true where id = $1", [a]);
      await e.query("update ripresa.tasks set held_by = (select id from ripresa.flow_rates where queue = 'q' and shard = 0) where id = $1", [b]);
      await e.advance(1000);
      expect(await e.claim('q', { limit: 10 })).toEqual([]);
      expect(await row(e, a as string)).toMatchObject({ state: 'held', rate_admitted: true });
      expect(await room(e)).toBe(0);
      await e.cancel(a as string);
      expect((await row(e, a as string)).rate_admitted).toBe(false);
      expect(await room(e)).toBe(1);
      expect(await admit(e)).toBe(1);
      expect((await row(e, b as string)).state).toBe('ready');
    });

    test("the count reads the index's live rows: 1,001 finished tasks that once carried the marker beside one live admitted", async ({ db }) => {
      const e = await Engine.open(db);
      await e.putQueue('q', { rate_limit: 1000, rate_interval_ms: 1000, rate_burst: 1000 });
      await e.query("select ripresa_v1.enqueue('q', 'job', to_jsonb(g), '{}') from generate_series(1, 1002) as g");
      await e.query("update ripresa.tasks set rate_admitted = true where queue = 'q'");
      const ids = (await e.query<{ id: string }>("select id from ripresa.tasks where queue = 'q' order by id limit 1001")).map((r) => r.id);
      // Through an exit: the cascade's cancellation clears each marker in its own update.
      await e.query("select ripresa.cancel_tasks($1, array_fill('parent_finished'::text, array[1001]), ripresa.fence_now())", [ids]);
      expect(await e.one("select count(*)::int as n from ripresa.tasks where queue = 'q' and rate_admitted")).toEqual({ n: 1 });
      expect(await room(e)).toBe(999);
    });

    test('an UPDATE that finishes a marked task without clearing the marker fails with 23514', async ({ db }) => {
      const e = await Engine.open(db);
      await e.putQueue('q', { rate_limit: 1 });
      const [a] = await enqueueKeyed(e, 1, null);
      await e.query('update ripresa.tasks set rate_admitted = true where id = $1', [a]);
      const err = await sqlError(e.query("update ripresa.tasks set state = 'cancelled', finished_at = ripresa.fence_now() where id = $1", [a]));
      expect(err?.code).toBe('23514');
      expect(await e.cancel(a as string)).toBeTruthy();
      expect(await row(e, a as string)).toMatchObject({ state: 'cancelled', rate_admitted: false });
    });
  });

  test('hot key: 8 claimers on an 8-shard bucket never exceed the bound', async ({ db }) => {
    const e = await Engine.open(db);
    // 1,000 a second, burst 1,000: S = 8 shards of 125.
    await e.putQueue('q', { rate_limit: 1000 });
    await e.query(
      `select ripresa_v1.enqueue('q', 'job', to_jsonb(g), '{"concurrency_key": "hot"}') from generate_series(1, 1400) as g`,
    );
    const claimers = await Promise.all(Array.from({ length: 8 }, () => Engine.open(db)));
    let started = 0;
    for (const [round, advance] of [[0, 0], [1, 100]] as const) {
      for (const c of claimers) await c.advance(advance);
      if (advance > 0) {
        // Round 2's flow job admits the held tasks; here the joint admission it will call.
        await e.advance(advance);
        await admit(e, '', 1000);
      }
      const counts = await Promise.all(claimers.map(async (c) => {
        let n = 0;
        // Not the give-up row (task_id NULL) a claim returns after 100 heads it couldn't take.
        for (let i = 0; i < 40; i++) n += (await c.claim('q', { limit: 50 })).filter((r) => r.task_id !== null).length;
        return n;
      }));
      started += counts.reduce((x, y) => x + y, 0);
      expect((await e.one<{ n: number }>('select count(*)::int as n from ripresa.attempts')).n).toBe(started);
      // The bound at the window's end: (b − a)/T + burst.
      expect(started, `round ${round}`).toBeLessThanOrEqual(round === 0 ? 1000 : 1100);
    }
    expect(withinBound(await startTimes(e), 1000, 1000, 1000)).toBe(true);
    expect(await e.one("select count(*)::int as n from ripresa.flow_rates where queue = 'q'")).toEqual({ n: 8 });
  });

  test('costs: a rate-limited claim that takes, parks and makes a bucket plans index probes over grown tables, and the room count reads only live admitted rows', { timeout: 180_000 }, async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { rate_limit: 1000, rate_limit_per_key: 1, rate_burst_per_key: 1 });
    // 10,000 other keys' buckets.
    await e.query(`insert into ripresa.flow_rates (id, shard, queue, key, tat, created_at)
      select -g, s, 'q', 'other' || g, 0, ${lit(T0)} from generate_series(1, 10000) as g, generate_series(0, 7) as s`);
    // Key full's token spent by a running task, 10,000 held behind it; a ready head of full that
    // parks; the first task of key new, whose bucket the claim makes; a keyless task.
    await e.enqueue('q', 'job', 'running', { concurrency_key: 'full' });
    await e.claimOne('q');
    const fullId = await bucketId(e, 'full');
    await e.query(`
      insert into ripresa.tasks (id, queue, task, state, run_at, payload, max_attempts, retry, enqueued_at, root_id, flow_key, held_by)
      select x.id, 'q', 'job', 'held', ${lit(T0)}::timestamptz - interval '1 hour' + g * interval '1 ms', '{}', 1,
        '{"kind": "none"}', ${lit(T0)}::timestamptz - interval '1 hour', x.id, 'full', ${fullId}
      from generate_series(1, 10000) as g
      cross join lateral (select ('00000000-0000-7000-00f2-' || lpad(to_hex(g), 12, '0'))::uuid as id) as x`);
    await e.enqueue('q', 'job', 'parks', { concurrency_key: 'full' });
    await e.enqueue('q', 'job', 'new', { concurrency_key: 'new' });
    await e.enqueue('q', 'job', 'keyless');
    await e.query('vacuum analyze ripresa.tasks, ripresa.flow_rates');
    const plans = await statementPlans(e.client, claimSql('q', [{ task: 'job', version: 1 }], 3));
    expect(planProblems(plans)).toEqual([]);
    const ran = (pattern: RegExp) => plans.some((p) => pattern.test(p.query.replace(/\s+/g, ' ')));
    expect({
      lock: ran(/from ripresa\.flow_rates as r where r\.queue = .* for no key update skip locked/),
      make: ran(/insert into ripresa\.flow_rates/),
      spend: ran(/update ripresa\.flow_rates as r set tat = /),
      park: ran(/set state = 'held'/),
    }).toEqual({ lock: true, make: true, spend: true, park: true });

    // The room count: 1,001 finished rows that once carried the marker, beside one live admitted
    // task, are never in its bounded scan.
    await e.query(`update ripresa.tasks set rate_admitted = true
      where id in (select id from ripresa.tasks where state = 'held' order by id limit 1002)`);
    const finished = (await e.query<{ id: string }>("select id from ripresa.tasks where rate_admitted order by id limit 1001")).map((r) => r.id);
    await e.query("select ripresa.cancel_tasks($1, array_fill('parent_finished'::text, array[1001]), ripresa.fence_now())", [finished]);
    await e.query('vacuum analyze ripresa.tasks');
    const roomPlans = await statementPlans(e.client,
      `select * from ripresa.flow_rate_room('q', '', 1000, null, null, ${lit(T0)}::timestamptz)`);
    expect(planProblems(roomPlans, 10)).toEqual([]);
    const count = roomPlans.find((p) => /count\(\*\)/.test(p.query) && /p_key = ''|t\.queue = p_queue and t\.rate_admitted/.test(p.query.replace(/\s+/g, ' ')));
    expect(JSON.stringify(count?.plan)).toContain('tasks_rate_admitted');
    // 1,000 less the running task's token less the one live admitted task.
    expect(await room(e)).toBe(1000 - 1 - 1);
  });

  test('costs: a claim on a queue without a rate reads the same buffers whether or not other queues have buckets', { timeout: 120_000 }, async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('plain', { max_running_per_key: 5 });
    for (let i = 0; i < 20; i++) await e.enqueue('plain', 'job', i, { concurrency_key: 'k' });
    const sql = claimSql('plain', [{ task: 'job', version: 1 }], 1);
    // Warmed up first: the session's first call plans every statement (rolled back each time).
    await callBuffers(e.client, sql);
    const before = await callBuffers(e.client, sql);
    await e.putQueue('q', { rate_limit: 5, rate_limit_per_key: 1 });
    await e.query(`insert into ripresa.flow_rates (id, shard, queue, key, tat, created_at)
      select -g, 0, 'q', 'k', 0, ${lit(T0)} from generate_series(1, 1) as g`);
    const after = await callBuffers(e.client, sql);
    // Within the noise of pruning between rolled-back calls; the plans below show nothing was read.
    expect(after).toBeLessThanOrEqual(before * 1.1 + 5);
    // The claim never reached a rate statement.
    const plans = await statementPlans(e.client, sql);
    expect(plans.some((p) => p.query.includes('flow_rates'))).toBe(false);
  });
});

test.describe("rate limits: round 2's item 0 (Astra's S1)", () => {
  test('a raised rate: the room counts the usable shards it added at once, so a queue whose only work is held is admitted with no claim to make them', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { rate_limit: 1, rate_interval_ms: 86_400_000, rate_burst: 1 });
    const ids = await enqueueKeyed(e, 2, null);
    // One start spends the burst; the other task is held. Nothing is ready.
    expect((await e.claim('q', { limit: 2 })).map((c) => c.task_id)).toEqual([ids[0]]);
    expect((await row(e, ids[1] as string)).state).toBe('held');
    await e.putQueue('q', { rate_limit: 1_000_000, rate_interval_ms: 1, rate_burst: 1_000_000 });
    expect(await e.one("select count(*)::int as n from ripresa.tasks where queue = 'q' and state = 'ready'")).toEqual({ n: 0 });
    // Shard 0's debt of a day leaves it no token; the seven new shards are full.
    expect(await tokens(e)).toBe(875_000);
    expect(await room(e)).toBe(875_000);
    expect(await e.one("select count(*)::int as n from ripresa.flow_rates where queue = 'q'")).toEqual({ n: 8 });
    expect(await admit(e)).toBe(1);
    expect(await row(e, ids[1] as string)).toMatchObject({ state: 'ready', held_by: null, rate_admitted: true });
    expect((await e.claim('q', { limit: 2 })).map((c) => c.task_id)).toEqual([ids[1]]);
  });
});
