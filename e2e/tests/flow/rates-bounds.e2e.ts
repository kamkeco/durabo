// Rate limits, round 2's review (R2-B1..B4; docs/design/rate-limits.md sections 3, 3a and 4;
// sql/ripresa/760_flow_tick.sql and 780_flow_rates.sql): the flow job's rate work shares one bounded
// batch with an expired budget; a removal racing the job's retirement of the other rate keeps its
// marker, and what the buckets hold is released; every bucket a joint admission charges gets a
// written witness, so an older snapshot can't admit beside it; and a burst of 1 refills at its
// rate under timely ticks and claims.
// Then Astra6's review of round 2b: under sustained due demand and a spent budget, the visit and
// the retirement still progress every call (contract section 8(d)); the retirement goes round its
// queues, so busy ones never keep the rest waiting; and a burst of 1 refills at its rate when the
// worker waits for the due time tick returns, as the SDKs do (path 5: a claim's own admission).
// Then Astra's review of round 3: held tasks another transaction holds never keep a bucket's walk
// from the tasks behind them (its walk cursor); path 5's cost doesn't grow with the queue's busy
// buckets; and the retirement's cursor write is charged.
// Then Astra's review of round 4: a removal's release goes on after the tasks another transaction
// holds (its release position), for a retiring bucket and a late hold alike; and the retirement
// examines at most 100 markers a call, each probe charged, so markers another transaction holds
// never keep the ones after them waiting, and a call that starts at their end goes round to where
// it started.
// Then bg-25's review of round 5: a late hold under a queue with no rate is taken in bounded,
// charged windows from its release position. And round 7: no release position outlives its id's
// tasks (an exact cut, a cancellation, a deadline), and the job's sweep of the others is bounded,
// charged, round robin, and keeps the job from its idle exit only while one is left.

import { expect, test } from '../../fixtures/index.ts';
import { callBuffers, claimSql, planProblems, statementPlans, type PlanNode, type StatementPlan } from '../claims/helpers.ts';
import { Engine, sqlError } from '../engine/helpers.ts';
import { enqueueKeyed } from './helpers.ts';

const DAY = 86_400_000;

async function counts(e: Engine, queue = 'q'): Promise<Record<string, number>> {
  const rows = await e.query<{ state: string; n: number }>(
    'select state, count(*)::int as n from ripresa_test.tasks where queue = $1 group by state order by state', [queue]);
  return Object.fromEntries(rows.map((r) => [r.state, r.n]));
}

/** Held tasks whose held_by names neither a bucket nor a slot limit. */
async function heldByNothing(e: Engine): Promise<number> {
  return (await e.one<{ n: number }>(`select count(*)::int as n from ripresa.tasks as t
    where t.state = 'held' and not exists (select 1 from ripresa.flow_rates as r where r.id = t.held_by)
      and not exists (select 1 from ripresa.flow_keys as k where k.id = t.held_by)`)).n;
}

/** Start times in ms after the first start. */
async function startTimes(e: Engine): Promise<number[]> {
  const rows = await e.query<{ ms: number }>(
    `select (extract(epoch from a.started_at - min(a.started_at) over ()) * 1000)::int as ms
     from ripresa_test.attempts as a order by a.started_at`);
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

/** One flow job call at the session's time with a budget that ended a second ago and no exception scopes. */
async function expiredFlow(e: Engine): Promise<{ admitted: number; more: boolean }> {
  const { r } = await e.one<{ r: { admitted?: number; more?: boolean } }>(
    "select ripresa.tick_flow(ripresa.fence_now(), clock_timestamp() - interval '1 second', 0) as r");
  return { admitted: r.admitted ?? 0, more: r.more ?? false };
}

/** Tasks of the queues written since the snapshot of (id, state, held_by) given. */
async function changed(e: Engine, before: Map<string, string>): Promise<number> {
  const rows = await e.query<{ id: string; s: string }>(
    "select id::text, state || ':' || coalesce(held_by::text, '') as s from ripresa.tasks where id = any ($1)", [[...before.keys()]]);
  return rows.filter((r) => before.get(r.id) !== r.s).length;
}

async function snapshot(e: Engine, queues: string[]): Promise<Map<string, string>> {
  const rows = await e.query<{ id: string; s: string }>(
    "select id::text, state || ':' || coalesce(held_by::text, '') as s from ripresa.tasks where queue = any ($1)", [queues]);
  return new Map(rows.map((r) => [r.id, r.s]));
}

test.describe('R2-B1: the rate paths share one bounded batch, and the budget', () => {
  test('visits (path 3): three key buckets holding 300 each, with a budget already past and no scopes, change at most 500 tasks a call; the next calls go on', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('b', { rate_limit_per_key: 1000, rate_burst_per_key: 1000 });
    await e.query("select ripresa.flow_rate_make('b', k, 8, ripresa.fence_now()) from (values ('a'), ('b'), ('c')) as x(k)");
    await e.query(`select ripresa_v1.enqueue('b', 'job', to_jsonb(g), jsonb_build_object('concurrency_key', k))
                   from generate_series(1, 300) as g cross join (values ('a'), ('b'), ('c')) as x(k)`);
    // Held by their key's bucket with no due time: what the visit admits.
    await e.query(`update ripresa.tasks as t set state = 'held', held_by = r.id from ripresa.flow_rates as r
                   where t.queue = 'b' and r.queue = 'b' and r.key = t.flow_key and r.shard = 0`);
    const before = await snapshot(e, ['b']);
    const first = await expiredFlow(e);
    expect(await changed(e, before)).toBeLessThanOrEqual(500);
    expect(first.more).toBe(true);
    for (let i = 0; i < 5 && (await counts(e, 'b')).held; i++) {
      const step = await snapshot(e, ['b']);
      await expiredFlow(e);
      expect(await changed(e, step), `call ${i + 2}`).toBeLessThanOrEqual(500);
    }
    expect(await counts(e, 'b')).toEqual({ ready: 900 });
  });

  test('moves (path 1): three due queue buckets whose 300 keyed tasks each move to a key bucket without room change at most 500 tasks a call, admitting none; the next calls go on', async ({ db }) => {
    const e = await Engine.open(db);
    const queues = ['m1', 'm2', 'm3'];
    for (const q of queues) {
      await e.putQueue(q, { rate_limit: 1000, rate_burst: 1000, rate_limit_per_key: 1, rate_interval_ms_per_key: DAY, rate_burst_per_key: 1 });
      await e.query("select ripresa.flow_rate_make($1, '', 8, ripresa.fence_now())", [q]);
      expect(await e.one('select ripresa.flow_rate_take($1, $2, ripresa.fence_now()) as r', [q, 'k'])).toEqual({ r: 'taken' });
      await e.query(`select ripresa_v1.enqueue($1, 'job', to_jsonb(g), '{"concurrency_key": "k"}') from generate_series(1, 300) as g`, [q]);
      await e.query(`update ripresa.tasks as t set state = 'held', held_by = r.id from ripresa.flow_rates as r
                     where t.queue = $1 and r.queue = $1 and r.key = '' and r.shard = 0`, [q]);
      await e.query("update ripresa.flow_rates set held_due = ripresa.fence_now() where queue = $1 and key = '' and shard = 0", [q]);
    }
    const before = await snapshot(e, queues);
    const first = await expiredFlow(e);
    expect(await changed(e, before)).toBeLessThanOrEqual(500);
    expect(first).toMatchObject({ admitted: 0, more: true });
    const moved = async (): Promise<number> => (await e.one<{ n: number }>(`select count(*)::int as n from ripresa.tasks as t
      join ripresa.flow_rates as r on r.id = t.held_by and r.shard = 0 where t.queue = any ($1) and r.key = 'k'`, [queues])).n;
    for (let i = 0; i < 5 && (await moved()) < 900; i++) {
      const step = await snapshot(e, queues);
      expect((await expiredFlow(e)).admitted).toBe(0);
      expect(await changed(e, step), `call ${i + 2}`).toBeLessThanOrEqual(500);
    }
    expect(await moved()).toBe(900);
  });
});

test.describe('R2-B2: a removal racing the retirement of the other rate', () => {
  test("the key's rate removed while the job retires the queue's: the marker survives, the next calls retire the key's bucket and release the tasks it holds", async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { rate_limit: 1, rate_interval_ms: DAY, rate_burst: 1, rate_limit_per_key: 1, rate_interval_ms_per_key: DAY, rate_burst_per_key: 1 });
    await e.enqueue('q', 'job', 'first', { concurrency_key: 'k' });
    await e.claimOne('q');
    // Held by the queue's bucket: one parked, two by enqueue's hold.
    await e.enqueue('q', 'job', 'parked', { concurrency_key: 'k' });
    expect(await e.claim('q', { limit: 1 })).toEqual([]);
    await enqueueKeyed(e, 2, 'k');
    expect(await counts(e)).toEqual({ held: 3, running: 1 });
    await e.putQueue('q', { rate_limit: null });
    // A gate on the deletion of the queue's bucket: the job has read the settings and released.
    await e.query(`create function public.rv_gate() returns trigger language plpgsql as $$
      begin if old.queue = 'q' and old.key = '' then perform pg_advisory_xact_lock(881177, 1); end if; return old; end $$`);
    await e.query('create trigger rv_gate before delete on ripresa.flow_rates for each row execute function public.rv_gate()');
    const gate = await Engine.open(db);
    await gate.query('select pg_advisory_lock(881177, 1)');
    const j = await Engine.open(db);
    const jPid = await j.pid();
    const job = j.tick();
    const waitOf = async (pid: number) => e.one<{ type: string; event: string }>(
      "select coalesce(wait_event_type, '') as type, coalesce(wait_event, '') as event from pg_stat_activity where pid = $1", [pid]);
    await expect.poll(async () => (await waitOf(jPid)).event, { timeout: 10_000 }).toBe('advisory');
    const p = await Engine.open(db);
    const pPid = await p.pid();
    let removed = false;
    const removal = p.putQueue('q', { rate_limit_per_key: null }).then(() => { removed = true; });
    // Committed already, or waiting for the job (never the job waiting for it).
    await expect.poll(async () => removed || (await waitOf(pPid)).type === 'Lock', { timeout: 10_000 }).toBe(true);
    await gate.query('select pg_advisory_unlock(881177, 1)');
    expect((await job).report.flow).toMatchObject({ rates_retired: 1 });
    await removal;
    for (let i = 0; i < 3; i++) await e.tick();
    expect(await counts(e)).toEqual({ ready: 3, running: 1 });
    expect(await heldByNothing(e)).toBe(0);
    expect(await e.query("select key from ripresa.flow_rates where queue = 'q'")).toEqual([]);
    expect(await e.query('select queue from ripresa.flow_rates_retire')).toEqual([]);
  });

  test("a removal holding the queue's marker uncommitted: the job passes it over without waiting; once it commits, the next calls retire both rates' buckets and release what they hold", async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { rate_limit: 1, rate_interval_ms: DAY, rate_burst: 1, rate_limit_per_key: 1, rate_interval_ms_per_key: DAY, rate_burst_per_key: 1 });
    await e.enqueue('q', 'job', 'first', { concurrency_key: 'k' });
    await e.claimOne('q');
    await e.enqueue('q', 'job', 'parked', { concurrency_key: 'k' });
    expect(await e.claim('q', { limit: 1 })).toEqual([]);
    await enqueueKeyed(e, 2, 'k');
    expect(await counts(e)).toEqual({ held: 3, running: 1 });
    await e.putQueue('q', { rate_limit: null });
    // The key's rate removed in a transaction still open: it holds the queue's marker row.
    const p = await Engine.open(db);
    await p.query('begin isolation level read committed');
    await p.putQueue('q', { rate_limit_per_key: null });
    // A job that waited for it would fail here instead of returning.
    const j = await Engine.open(db);
    await j.query("set lock_timeout = '5s'");
    const err = await sqlError(j.tick());
    expect(err).toBeNull();
    await p.query('commit');
    for (let i = 0; i < 3; i++) await e.tick();
    expect(await counts(e)).toEqual({ ready: 3, running: 1 });
    expect(await heldByNothing(e)).toBe(0);
    expect(await e.query("select key from ripresa.flow_rates where queue = 'q'")).toEqual([]);
    expect(await e.query('select queue from ripresa.flow_rates_retire')).toEqual([]);
  });
});

const ISOLATIONS = ['read committed', 'repeatable read', 'serializable'] as const;

test.describe('R2-B4: every bucket a joint admission charges gets a written witness', () => {
  for (const iso of ['repeatable read', 'serializable'] as const) {
    for (const holds of [false, true] as const) {
      test(`the job's admission, ${iso}${holds ? ", the queue's bucket holding a task of its own (held_due set, unchanged by the admission)" : ''}: an older snapshot admitting key b can't count from before key a's admission against the queue's burst of 1`, async ({ db }) => {
        const e = await Engine.open(db);
        await e.putQueue('q', { rate_limit: 1, rate_interval_ms: DAY, rate_burst: 1, rate_limit_per_key: 10, rate_burst_per_key: 10 });
        await e.query("select ripresa.flow_rate_make('q', k, 1, ripresa.fence_now()) from (values (''), ('a'), ('b')) as x(k)");
        const held = [...await enqueueKeyed(e, 1, 'a'), ...await enqueueKeyed(e, 1, 'b')];
        await e.query(`update ripresa.tasks as t set state = 'held', held_by = r.id from ripresa.flow_rates as r
                       where t.id = any ($1) and r.queue = 'q' and r.key = t.flow_key and r.shard = 0`, [held]);
        if (holds) {
          // A keyless task the queue's bucket holds, due in an hour: the admission leaves held_due as it is.
          const own = await enqueueKeyed(e, 1, null);
          await e.query(`update ripresa.tasks as t set state = 'held', held_by = r.id from ripresa.flow_rates as r
                         where t.id = any ($1) and r.queue = 'q' and r.key = '' and r.shard = 0`, [own]);
          await e.query("update ripresa.flow_rates set held_due = ripresa.fence_now() + interval '1 hour' where queue = 'q' and key = '' and shard = 0");
        }
        const old = await Engine.open(db);
        await old.query(`begin isolation level ${iso}`);
        await old.query('select count(*) from ripresa.tasks');
        expect(await e.one("select ripresa.flow_rate_admit('q', 'a', ripresa.fence_now(), 10) as n")).toEqual({ n: 1 });
        const err = await sqlError(old.query("select ripresa.flow_rate_admit('q', 'b', ripresa.fence_now(), 10) as n"));
        expect(err?.code).toBe('40001');
        await old.query('rollback');
        expect(await e.one("select count(*)::int as n from ripresa.tasks where queue = 'q' and rate_admitted")).toEqual({ n: 1 });
      });
    }
  }

  for (const shards of [1, 2] as const) {
    for (const iso of ISOLATIONS) {
      test(`${shards === 1 ? 'one shard' : "two shards, the claim's take on shard 1"}, claimant ${iso}: the tick admits key a's tasks against the queue after the claimant's snapshot; its claim of an admitted b task can't admit b's held tasks beside them`, async ({ db }) => {
        const e = await Engine.open(db);
        const burst = shards === 1 ? 3 : 4;
        const rate = shards === 1 ? 3 : 200;
        await e.putQueue('q', { rate_limit: rate, rate_burst: burst, rate_limit_per_key: rate, rate_burst_per_key: burst });
        await e.query("select ripresa.flow_rate_make('q', k, $1, ripresa.fence_now()) from (values (''), ('a'), ('b')) as x(k)", [shards]);
        const [admitted] = await enqueueKeyed(e, 1, 'b');
        const heldB = await enqueueKeyed(e, burst - 1, 'b');
        const heldA = await enqueueKeyed(e, burst - 1, 'a');
        await e.query('update ripresa.tasks set rate_admitted = true where id = $1', [admitted]);
        await e.query(`update ripresa.tasks as t set state = 'held', held_by = r.id from ripresa.flow_rates as r
                       where t.id = any ($1) and r.queue = 'q' and r.key = t.flow_key and r.shard = 0`, [[...heldA, ...heldB]]);
        await e.query("update ripresa.flow_rates set held_due = ripresa.fence_now() + interval '1 hour' where queue = 'q' and key = 'b' and shard = 0");
        await e.query("update ripresa.flow_rates set held_due = ripresa.fence_now() where queue = 'q' and key = 'a' and shard = 0");
        // A claimant whose takes start at the wanted shard (pid % shards).
        let c = await Engine.open(db);
        for (let i = 0; i < 40 && (await c.pid()) % shards !== shards - 1; i++) c = await Engine.open(db);
        expect((await c.pid()) % shards).toBe(shards - 1);
        await c.query(`begin isolation level ${iso}`);
        await c.query('select count(*) from ripresa.tasks');
        // The tick, READ COMMITTED: key a's bucket is due; the queue has burst - 1 room.
        await e.query('begin isolation level read committed');
        expect((await e.tick()).report.flow).toMatchObject({ admitted: burst - 1 });
        await e.query('commit');
        const err = await sqlError(c.claim('q', { limit: 1 }));
        if (iso === 'read committed') expect(err).toBeNull();
        else expect(err?.code).toBe('40001');
        await c.query(err ? 'rollback' : 'commit');
        const marked = await e.one<{ q: number; a: number; b: number }>(`select count(*)::int as q,
            count(*) filter (where flow_key = 'a')::int as a, count(*) filter (where flow_key = 'b')::int as b
          from ripresa.tasks where queue = 'q' and rate_admitted`);
        expect(marked.q).toBeLessThanOrEqual(burst);
        expect(marked.a).toBeLessThanOrEqual(burst);
        expect(marked.b).toBeLessThanOrEqual(burst);
      });
    }
  }
});

test.describe('R2-B3: a burst of 1 refills at its rate', () => {
  test('100 a second, burst 1: a tick and a claim every 10 ms start about 100 a second, within the bound', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { rate_limit: 100, rate_burst: 1 });
    await e.query("select ripresa_v1.enqueue('q', 'job', to_jsonb(g), '{}') from generate_series(1, 150) as g");
    let started = (await e.claim('q', { limit: 200 })).length;
    expect(started).toBe(1);
    for (let i = 1; i <= 100; i++) {
      await e.advance(10);
      await e.tick();
      started += (await e.claim('q', { limit: 10 })).length;
    }
    // One second at 100 a second beside the first token: 101 at most; at least 95 used.
    expect(started).toBeGreaterThanOrEqual(95);
    expect(started).toBeLessThanOrEqual(101);
    expect(withinBound(await startTimes(e), 100, 1000, 1)).toBe(true);
  });

  // The SDKs' idle loop (sdk/typescript/src/worker.ts #idleTick, the Python SDK's alike): after a
  // claim that took fewer than it asked, tick with sql.ts's TICK, wait min(poll, max(10, due_in_ms)),
  // claim again. The statement is sql.ts's TICK, verbatim.
  const TICK =
    "select t.next_due_at, t.report, (extract(epoch from t.next_due_at - (t.report ->> 'now')::timestamptz) * 1000)::float8 as due_in_ms" +
    ' from ripresa_v1.tick($1, $2) t';

  test('100 a second, burst 1, at the SDK cadence (tick, wait the due time it returns, claim): about 100 a second, within the bound', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { rate_limit: 100, rate_burst: 1 });
    await e.query("select ripresa_v1.enqueue('q', 'job', to_jsonb(g), '{}') from generate_series(1, 150) as g");
    let started = (await e.claim('q', { limit: 200 })).length;
    expect(started).toBe(1);
    let elapsed = 0;
    const waits: number[] = [];
    for (;;) {
      const { due_in_ms: due } = await e.one<{ due_in_ms: number | null }>(TICK, [null, 1000]);
      const wait = Math.min(1000, Math.max(10, Math.round(Number(due ?? 1000))));
      if (elapsed + wait > 1000) break;
      await e.advance(wait);
      elapsed += wait;
      waits.push(wait);
      started += (await e.claim('q', { limit: 10 })).length;
    }
    // One second at 100 a second beside the first token: 101 at most; at least 95 used, with the
    // worker waiting no longer than the 10 ms between tokens.
    expect(started, `waits ${JSON.stringify(waits)}`).toBeGreaterThanOrEqual(95);
    expect(started).toBeLessThanOrEqual(101);
    expect(Math.max(...waits)).toBe(10);
    expect(withinBound(await startTimes(e), 100, 1000, 1)).toBe(true);
  });

  test('path 5 starts no task ahead of an older held one, and spends no token beyond the rate: 10 a second, burst 1, a claim at each token', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { rate_limit: 10, rate_burst: 1 });
    await e.query("select ripresa_v1.enqueue('q', 'job', to_jsonb(g), '{}') from generate_series(1, 5) as g");
    const order = (await e.query<{ id: string }>("select id::text from ripresa.tasks where queue = 'q' order by claim_rank, run_at, id")).map((r) => r.id);
    const starts = (await e.claim('q', { limit: 10 })).map((c) => c.task_id);
    for (let i = 0; i < 6; i++) {
      // Half a token: nothing; the token's time: one, the oldest held.
      await e.advance(50);
      starts.push(...(await e.claim('q', { limit: 10 })).map((c) => c.task_id));
      await e.advance(50);
      starts.push(...(await e.claim('q', { limit: 10 })).map((c) => c.task_id));
    }
    expect(starts).toEqual(order);
    expect(withinBound(await startTimes(e), 10, 1000, 1)).toBe(true);
  });
});

/** Rows the session's open transaction has written to every table the flow job's batches write or keep its bookkeeping in. */
const LEDGER8 = `select coalesce(sum(n_tup_ins + n_tup_upd + n_tup_del), 0)::int as n from pg_stat_xact_user_tables
  where schemaname = 'ripresa' and relname in ('tasks', 'flow_sweep', 'flow_rates_release', 'flow_rates', 'flow_rates_retire',
                                               'tick_deferrals', 'tick_bisections', 'maintenance_errors')`;

async function deferralCount(e: Engine): Promise<number> {
  return (await e.one<{ n: number }>('select count(*)::int as n from ripresa.tick_deferrals where job = 40')).n;
}

/** Defers the flow job's tasks `ids` (or every held task), due at once, as a 'locked' outcome does. */
async function deferForFlow(e: Engine, ids?: string[]): Promise<number> {
  return (await e.one<{ n: number }>(
    `select ripresa.tick_defer(40, coalesce($1::uuid[], (select array_agg(id) from ripresa.tasks where state = 'held')),
       ripresa.fence_now(), 0, false, 'locked', '55P03', 'r8 fixture') as n`, [ids ?? null])).n;
}

test.describe('R8: the retirement that crosses the deadline leaves the sweep only its own batch\'s rest; the deferred rows due again share the first batch, every write charged', () => {
  for (const iso of ISOLATIONS) {
    for (const crossed of [true, false]) {
      test(`${crossed ? 'the deadline passes inside the retirement' : 'control: the deadline far off'}, ${iso}: ${crossed ? 'the sweep has what the retirement\'s batch left and its 4, one position, no fresh batch' : 'the sweep has a batch of its own, 100 positions'}`, { timeout: 120_000 }, async ({ db }) => {
        const e = await Engine.open(db);
        await e.query("set lock_timeout = '2s'; set statement_timeout = '60s'");
        await e.putQueue('q', { rate_limit: 1, rate_burst: 1, rate_interval_ms: DAY });
        await e.enqueue('q', 'job', 'running');
        expect(await e.claim('q')).toHaveLength(1);
        await e.enqueue('q', 'job', 'anchor');
        expect(await e.claim('q')).toHaveLength(0);
        await e.query("select ripresa_v1.enqueue('q', 'job', to_jsonb(g), '{}') from generate_series(1, 600) as g");
        await e.putQueue('q', { rate_limit: null });
        await orphanPositions(e, 250);
        // A scheduling fault only (no source, allowance or limit changed): the retirement's last
        // statement, its cursor's write, waits until just past the deadline the call was given, and
        // records when it finished.
        await e.query(`create function public.r8_slow_retire() returns trigger language plpgsql as $$
          begin
            if new.rates_retire_after is distinct from old.rates_retire_after then
              if coalesce(current_setting('r8.deadline', true), '') <> '' then
                perform pg_sleep_until(current_setting('r8.deadline')::timestamptz + interval '20 milliseconds');
              end if;
              perform set_config('r8.retired_at', clock_timestamp()::text, true);
            end if;
            return new;
          end $$;
          create trigger r8_slow_retire after update on ripresa.flow_sweep for each row execute function public.r8_slow_retire()`);
        const m = await Engine.open(db);
        await m.query("set lock_timeout = '2s'; set statement_timeout = '60s'");
        await m.query(`begin isolation level ${iso}`);
        expect((await m.one<{ n: number }>(LEDGER8)).n).toBe(0);
        const { deadline } = await m.one<{ deadline: string }>(
          `select (clock_timestamp() + interval '${crossed ? '5 seconds' : '10 minutes'}')::text as deadline`);
        if (crossed) await m.query("select set_config('r8.deadline', $1, true)", [deadline]);
        const { r } = await m.one<{ r: Record<string, number | boolean> }>(
          'select ripresa.tick_flow(ripresa.fence_now(), $1::timestamptz, 48) as r', [deadline]);
        const { crossedMs } = await m.one<{ crossedMs: number }>(
          "select (extract(epoch from current_setting('r8.retired_at')::timestamptz - $1::timestamptz) * 1000)::float8 as \"crossedMs\"", [deadline]);
        const writes = (await m.one<{ n: number }>(LEDGER8)).n;
        const left = (await m.one<{ n: number }>('select count(*)::int as n from ripresa.flow_rates_release where held_by < 0')).n;
        await m.query('commit');
        const raw = JSON.stringify({ deadline, crossedMs, r, writes, deleted: 250 - left });
        // The retirement ran as a batch of its own (it began before the deadline): far more released
        // than an expired call's rest would allow.
        expect(Number(r.rates_released), raw).toBeGreaterThan(400);
        if (crossed) {
          // Measured, not assumed: the retirement finished after the exact deadline the call had.
          expect(crossedMs, raw).toBeGreaterThan(0);
          // The sweep: the retirement's batch's rest and the 4 held back for it, not a fresh 500 (which
          // deleted 100): at least the one position its 4 pay for, and the batch within 500.
          expect(250 - left, raw).toBeGreaterThanOrEqual(1);
          expect(250 - left, raw).toBeLessThanOrEqual(2);
          expect(writes, raw).toBeLessThanOrEqual(500);
        } else {
          expect(crossedMs, raw).toBeLessThan(0);
          expect(250 - left, raw).toBe(100);
        }
      });
    }
  }

  for (const iso of ISOLATIONS) {
    test(`public: 500 late holds, each deferred and due again, ${iso}: one tick, one batch, at most 500 writes, the deferrals' deletes included; the rest drains over the next ticks`, { timeout: 120_000 }, async ({ db }) => {
      const { e, id } = await publicLateHold(db, 500);
      expect(await deferForFlow(e)).toBe(500);
      const m = await Engine.open(db);
      await m.query("set lock_timeout = '2s'; set statement_timeout = '60s'");
      await m.query(`begin isolation level ${iso}`);
      expect((await m.one<{ n: number }>(LEDGER8)).n).toBe(0);
      const { report } = await m.one<{ report: Record<string, Record<string, unknown>> }>('select * from ripresa_v1.tick(null, 1)');
      const writes = (await m.one<{ n: number }>(LEDGER8)).n;
      const remain = await deferralCount(m);
      await m.query('commit');
      const raw = JSON.stringify({ writes, remain, flow: report.flow });
      // Before round 8: 500 tasks and 500 deferrals' deletes, 1,000.
      expect(report.flow?.batches, raw).toBe(1);
      expect(writes, raw).toBeLessThanOrEqual(500);
      // Progress: each task made ready had its deferral deleted, and more is reported.
      expect(500 - remain, raw).toBeGreaterThan(0);
      expect(await heldUnder(e, id), raw).toBe(remain);
      expect(report.flow?.more, raw).toBe(true);
      for (let i = 0; i < 6 && ((await deferralCount(e)) || (await heldUnder(e, id))); i++) await e.tick();
      expect(await deferralCount(e)).toBe(0);
      expect(await heldUnder(e, id)).toBe(0);
      expect(await counts(e)).toEqual({ ready: 501, running: 1 });
    });

    test(`public: deferrals due again of tasks gone, of tasks cancelled since and of tasks another transaction holds, beside free ones, ${iso}: one tick within 500 writes; the gone and cancelled ones' deferrals go, the held ones' stay until free`, { timeout: 120_000 }, async ({ db }) => {
      const { e, id } = await publicLateHold(db, 300);
      const held = (await e.query<{ id: string }>(
        "select id::text from ripresa.tasks where state = 'held' and held_by = $1 order by id", [id])).map((r) => r.id);
      const gone = (await e.query<{ id: string }>('select gen_random_uuid()::text as id from generate_series(1, 100)')).map((r) => r.id);
      expect(await deferForFlow(e, [...held, ...gone])).toBe(400);
      const cancelled = held.slice(0, 50);
      const locked = held.slice(50, 100);
      await e.query('select ripresa_v1.cancel(id) from unnest($1::uuid[]) as id', [cancelled]);
      const locker = await Engine.open(db);
      await locker.query('begin');
      await locker.query('select 1 from ripresa.tasks where id = any ($1::uuid[]) for no key update', [locked]);
      const m = await Engine.open(db);
      await m.query("set lock_timeout = '2s'; set statement_timeout = '60s'");
      await m.query(`begin isolation level ${iso}`);
      expect((await m.one<{ n: number }>(LEDGER8)).n).toBe(0);
      const { report } = await m.one<{ report: Record<string, Record<string, unknown>> }>('select * from ripresa_v1.tick(null, 1)');
      const writes = (await m.one<{ n: number }>(LEDGER8)).n;
      const remain = await deferralCount(m);
      await m.query('commit');
      const raw = JSON.stringify({ writes, remain, flow: report.flow });
      expect(report.flow?.batches, raw).toBe(1);
      expect(writes, raw).toBeLessThanOrEqual(500);
      expect(remain, raw).toBeLessThan(400);
      // The ones another transaction holds stay deferred until it ends; then everything drains, and no
      // deferral of a task that left 'held' another way is kept.
      for (let i = 0; i < 6; i++) await e.tick();
      expect((await e.one<{ n: number }>('select count(*)::int as n from ripresa.tick_deferrals where job = 40 and task_id = any ($1::uuid[])', [locked])).n).toBe(50);
      // Each skipped one is tried again in a second (tick_failed's 'locked' rule), behind the others.
      expect((await e.one<{ n: number }>(
        "select count(*)::int as n from ripresa.tick_deferrals where job = 40 and task_id = any ($1::uuid[]) and reason = 'locked' and until > ripresa.fence_now()",
        [locked])).n).toBe(50);
      await locker.query('rollback');
      await e.advance(2000);
      for (let i = 0; i < 6 && ((await deferralCount(e)) || (await heldUnder(e, id))); i++) await e.tick();
      expect(await deferralCount(e)).toBe(0);
      expect(await heldUnder(e, id)).toBe(0);
      expect(await counts(e)).toEqual({ cancelled: 50, ready: 251, running: 1 });
    });
  }

  test('12 hot due buckets that fill every call beside 300 deferred late holds due again, the budget spent: every call changes at most 500 tasks; the deferred rows, the visit and the retirement progress every call, and every hot bucket admits', { timeout: 180_000 }, async ({ db }) => {
    const e = await Engine.open(db);
    for (let i = 0; i < 12; i++) {
      const q = `hot${i}`;
      await e.putQueue(q, { rate_limit: 1_000_000, rate_burst: 1_000_000 });
      await e.query("select ripresa_v1.enqueue($1, 'job', to_jsonb(g), '{}') from generate_series(1, 1000) as g", [q]);
      await holdAll(e, q, e.now.toISOString());
    }
    await e.putQueue('late', { rate_limit: 1000 });
    await e.enqueue('late', 'job', 'late');
    await holdAll(e, 'late', null);
    await e.putQueue('retire', { rate_limit: 1000 });
    await e.enqueue('retire', 'job', 'retire');
    await holdAll(e, 'retire', '2030-01-02T00:00:00.000Z');
    await e.putQueue('retire', { rate_limit: null });
    // 300 tasks of a queue with no rate held under an id that names nothing, each deferred.
    await e.putQueue('dq', {});
    await e.query("select ripresa_v1.enqueue('dq', 'job', to_jsonb(g), '{}') from generate_series(1, 300) as g");
    await e.query("update ripresa.tasks set state = 'held', held_by = 1099511627777 where queue = 'dq'");
    const dq = (await e.query<{ id: string }>("select id::text from ripresa.tasks where queue = 'dq'")).map((r) => r.id);
    expect(await deferForFlow(e, dq)).toBe(300);
    const hot = Array.from({ length: 12 }, (_, i) => `hot${i}`);
    const all = [...hot, 'late', 'retire', 'dq'];
    let deferred = 300;
    for (let call = 1; call <= 16 && deferred > 0; call++) {
      await e.advance(1);
      const step = await snapshot(e, all);
      await expiredFlowScoped(e);
      expect(await changed(e, step), `call ${call}`).toBeLessThanOrEqual(500);
      const now = await deferralCount(e);
      expect(now, `deferred rows, call ${call}`).toBeLessThan(deferred);
      deferred = now;
      if (call === 1) {
        expect(await counts(e, 'late')).toEqual({ ready: 1 });
        expect(await counts(e, 'retire')).toEqual({ ready: 1 });
      }
    }
    expect(deferred).toBe(0);
    expect(await counts(e, 'dq')).toEqual({ ready: 300 });
    for (const q of hot) expect((await counts(e, q)).ready ?? 0, q).toBeGreaterThan(0);
  });

  test('a halving the budget cut short (rule d) goes on where it stopped in the next call, though path 1 leaves pass 0 little: its rows are held back for whole, not cut into a batch that runs whole again', { timeout: 180_000 }, async ({ db }) => {
    const { e, id } = await publicLateHold(db, 100);
    expect(await deferForFlow(e)).toBe(100);
    // The batch's order is by id: the row that raises is the last, in the right half.
    const { bad } = await e.one<{ bad: string }>(
      "select max(id::text) as bad from ripresa.tasks where state = 'held' and held_by = $1", [id]);
    await e.query(`create function public.r8_bad() returns trigger language plpgsql as $$
      begin
        if old.state = 'held' and new.state = 'ready' and new.id = '${bad}'::uuid then
          raise exception using errcode = '22000', message = 'r8 bad row';
        end if;
        return new;
      end $$;
      create trigger r8_bad before update on ripresa.tasks for each row execute function public.r8_bad()`);
    const flow = async (budget: string, scopes: number) => (await e.one<{ r: Record<string, number | boolean> }>(
      `select ripresa.tick_flow(ripresa.fence_now(), clock_timestamp() ${budget}, $1) as r`, [scopes])).r;
    const halving = async () => (await e.one<{ n: number }>(
      'select coalesce((select cardinality(ids) from ripresa.tick_bisections where job = 40), 0)::int as n')).n;
    // Call 1, one scope: the 100 raise as one batch, are halved, and the scopes run out: the job's halving.
    const first = await flow("+ interval '10 minutes'", 1);
    expect(first.split, JSON.stringify(first)).toBe(1);
    expect(await halving()).toBe(100);
    // Then 4 hot due buckets of 200 tasks each, which take path 1's whole share.
    for (const q of ['hot0', 'hot1', 'hot2', 'hot3']) {
      await e.putQueue(q, { rate_limit: 1_000_000, rate_burst: 1_000_000 });
      await e.query("select ripresa_v1.enqueue($1, 'job', to_jsonb(g), '{}') from generate_series(1, 200) as g", [q]);
      await holdAll(e, q, e.now.toISOString());
    }
    // Call 2, budget spent, one scope: the halving goes on, its left half (clean) admitted, the right
    // half the halving now. Cut to what pass 0 has beside path 1 (24 rows), its first rows would run
    // whole, unhalved (split 0).
    const second = await flow("- interval '1 second'", 1);
    const raw = JSON.stringify(second);
    expect(second.split, raw).toBe(1);
    expect(await heldUnder(e, id), raw).toBe(50);
    expect(await halving(), raw).toBe(50);
    expect(Number(second.admitted), raw).toBeGreaterThan(50);
    // With scopes enough for a quarantine, it ends with the bad row quarantined and the others ready.
    for (let i = 0; i < 20 && (await heldUnder(e, id)) > 0; i++) await flow("+ interval '10 minutes'", 48);
    expect(await heldUnder(e, id)).toBe(0);
    expect((await e.one<{ s: string }>('select state as s from ripresa.tasks where id = $1', [bad])).s).toBe('quarantined');
    expect(await counts(e)).toEqual({ quarantined: 1, ready: 100, running: 1 });
  });
});

/** Per table, the rows the session's open transaction has inserted, updated and deleted. */
async function ledgerByTable(m: Engine): Promise<Record<string, [number, number, number]>> {
  const rows = await m.query<{ relname: string; ins: number; upd: number; del: number }>(
    `select relname, n_tup_ins::int as ins, n_tup_upd::int as upd, n_tup_del::int as del from pg_stat_xact_user_tables
     where schemaname = 'ripresa' and n_tup_ins + n_tup_upd + n_tup_del > 0 order by relname`);
  return Object.fromEntries(rows.map((r) => [r.relname, [r.ins, r.upd, r.del]]));
}

test.describe('R9: a halving the budget cut short goes on, however large, in parts each batch\'s allowance pays for; pass 0 counts what it skips as locked, and probes its tasks by id', () => {
  for (const iso of ISOLATIONS) {
    test(`public: a visit batch of 498 late holds whose last row raises, cut short by the scopes, then 4 hot due buckets, ${iso}: every next call goes on with the halving (split 1), runs its first part within the allowance and leaves the rest the halving, each call within 500 writes from a zero baseline; the bad row quarantined in 13 scopes`, { timeout: 240_000 }, async ({ db }) => {
      const { e, id } = await publicLateHold(db, 498);
      // The visit's and pass 0's batch order is by id: the row that raises is the last.
      const { bad } = await e.one<{ bad: string }>(
        "select max(id::text) as bad from ripresa.tasks where state = 'held' and held_by = $1", [id]);
      await e.query(`create function public.r9_bad() returns trigger language plpgsql as $$
        begin
          if old.state = 'held' and new.state = 'ready' and new.id = '${bad}'::uuid then
            raise exception using errcode = '22000', message = 'r9 bad row';
          end if;
          return new;
        end $$;
        create trigger r9_bad before update on ripresa.tasks for each row execute function public.r9_bad()`);
      // One call in a fresh backend at the isolation, the budget spent: its writes from a zero baseline
      // (pg_stat_xact counts a rolled-back slice's attempts too, so this is at least what commits).
      const call = async (scopes: number) => {
        const m = await Engine.open(db);
        await m.query("set lock_timeout = '2s'; set statement_timeout = '60s'");
        await m.query(`begin isolation level ${iso}`);
        const zero = (await m.one<{ n: number }>(LEDGER8)).n;
        const { r } = await m.one<{ r: Record<string, number | boolean> }>(
          "select ripresa.tick_flow(ripresa.fence_now(), clock_timestamp() - interval '1 second', $1) as r", [scopes]);
        const writes = (await m.one<{ n: number }>(LEDGER8)).n;
        const tables = await ledgerByTable(m);
        const { halving } = await m.one<{ halving: number }>(
          'select coalesce((select cardinality(ids) from ripresa.tick_bisections where job = 40), 0)::int as halving');
        await m.query('commit');
        return { zero, r, writes, tables, halving, held: await heldUnder(e, id) };
      };
      // Call 1, one scope: the visit's batch of 498 raises, is halved, and the scopes run out.
      const first = await call(1);
      expect(first.r.split, JSON.stringify(first)).toBe(1);
      expect(first.halving, JSON.stringify(first)).toBe(498);
      for (const q of ['hot0', 'hot1', 'hot2', 'hot3']) {
        await e.putQueue(q, { rate_limit: 1_000_000, rate_burst: 1_000_000 });
        await e.query("select ripresa_v1.enqueue($1, 'job', to_jsonb(g), '{}') from generate_series(1, 500) as g", [q]);
        await holdAll(e, q, e.now.toISOString());
      }
      // Call 2, one scope: the halving goes on (split 1). Its first part, the left 249, is more than
      // pass 0's 250 units pay for beside path 1, so 124 of them run and the other 374 stay the
      // halving. Round 8 cut it to 124 rows that ran whole (split 0) and dropped the halving; round 7
      // ran the 249 and re-deferred the other 249 beside path 1, 1,133 writes.
      const second = await call(1);
      const raw = JSON.stringify(second);
      expect(second.zero, raw).toBe(0);
      expect(second.r.split, raw).toBe(1);
      expect(second.r.subxacts, raw).toBe(1);
      expect(second.halving, raw).toBe(374);
      expect(second.held, raw).toBe(374);
      expect(second.writes, raw).toBeLessThanOrEqual(500);
      // The halving's own rows: 124 deferrals deleted with their tasks, nothing re-deferred, the halving
      // deleted and written once.
      expect(second.tables.tick_deferrals, raw).toEqual([0, 0, 124]);
      expect(second.tables.tick_bisections, raw).toEqual([1, 0, 1]);
      // Then two scopes a call (a single row's quarantine takes two): each call goes on with the halving.
      const steps = [first, second];
      for (let i = 0; i < 20 && (await heldUnder(e, id)) > 0; i++) steps.push(await call(2));
      const seen = steps.map((s) => ({ split: s.r.split, subxacts: s.r.subxacts, halving: s.halving, held: s.held, writes: s.writes, zero: s.zero }));
      const all = JSON.stringify(seen);
      for (const s of steps.slice(1)) {
        expect(s.zero, all).toBe(0);
        expect(s.writes, all).toBeLessThanOrEqual(500);
      }
      expect(seen.map((s) => s.halving), all).toEqual([498, 374, 250, 126, 63, 31, 15, 7, 3, 1, 0]);
      expect(seen.map((s) => s.split), all).toEqual([1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 0]);
      expect(seen.map((s) => s.subxacts), all).toEqual([1, 1, 1, 1, 1, 1, 1, 1, 2, 1, 2]);
      expect(seen.reduce((n, s) => n + Number(s.subxacts), 0), all).toBe(13);
      expect((await e.one<{ s: string }>('select state as s from ripresa.tasks where id = $1', [bad])).s).toBe('quarantined');
      expect(await deferralCount(e)).toBe(0);
    });

    test(`public: 5 deferrals due again whose tasks another transaction holds, ${iso}: pass 0 skips them, tries each again in a second and counts them as locked (rule c)`, { timeout: 120_000 }, async ({ db }) => {
      const { e, id } = await publicLateHold(db, 5);
      expect(await deferForFlow(e)).toBe(5);
      const locker = await Engine.open(db);
      await locker.query('begin');
      await locker.query("select 1 from ripresa.tasks where state = 'held' and held_by = $1 for no key update", [id]);
      const m = await Engine.open(db);
      await m.query("set lock_timeout = '2s'; set statement_timeout = '60s'");
      await m.query(`begin isolation level ${iso}`);
      const { r } = await m.one<{ r: Record<string, number | boolean> }>(
        "select ripresa.tick_flow(ripresa.fence_now(), clock_timestamp() - interval '1 second', 48) as r");
      const { relocked } = await m.one<{ relocked: number }>(
        "select count(*)::int as relocked from ripresa.tick_deferrals where job = 40 and reason = 'locked' and until = ripresa.fence_now() + interval '1 second'");
      await m.query('commit');
      const raw = JSON.stringify({ r, relocked });
      expect(relocked, raw).toBe(5);
      expect(r.locked, raw).toBe(5);
      await locker.query('rollback');
      await e.advance(1000);
      for (let i = 0; i < 3 && (await deferralCount(e)); i++) await e.tick();
      expect(await deferralCount(e)).toBe(0);
      expect(await heldUnder(e, id)).toBe(0);
    });
  }

  test('pass 0 takes its deferred tasks by id whatever the statistics: 2,000 late holds enqueued after tasks was analyzed with none held, 250 of them deferred: its selector and its batch\'s admission reach tasks through tasks_pkey only, no Sort, no other index (rule g)', { timeout: 120_000 }, async ({ db }) => {
    const e = await Engine.open(db);
    await e.query("set statement_timeout = '60s'; alter table ripresa.tasks set (autovacuum_enabled = false)");
    await e.putQueue('q', { rate_limit: 1, rate_burst: 1, rate_interval_ms: DAY });
    await e.enqueue('q', 'job', 'running');
    await e.claim('q');
    await e.enqueue('q', 'job', 'anchor');
    await e.claim('q');
    // Statistics taken before any late hold exists: tasks_listed's and tasks_held's 'held' entries
    // look empty.
    await e.query('analyze ripresa.tasks');
    const producer = await Engine.open(db);
    await producer.query('begin');
    await producer.query("select ripresa_v1.enqueue('q', 'job', to_jsonb(g), '{}') from generate_series(1, 2000) as g");
    await e.putQueue('q', { rate_limit: null });
    await e.tick();
    await producer.query('commit');
    await e.query(`select ripresa.tick_defer(40, array_agg(id), ripresa.fence_now(), 0, false, 'locked', '55P03', 'r9 fixture')
                   from (select id from ripresa.tasks where state = 'held' order by id desc limit 250) as t`);
    const plans = await statementPlans(e.client, "select ripresa.tick_flow(ripresa.fence_now(), clock_timestamp() - interval '1 second', 48)");
    const selector = plans.filter((p) => p.query.includes('t.id = any (v_ids)') && p.query.includes("t.state = 'held'"));
    // And the batch's admission of them (flow_admit_rows), the same form.
    const admission = plans.filter((p) => p.query.includes('t.id = any (p_ids)') && p.query.includes("entered_code('admit')"));
    const nodes = (n: PlanNode): PlanNode[] => [n, ...((n.Plans ?? []) as PlanNode[]).flatMap(nodes)];
    const scans = selector.flatMap((p) => nodes(p.plan).filter((n) => n['Relation Name'] === 'tasks'));
    // Its scans of tasks (the ModifyTable node names the relation too, without an index).
    const admits = admission.flatMap((p) => nodes(p.plan).filter((n) => n['Relation Name'] === 'tasks' && String(n['Node Type']).endsWith('Scan')));
    const raw = JSON.stringify({ statements: selector.length, scans, admissions: admission.length, admits, problems: planProblems([...selector, ...admission], 500) });
    // Nonempty: the selector ran and read the deferred tasks, and the admission wrote them.
    expect(selector.length, raw).toBeGreaterThan(0);
    expect(scans.some((n) => Number(n['Actual Rows']) > 0), raw).toBe(true);
    expect(admission.length, raw).toBeGreaterThan(0);
    expect(admits.some((n) => Number(n['Actual Rows']) > 0), raw).toBe(true);
    // Round 8: `t.state = 'held'` beside the ids made tasks_listed a candidate, its scan walked every
    // held entry, and the selector's result was sorted ("Sort over tasks").
    expect(scans.every((n) => n['Index Name'] === 'tasks_pkey'), raw).toBe(true);
    expect(admits.every((n) => n['Index Name'] === 'tasks_pkey'), raw).toBe(true);
    expect(planProblems([...selector, ...admission], 500), raw).toEqual([]);
  });
});


/** Tasks of queue q held by its own bucket (made, 8 shards), with the bucket's held_due set to due. */
async function holdAll(e: Engine, q: string, due: string | null): Promise<void> {
  await e.query("select ripresa.flow_rate_make($1, '', 8, ripresa.fence_now())", [q]);
  await e.query(`update ripresa.tasks as t set state = 'held', held_by = r.id from ripresa.flow_rates as r
                 where t.queue = $1 and r.queue = $1 and r.key = '' and r.shard = 0`, [q]);
  await e.query("update ripresa.flow_rates set held_due = $2::timestamptz where queue = $1 and key = '' and shard = 0", [q, due]);
}

test.describe('Astra6: every path progresses under sustained due demand (contract section 8(d))', () => {
  test('12 hot due buckets that fill every call, with the budget spent: the first call still admits a bucket with no due time, moves a late hold and retires a removed rate, within 500', async ({ db }) => {
    const e = await Engine.open(db);
    for (let i = 0; i < 12; i++) {
      const q = `hot${i}`;
      await e.putQueue(q, { rate_limit: 1_000_000, rate_burst: 1_000_000 });
      await e.query("select ripresa_v1.enqueue($1, 'job', to_jsonb(g), '{}') from generate_series(1, 1000) as g", [q]);
      await holdAll(e, q, e.now.toISOString());
    }
    // A bucket holding a task with no due time (enqueue's unlocked hold): the visit's.
    await e.putQueue('late', { rate_limit: 1000 });
    await e.enqueue('late', 'job', 'late');
    await holdAll(e, 'late', null);
    // A late hold naming nothing under a queue with a rate: the visit moves it to the bucket.
    await e.putQueue('orphan', { rate_limit: 1000 });
    const orphan = await e.enqueue('orphan', 'job', 'orphan');
    await e.query("update ripresa.tasks set state = 'held', held_by = 1099511627776 where id = $1", [orphan]);
    // A removed rate whose bucket holds a task due long after: the retirement's.
    await e.putQueue('retire', { rate_limit: 1000 });
    await e.enqueue('retire', 'job', 'retire');
    await holdAll(e, 'retire', '2030-01-02T00:00:00.000Z');
    await e.putQueue('retire', { rate_limit: null });
    const hot = Array.from({ length: 12 }, (_, i) => `hot${i}`);
    const before = await snapshot(e, [...hot, 'late', 'orphan', 'retire']);
    await e.advance(1);
    const first = await expiredFlow(e);
    expect(await changed(e, before)).toBeLessThanOrEqual(500);
    // The hot buckets still compete: due work admitted and more left.
    expect(first.admitted).toBeGreaterThan(0);
    expect(first.more).toBe(true);
    expect(await counts(e, 'late')).toEqual({ ready: 1 });
    expect(await counts(e, 'retire')).toEqual({ ready: 1 });
    expect(await heldByNothing(e)).toBe(0);
    expect(await e.query("select key from ripresa.flow_rates where queue = 'retire'")).toEqual([]);
    expect(await e.query('select queue from ripresa.flow_rates_retire')).toEqual([]);
    // And path 1 goes round the hot buckets in due order: every one admits within 12 calls. A
    // bucket the allowance cut is due again at the call's time, behind those due before it; the
    // clock moves on between calls, as a real one does (a frozen one would tie them).
    for (let i = 0; i < 11; i++) {
      await e.advance(1);
      const step = await snapshot(e, hot);
      await expiredFlow(e);
      expect(await changed(e, step), `call ${i + 2}`).toBeLessThanOrEqual(500);
    }
    for (const q of hot) expect((await counts(e, q)).ready ?? 0, q).toBeGreaterThan(0);
  });

  test('60 removed queues, another transaction holding one shard of each of the first 59: the retirement goes round them and releases the last queue\'s task within 3 calls', async ({ db }) => {
    const e = await Engine.open(db);
    const queues = Array.from({ length: 60 }, (_, i) => `r${String(i).padStart(2, '0')}`);
    for (const q of queues) {
      await e.putQueue(q, { rate_limit: 1000 });
      await e.query("select ripresa.flow_rate_make($1, '', 8, ripresa.fence_now())", [q]);
    }
    await e.enqueue('r59', 'job', 'last');
    await holdAll(e, 'r59', '2030-01-02T00:00:00.000Z');
    for (const q of queues) await e.putQueue(q, { rate_limit: null });
    const locker = await Engine.open(db);
    await locker.query('begin');
    await locker.query("select 1 from ripresa.flow_rates where queue = any ($1) and shard = 7 for no key update", [queues.slice(0, 59)]);
    for (let i = 0; i < 3 && (await counts(e, 'r59')).held; i++) await e.tick();
    expect(await counts(e, 'r59')).toEqual({ ready: 1 });
    expect(await e.query("select key from ripresa.flow_rates where queue = 'r59'")).toEqual([]);
    // The busy ones wait for their shards, and are retired once those are free.
    expect((await e.one<{ n: number }>('select count(*)::int as n from ripresa.flow_rates_retire')).n).toBe(59);
    await locker.query('rollback');
    for (let i = 0; i < 3; i++) await e.tick();
    expect(await e.query('select queue from ripresa.flow_rates_retire')).toEqual([]);
    expect((await e.one<{ n: number }>('select count(*)::int as n from ripresa.flow_rates')).n).toBe(0);
  });
});

/** The queue's bucket's held_due, in ms after the session's time (null: none). */
async function dueMs(e: Engine, q: string): Promise<number | null> {
  const { ms } = await e.one<{ ms: string | null }>(
    "select extract(epoch from held_due - ripresa.fence_now()) * 1000 as ms from ripresa.flow_rates where queue = $1 and key = '' and shard = 0", [q]);
  return ms === null ? null : Number(ms);
}

/**
 * What the scans of flow_rates in the statements `match` picks read, from their actual plans: the
 * statements run, the rows the scans returned and those a filter removed (each times its loops), and
 * the indexes they used (a node type when none).
 */
function flowRatesScans(plans: StatementPlan[], match: (query: string) => boolean):
  { statements: number; rows: number; removed: number; indexes: string[] } {
  let statements = 0;
  let rows = 0;
  let removed = 0;
  const indexes = new Set<string>();
  const visit = (n: PlanNode): void => {
    if (n['Relation Name'] === 'flow_rates') {
      const loops = Number(n['Actual Loops'] ?? 1);
      rows += loops * Number(n['Actual Rows'] ?? 0);
      removed += loops * Number(n['Rows Removed by Filter'] ?? 0);
      indexes.add(n['Index Name'] ?? n['Node Type']);
    }
    for (const c of n.Plans ?? []) visit(c);
  };
  for (const p of plans) {
    if (!match(p.query.replace(/\s+/g, ' '))) continue;
    statements++;
    visit(p.plan);
  }
  return { statements, rows, removed, indexes: [...indexes].sort() };
}

/** The level of each flow_rates index's root (0: the root is the only page), by pageinspect's bt_metap. */
async function btLevels(e: Engine): Promise<Record<string, number>> {
  await e.query('create extension if not exists pageinspect');
  const out: Record<string, number> = {};
  for (const name of ['flow_rates_due', 'flow_rates_queue_due', 'flow_rates_id_shard']) {
    out[name] = Number((await e.one<{ level: number }>('select level from bt_metap($1)', [`ripresa.${name}`])).level);
  }
  return out;
}

test.describe('Astra R3: held tasks another transaction holds never keep a bucket\'s walk from those behind them (contract section 8(d))', () => {
  for (const prefix of [400, 500]) {
    test(`601 held tasks, the oldest ${prefix} locked by another transaction, the budget spent: the ${601 - prefix} behind them are admitted within 3 calls, each within 500; then the bucket backs off 100 ms; the locked ones once free`, async ({ db }) => {
      const e = await Engine.open(db);
      await e.query("set lock_timeout = '1s'; set statement_timeout = '10s'");
      await e.putQueue('q', { rate_limit: 1_000_000, rate_burst: 1_000_000 });
      await e.query("select ripresa_v1.enqueue('q', 'job', to_jsonb(g), '{}') from generate_series(1, 601) as g");
      await holdAll(e, 'q', e.now.toISOString());
      const locker = await Engine.open(db);
      await locker.query('begin');
      await locker.query(`select id from ripresa.tasks where queue = 'q' order by claim_rank, run_at, id limit $1
                          for no key update`, [prefix]);
      for (let i = 0; i < 3 && ((await counts(e)).ready ?? 0) < 601 - prefix; i++) {
        await e.advance(1);
        const step = await snapshot(e, ['q']);
        await expiredFlow(e);
        expect(await changed(e, step), `call ${i + 1}`).toBeLessThanOrEqual(500);
      }
      expect(await counts(e)).toEqual({ held: prefix, ready: 601 - prefix });
      // Walked round once with only locked tasks left: room it can't use, 100 ms on, not hot.
      expect(await dueMs(e, 'q')).toBe(100);
      await e.advance(1);
      await expiredFlow(e);
      expect(await dueMs(e, 'q')).toBe(99);
      expect(await counts(e)).toEqual({ held: prefix, ready: 601 - prefix });
      await locker.query('rollback');
      await e.advance(100);
      for (let i = 0; i < 3 && (await counts(e)).held; i++) await e.tick();
      expect(await counts(e)).toEqual({ ready: 601 });
      expect(await dueMs(e, 'q')).toBeNull();
    });
  }

  test('a walk the row limit cuts goes on after the last task it read; one that reaches the last task starts again from the first', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { rate_limit: 1_000_000, rate_burst: 1_000_000 });
    await e.query("select ripresa_v1.enqueue('q', 'job', to_jsonb(g), '{}') from generate_series(1, 30) as g");
    await holdAll(e, 'q', e.now.toISOString());
    const order = (await e.query<{ id: string }>(
      "select id::text from ripresa.tasks where queue = 'q' order by claim_rank, run_at, id")).map((r) => r.id);
    const locker = await Engine.open(db);
    await locker.query('begin');
    await locker.query("select 1 from ripresa.tasks where id = any ($1) for no key update", [order.slice(0, 20)]);
    const cursor = async () => (await e.one<{ id: string | null }>(
      "select held_after_id::text as id from ripresa.flow_rates where queue = 'q' and key = '' and shard = 0")).id;
    // An allowance for 10 rows past the bucket's cost: 10 locked tasks read, nothing changed.
    const cost = (await e.one<{ c: number }>(
      "select ripresa.flow_rate_open_cost(q, '') as c from ripresa.queues as q where q.name = 'q'")).c;
    let w = await e.one<{ o_admitted: number; o_capped: boolean }>(
      "select * from ripresa.flow_rate_admit_work('q', '', ripresa.fence_now(), 1000, $1)", [cost + 10]);
    expect(w).toMatchObject({ o_admitted: 0, o_capped: true });
    expect(await cursor()).toBe(order[9] as string);
    w = await e.one("select * from ripresa.flow_rate_admit_work('q', '', ripresa.fence_now(), 1000, $1)", [cost + 10]);
    expect(w).toMatchObject({ o_admitted: 0, o_capped: true });
    expect(await cursor()).toBe(order[19] as string);
    // Past the locked ones: the 10 behind them, the last task reached (an 11th row allowed), back to
    // the first.
    w = await e.one("select * from ripresa.flow_rate_admit_work('q', '', ripresa.fence_now(), 1000, $1)", [cost + 11]);
    expect(w).toMatchObject({ o_admitted: 10 });
    expect(await cursor()).toBeNull();
    expect(await counts(e)).toEqual({ held: 20, ready: 10 });
    await locker.query('rollback');
    w = await e.one("select * from ripresa.flow_rate_admit_work('q', '', ripresa.fence_now(), 1000, $1)", [cost + 30]);
    expect(w).toMatchObject({ o_admitted: 20 });
    expect(await counts(e)).toEqual({ ready: 30 });
  });

  test('path 5: a claim whose queue has 100 or 2000 due buckets, every one another transaction\'s, reads 10 candidates and makes 10 lock probes, unfiltered, passes the claim plan guard, and its buffers less its index descents stay within 1.2x', async ({ db }) => {
    const measure = async (size: number) => {
      const e = await Engine.open(db);
      const q = `c${size}`;
      await e.putQueue(q, { rate_limit_per_key: 1, rate_burst_per_key: 1 });
      await e.query("select ripresa.flow_rate_make($1, 'k' || g::text, 1, ripresa.fence_now()) from generate_series(1, $2) as g", [q, size]);
      await e.query("select ripresa_v1.enqueue($1, 'unsupported', null, jsonb_build_object('concurrency_key', 'k' || g::text)) from generate_series(1, $2) as g", [q, size]);
      await e.query(`update ripresa.tasks as t set state = 'held', held_by = r.id from ripresa.flow_rates as r
                     where t.queue = $1 and r.queue = $1 and t.flow_key = r.key and r.shard = 0`, [q]);
      await e.query('update ripresa.flow_rates set held_due = ripresa.fence_now() where queue = $1 and shard = 0', [q]);
      await e.query('vacuum analyze ripresa.flow_rates');
      await e.query('vacuum analyze ripresa.tasks');
      const blocker = await Engine.open(db);
      await blocker.query('begin');
      await blocker.query('select id from ripresa.flow_rates where queue = $1 for no key update', [q]);
      try {
        await e.query("set lock_timeout = '1s'; set statement_timeout = '10s'");
        const sql = claimSql(q, [{ task: 'job', version: 1 }], 1);
        expect(await e.query(sql)).toEqual([]);
        const plans = await statementPlans(e.client, sql);
        const buffers = await callBuffers(e.client, sql);
        const candidates = flowRatesScans(plans, (s) => s.includes('order by r.queue, r.held_due'));
        const locks = flowRatesScans(plans, (s) => s.includes('r.id = b.id'));
        const levels = await btLevels(e);
        return {
          size, buffers, problems: planProblems(plans), candidates, locks, levels,
          // Less one page per level above the leaves for each descent: the candidates' statement's
          // of flow_rates_queue_due, each lock probe's of flow_rates_id_shard.
          normalized: buffers - candidates.statements * (levels.flow_rates_queue_due ?? 0)
            - locks.statements * (levels.flow_rates_id_shard ?? 0),
        };
      } finally {
        await blocker.query('rollback');
      }
    };
    const small = await measure(100);
    const big = await measure(2000);
    const raw = JSON.stringify({ small, big });
    expect(big.problems).toEqual([]);
    for (const m of [small, big]) {
      // Structural (coordinator's ruling on Astra R3's guard): one candidate statement on
      // flow_rates_queue_due reading exactly the queue's first 10 due entries, nothing filtered;
      // then at most 10 exact-id probes of flow_rates_id_shard, one row each, nothing filtered.
      expect({ candidates: m.candidates, locks: m.locks }, raw).toEqual({
        candidates: { statements: 1, rows: 10, removed: 0, indexes: ['flow_rates_queue_due'] },
        locks: { statements: 10, rows: 10, removed: 0, indexes: ['flow_rates_id_shard'] },
      });
    }
    // The raw buffers (measured 47 and 58) grow only by the indexes' depth: both go from a single
    // page (level 0) to a root over leaves (level 1) between 100 and 2,100 buckets, 11 descents one
    // page deeper (bg-18's geometry: 47/58/58/58 to 50,000). Height-normalized, 1.2x as reviewed;
    // no allowance beyond the measured levels.
    expect(big.normalized, raw).toBeLessThanOrEqual(small.normalized * 1.2);
  });

  test('path 1: due buckets another transaction holds cost one charged probe each, 100 a call: 100 candidates and 100 lock probes, unfiltered, with 100 or 2000 of them, buffers less index descents within 1.2x; the bucket due after them is reached within the round', async ({ db }) => {
    const e = await Engine.open(db);
    await e.query("set lock_timeout = '1s'; set statement_timeout = '10s'");
    await e.putQueue('busy', { rate_limit_per_key: 1, rate_burst_per_key: 1 });
    const addBusy = async (from: number, to: number) => {
      await e.query("select ripresa.flow_rate_make('busy', 'k' || g::text, 1, ripresa.fence_now()) from generate_series($1::int, $2::int) as g", [from, to]);
      // Due a second ago, before the free bucket: every round meets them first.
      await e.query("update ripresa.flow_rates set held_due = ripresa.fence_now() - interval '1 second' where queue = 'busy' and shard = 0");
    };
    await addBusy(1, 100);
    await e.putQueue('free', { rate_limit: 1_000_000, rate_burst: 1_000_000 });
    await e.enqueue('free', 'job', 'free');
    await holdAll(e, 'free', e.now.toISOString());
    const locker = await Engine.open(db);
    const lockBusy = async () => {
      await locker.query('begin');
      await locker.query("select 1 from ripresa.flow_rates where queue = 'busy' for no key update");
    };
    const run = "select * from ripresa.flow_rate_due_run(ripresa.fence_now(), 400)";
    // statementPlans and callBuffers roll back: each measure starts from the same position (the
    // first). Both sizes vacuumed alike, each in a session of its own (no plan cached across them).
    // At 101 due buckets (two heap pages) the planner rightly prefers sequential scans; the small
    // measure forbids them, so it runs the plan shape the large one chooses by itself, which is what
    // the comparison is of (the large one's plans are checked as chosen).
    const measure = async (forceIndex: boolean) => {
      await e.query('vacuum analyze ripresa.flow_rates');
      const m = await Engine.open(db);
      if (forceIndex) await m.query('set enable_seqscan = off');
      await lockBusy();
      try {
        const plans = await statementPlans(m.client, run);
        const buffers = await callBuffers(m.client, run);
        const candidates = flowRatesScans(plans, (s) => s.includes('order by r.held_due, r.id limit 1'));
        const locks = flowRatesScans(plans, (s) => s.includes('r.id = b.id'));
        const levels = await btLevels(m);
        return {
          buffers, problems: planProblems(plans), candidates, locks, levels,
          // Less one page per level above the leaves for each descent: each candidate's of
          // flow_rates_due, each lock probe's of flow_rates_id_shard.
          normalized: buffers - candidates.statements * (levels.flow_rates_due ?? 0)
            - locks.statements * (levels.flow_rates_id_shard ?? 0),
        };
      } finally {
        await locker.query('rollback');
      }
    };
    const small = await measure(true);
    await addBusy(101, 2000);
    const big = await measure(false);
    const raw = JSON.stringify({ small, big });
    expect(big.problems).toEqual([]);
    for (const m of [small, big]) {
      // Structural: 100 candidates, one flow_rates_due entry each, and 100 exact-id probes of
      // flow_rates_id_shard, one row each, nothing filtered (the scan past locked buckets before
      // round 4 read 2,000 rows a probe).
      expect({ candidates: m.candidates, locks: m.locks }, raw).toEqual({
        candidates: { statements: 100, rows: 100, removed: 0, indexes: ['flow_rates_due'] },
        locks: { statements: 100, rows: 100, removed: 0, indexes: ['flow_rates_id_shard'] },
      });
    }
    // The raw buffers grow only by the indexes' depth (each a single page at 101 buckets, a root over
    // leaves at 2,001: 200 descents one page deeper); each candidate and probe reads one heap page
    // whatever the heap's size. Height-normalized, 1.2x (before round 4: 8,208 at 2000).
    expect(big.normalized, raw).toBeLessThanOrEqual(small.normalized * 1.2);
    await lockBusy();
    // 100 examined, each its probe, and the position's write: nothing admitted yet.
    expect(await e.one(run)).toEqual({ o_admitted: 0, o_work: 101, o_more: false });
    let calls = 1;
    while ((await counts(e, 'free')).held && calls < 25) {
      await e.one(run);
      calls++;
    }
    expect(await counts(e, 'free')).toEqual({ ready: 1 });
    // 2000 locked ahead of it, 100 a call: the 21st call reaches it.
    expect(calls).toBe(21);
    await locker.query('rollback');
  });
});

test.describe('Astra R3: the retirement charges its round robin cursor\'s write', () => {
  async function sweepXmin(e: Engine): Promise<string> {
    return (await e.one<{ x: string }>('select xmin::text as x from ripresa.flow_sweep where one')).x;
  }

  test('a call whose only marker is another transaction\'s charges its probe and writes nothing; one that begins a queue charges the cursor\'s write, and none is examined without room for it', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { rate_limit: 1000 });
    await e.query("select ripresa.flow_rate_make('q', '', 1, ripresa.fence_now())");
    await e.putQueue('q', { rate_limit: null });
    await e.query("update ripresa.flow_sweep set rates_retire_after = 'q' where one");
    const locker = await Engine.open(db);
    await locker.query('begin');
    await locker.query("select 1 from ripresa.flow_rates_retire where queue = 'q' for update");
    const before = await sweepXmin(e);
    // 21 is less than a queue's probe and write (2), its bucket's retirement (19) and the cursor (1):
    // nothing examined.
    expect(await e.one('select o_work, o_retired from ripresa.flow_rate_retire_run(21)')).toEqual({ o_work: 0, o_retired: 0 });
    // Examined (wrapped past 'q' to it): its probe charged (Astra R4), passed over; the cursor
    // came round to 'q' again, so not written.
    for (const work of [22, 500]) {
      expect(await e.one(`select o_work, o_retired from ripresa.flow_rate_retire_run(${work})`)).toEqual({ o_work: 1, o_retired: 0 });
    }
    expect(await sweepXmin(e)).toBe(before);
    expect(await e.one('select rates_retire_after as a from ripresa.flow_sweep where one')).toEqual({ a: 'q' });
    await locker.query('rollback');
    // The marker free: still nothing examined at 21.
    expect(await e.one('select o_work from ripresa.flow_rate_retire_run(21)')).toEqual({ o_work: 0 });
    expect(await sweepXmin(e)).toBe(before);
    // Begun from the start (wrapped past 'q' to it): the bucket retired, the cursor unchanged ('q'
    // again), so not written; then a second queue moves it and the write is charged.
    const one = await e.one<{ o_work: number; o_retired: number }>('select o_work, o_retired from ripresa.flow_rate_retire_run(22)');
    expect(one.o_retired).toBe(1);
    expect(await sweepXmin(e)).toBe(before);
    await e.putQueue('r', { rate_limit: 1000 });
    await e.query("select ripresa.flow_rate_make('r', '', 1, ripresa.fence_now())");
    await e.putQueue('r', { rate_limit: null });
    const lone = await e.one<{ o_work: number; o_retired: number }>('select o_work, o_retired from ripresa.flow_rate_retire_run(500)');
    expect(lone.o_retired).toBe(1);
    // It began 'r', then wrapped to the start and found no queue left: the cursor moved to ''.
    expect(await e.one('select rates_retire_after as a from ripresa.flow_sweep where one')).toEqual({ a: '' });
    expect(await sweepXmin(e)).not.toBe(before);
    // Same queue shape as 'q' (one shard, no task): the cursor's write is the one unit more.
    expect(lone.o_work).toBe(one.o_work + 1);
  });
});

/** The release position of held_by `id` (flow_rates_release), null: none. */
async function releaseAfter(e: Engine, id: string): Promise<string | null> {
  const row = await e.query<{ a: string }>('select after_id::text as a from ripresa.flow_rates_release where held_by = $1', [id]);
  return row[0]?.a ?? null;
}

test.describe('Astra R4: a removal\'s release and the retirement\'s markers never keep progress behind what another transaction holds (contract section 8(d))', () => {
  test('601 held, the oldest 500 locked by another transaction, the rate removed and the budget spent: the 101 behind them are released within 3 calls, each within 500; the locked ones and the bucket once free', async ({ db }) => {
    const e = await Engine.open(db);
    await e.query("set lock_timeout = '1s'; set statement_timeout = '10s'");
    await e.putQueue('q', { rate_limit: 1_000_000, rate_burst: 1_000_000 });
    await e.query("select ripresa_v1.enqueue('q', 'job', to_jsonb(g), '{}') from generate_series(1, 601) as g");
    await holdAll(e, 'q', e.now.toISOString());
    const id = (await e.one<{ id: string }>("select id::text from ripresa.flow_rates where queue = 'q' and shard = 0")).id;
    const locker = await Engine.open(db);
    await locker.query('begin');
    await locker.query("select id from ripresa.tasks where queue = 'q' order by claim_rank, run_at, id limit 500 for no key update");
    await e.putQueue('q', { rate_limit: null });
    for (let i = 0; i < 3 && ((await counts(e)).ready ?? 0) < 101; i++) {
      await e.advance(1);
      const step = await snapshot(e, ['q']);
      await expiredFlow(e);
      expect(await changed(e, step), `call ${i + 1}`).toBeLessThanOrEqual(500);
    }
    expect(await counts(e)).toEqual({ held: 500, ready: 101 });
    // Still held: the bucket stays, and so does its marker.
    expect((await e.one<{ n: number }>("select count(*)::int as n from ripresa.flow_rates where queue = 'q'")).n).toBe(8);
    expect(await e.query('select queue from ripresa.flow_rates_retire')).toEqual([{ queue: 'q' }]);
    await locker.query('rollback');
    for (let i = 0; i < 4 && (await counts(e)).held; i++) await e.tick();
    expect(await counts(e)).toEqual({ ready: 601 });
    for (let i = 0; i < 2; i++) await e.tick();
    expect(await e.query("select key from ripresa.flow_rates where queue = 'q'")).toEqual([]);
    expect(await e.query('select queue from ripresa.flow_rates_retire')).toEqual([]);
    expect(await releaseAfter(e, id)).toBeNull();
  });

  test('a release its row limit cuts goes on after the last task it read, locked ones charged; one that reaches the last task, even exactly at its row limit, deletes its position and starts again from the first', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { rate_limit: 1_000_000, rate_burst: 1_000_000 });
    await e.query("select ripresa_v1.enqueue('q', 'job', to_jsonb(g), '{}') from generate_series(1, 30) as g");
    await holdAll(e, 'q', e.now.toISOString());
    await e.putQueue('q', { rate_limit: null });
    const id = (await e.one<{ id: string }>("select id::text from ripresa.flow_rates where queue = 'q' and shard = 0")).id;
    const order = (await e.query<{ id: string }>(
      "select id::text from ripresa.tasks where queue = 'q' order by claim_rank, run_at, id")).map((r) => r.id);
    const locker = await Engine.open(db);
    await locker.query('begin');
    await locker.query('select 1 from ripresa.tasks where id = any ($1) for no key update', [order.slice(0, 20)]);
    const release = async () => e.one<{ o_released: number; o_work: number; o_capped: boolean }>(
      'select * from ripresa.flow_rate_release_work($1, ripresa.fence_now(), 11)', [id]);
    // 11: 10 rows and the position's write. 10 locked tasks read and charged, nothing released.
    expect(await release()).toEqual({ o_released: 0, o_work: 11, o_capped: true });
    expect(await releaseAfter(e, id)).toBe(order[9] as string);
    expect(await release()).toEqual({ o_released: 0, o_work: 11, o_capped: true });
    expect(await releaseAfter(e, id)).toBe(order[19] as string);
    // The 10 free ones behind the 20 locked, exactly the row limit: no task after the last (the
    // look-ahead), so the walk reached the end and deletes the position (1), not capped. Before
    // round 7 it recorded a position after the last task (`order[29]`), capped, and a late hold's
    // whose last tasks then left held another way was never deleted.
    expect(await release()).toEqual({ o_released: 10, o_work: 11, o_capped: false });
    expect(await releaseAfter(e, id)).toBeNull();
    expect(await counts(e)).toEqual({ held: 20, ready: 10 });
    // The next walk from the first.
    expect(await release()).toEqual({ o_released: 0, o_work: 11, o_capped: true });
    expect(await releaseAfter(e, id)).toBe(order[9] as string);
    await locker.query('rollback');
  });

  test('a late hold of 601 under an id that names nothing, the oldest 500 locked by another transaction: the visit moves the 101 behind them to the queue\'s bucket within 4 calls; the rest once free, and no position is left', async ({ db }) => {
    const e = await Engine.open(db);
    await e.query("set lock_timeout = '1s'; set statement_timeout = '10s'");
    await e.putQueue('q', { rate_limit: 1_000_000, rate_burst: 1_000_000 });
    await e.query("select ripresa_v1.enqueue('q', 'job', to_jsonb(g), '{}') from generate_series(1, 601) as g");
    // Held by an id no bucket or limit has (a retired bucket's), as enqueue's late hold leaves them.
    const gone = '999999999999';
    await e.query("update ripresa.tasks set state = 'held', held_by = $1 where queue = 'q'", [gone]);
    const locker = await Engine.open(db);
    await locker.query('begin');
    await locker.query("select id from ripresa.tasks where queue = 'q' order by claim_rank, run_at, id limit 500 for no key update");
    const under = async () => (await e.one<{ n: number }>("select count(*)::int as n from ripresa.tasks where state = 'held' and held_by = $1", [gone])).n;
    let calls = 0;
    while ((await under()) > 500 && calls < 6) {
      await e.advance(1);
      await expiredFlow(e);
      calls++;
    }
    expect(await under()).toBe(500);
    expect(calls).toBeLessThanOrEqual(4);
    await locker.query('rollback');
    for (let i = 0; i < 4 && (await under()); i++) await e.tick();
    expect(await under()).toBe(0);
    expect(await heldByNothing(e)).toBe(0);
    expect(await releaseAfter(e, gone)).toBeNull();
  });

  test('2,000 removed queues whose markers another transaction holds, then one free: each call examines at most 100, each probe charged, its plans bounded; the free one is retired at the 21st call', { timeout: 120_000 }, async ({ db }) => {
    const e = await Engine.open(db);
    await e.query("set lock_timeout = '1s'; set statement_timeout = '20s'");
    await e.query(`select ripresa_v1.put_queue('m' || lpad(g::text, 5, '0'), '{"rate_limit": 1}') from generate_series(1, 2000) as g`);
    await e.query("select ripresa.flow_rate_make('m' || lpad(g::text, 5, '0'), '', 1, ripresa.fence_now()) from generate_series(1, 2000) as g");
    await e.query(`select ripresa_v1.put_queue('m' || lpad(g::text, 5, '0'), '{"rate_limit": null}') from generate_series(1, 2000) as g`);
    await e.putQueue('z', { rate_limit: 1_000_000, rate_burst: 1_000_000 });
    await e.enqueue('z', 'job', 'last');
    await holdAll(e, 'z', '2030-01-02T00:00:00.000Z');
    await e.putQueue('z', { rate_limit: null });
    await e.query('vacuum analyze ripresa.flow_rates_retire');
    const locker = await Engine.open(db);
    await locker.query('begin');
    await locker.query("select 1 from ripresa.flow_rates_retire where queue <> 'z' for update");
    const run = 'select * from ripresa.flow_rate_retire_run(500)';
    // Every statement of the call, and the public tick's statements on the markers, read at most the
    // 100 examined, by index (before round 5 a SKIP LOCKED scan read all 2,000, uncharged, and the
    // existence test could be a sequential scan).
    const onMarkers = (plans: Awaited<ReturnType<typeof statementPlans>>) => plans.filter((p) => p.query.includes('flow_rates_retire'));
    expect(planProblems(await statementPlans(e.client, run), 150)).toEqual([]);
    const tickPlans = await statementPlans(e.client, 'select * from ripresa_v1.tick(null, 1000)');
    expect(planProblems(onMarkers(tickPlans), 150)).toEqual([]);
    // Round 7: the measure nonempty, selected by relation as well as by text (100 candidates and 100
    // lock probes at least).
    expect(onRelation(tickPlans, 'flow_rates_retire').length).toBeGreaterThanOrEqual(200);
    expect(planProblems(onRelation(tickPlans, 'flow_rates_retire'), 150)).toEqual([]);
    // 100 examined, each its charged probe, and the cursor's write; nothing begun.
    expect(await e.one(run)).toEqual({ o_released: 0, o_retired: 0, o_work: 101, o_more: false });
    let calls = 1;
    while ((await counts(e, 'z')).held && calls < 25) {
      await e.one(run);
      calls++;
    }
    expect(await counts(e, 'z')).toEqual({ ready: 1 });
    // 2,000 held ahead of it, 100 a call.
    expect(calls).toBe(21);
    expect(await e.query("select queue from ripresa.flow_rates_retire where queue = 'z'")).toEqual([]);
    await locker.query('rollback');
  });

  test('a call that starts at the markers\' end goes round to the start, up to where it started: three removed queues before its cursor are all retired in one call', async ({ db }) => {
    const e = await Engine.open(db);
    for (const q of ['a', 'b', 'c']) {
      await e.putQueue(q, { rate_limit: 1000 });
      await e.query("select ripresa.flow_rate_make($1, '', 1, ripresa.fence_now())", [q]);
      await e.putQueue(q, { rate_limit: null });
    }
    await e.query("update ripresa.flow_sweep set rates_retire_after = 'c' where one");
    expect(await e.one('select o_retired, o_more from ripresa.flow_rate_retire_run(500)')).toEqual({ o_retired: 3, o_more: false });
    expect(await e.query('select queue from ripresa.flow_rates_retire')).toEqual([]);
    // Round to where it started ('c'): the cursor unchanged.
    expect(await e.one('select rates_retire_after as a from ripresa.flow_sweep where one')).toEqual({ a: 'c' });
  });
});

/**
 * bg-25's public state (.empryo/rates-r5-public-latehold.mts), by public calls only: a rate of 1 a
 * day on q, one task running and one held by the bucket; a producer's uncommitted enqueue of `n`
 * more (held by that bucket, invisible to the job); the rate removed and a tick retiring the bucket;
 * then the producer commits. The `n` late holds name the retired bucket's id, under a queue with no
 * rate.
 */
async function publicLateHold(db: Parameters<typeof Engine.open>[0], n: number, options: Record<string, unknown> = {}): Promise<{ e: Engine; id: string }> {
  const e = await Engine.open(db);
  await e.query("set lock_timeout = '1s'; set statement_timeout = '20s'");
  await e.putQueue('q', { rate_limit: 1, rate_burst: 1, rate_interval_ms: DAY });
  await e.enqueue('q', 'job', 'running');
  expect(await e.claim('q')).toHaveLength(1);
  await e.enqueue('q', 'job', 'anchor');
  expect(await e.claim('q')).toHaveLength(0);
  const { id } = await e.one<{ id: string }>("select id::text from ripresa.flow_rates where queue = 'q' and shard = 0");
  const producer = await Engine.open(db);
  await producer.query('begin');
  await producer.query("select ripresa_v1.enqueue('q', 'job', to_jsonb(g), $2::jsonb) from generate_series(1, $1) as g", [n, JSON.stringify(options)]);
  await e.putQueue('q', { rate_limit: null });
  await e.tick();
  expect((await e.one<{ n: number }>('select count(*)::int as n from ripresa.flow_rates')).n).toBe(0);
  await producer.query('commit');
  expect(await heldUnder(e, id)).toBe(n);
  return { e, id };
}

async function heldUnder(e: Engine, id: string): Promise<number> {
  return (await e.one<{ n: number }>("select count(*)::int as n from ripresa.tasks where state = 'held' and held_by = $1", [id])).n;
}

/** The most rows any scan of tasks read in the statements that use tasks_held, and how many those are. */
function tasksHeldReads(plans: StatementPlan[]): { statements: number; maxRead: number } {
  let statements = 0;
  let maxRead = 0;
  for (const s of plans) {
    const nodes: PlanNode[] = [];
    const visit = (n: PlanNode): void => {
      nodes.push(n);
      for (const c of (n.Plans ?? []) as PlanNode[]) visit(c);
    };
    visit(s.plan);
    if (!nodes.some((n) => n['Index Name'] === 'tasks_held')) continue;
    statements++;
    for (const n of nodes) {
      if (n['Relation Name'] !== 'tasks') continue;
      const read = Number(n['Actual Loops'] ?? 1) * (Number(n['Actual Rows'] ?? 0) + Number(n['Rows Removed by Filter'] ?? 0));
      maxRead = Math.max(maxRead, read);
    }
  }
  return { statements, maxRead };
}

/**
 * One flow job call with a budget that ended a second ago and exception scopes, so the visit's
 * batches run (with none, as expiredFlow, the slot admission's batch admits nothing).
 */
async function expiredFlowScoped(e: Engine): Promise<void> {
  await e.one("select ripresa.tick_flow(ripresa.fence_now(), clock_timestamp() - interval '1 second', 100) as r");
}

test.describe('bg-25: late holds of a rate\'s final removal, under a queue with no rate, never read past what another transaction holds unbounded (contract section 8(d))', () => {
  test('public: 2,000 late holds, every one locked by another transaction: the public tick reads at most one window of them (under 500), takes none and keeps its position; once free, all ready and no position left', { timeout: 120_000 }, async ({ db }) => {
    const { e, id } = await publicLateHold(db, 2000);
    await e.query('vacuum analyze ripresa.tasks');
    const locker = await Engine.open(db);
    await locker.query('begin');
    await locker.query("select id from ripresa.tasks where state = 'held' for no key update");
    const sql = 'select * from ripresa_v1.tick(null, 1)';
    // Before: the visit's LIMIT ... SKIP LOCKED selection read all 2,000 ("Index Scan on tasks read
    // 2000 rows"), uncharged, every call. Now one window: 499 (the allowance less the position's
    // unit) and its look-ahead. Selected by relation and index, not by statement text, and asserted
    // nonempty and multi-row, so the measure is of the window itself (bg-25's caution).
    const plans = await statementPlans(e.client, sql);
    const onHeld = plans.filter((p) => tasksHeldReads([p]).statements > 0);
    const reads = tasksHeldReads(plans);
    const raw = JSON.stringify({ reads, problems: planProblems(onHeld, 500) });
    expect(reads.statements, raw).toBeGreaterThan(0);
    expect(reads.maxRead, raw).toBeGreaterThan(100);
    expect(reads.maxRead, raw).toBeLessThanOrEqual(500);
    expect(planProblems(onHeld, 500), raw).toEqual([]);
    // A real call: nothing taken, the window's position kept for the next.
    await expiredFlowScoped(e);
    expect(await heldUnder(e, id)).toBe(2000);
    expect(await releaseAfter(e, id)).not.toBeNull();
    await locker.query('rollback');
    for (let i = 0; i < 6 && (await heldUnder(e, id)); i++) await e.tick();
    expect(await heldUnder(e, id)).toBe(0);
    expect(await heldByNothing(e)).toBe(0);
    expect(await releaseAfter(e, id)).toBeNull();
    expect(await counts(e)).toEqual({ ready: 2001, running: 1 });
  });

  test('public: 601 late holds, the oldest 500 locked by another transaction, the budget spent: the 101 behind them are made ready within 3 calls, each within 500; the rest once free, and no position left', async ({ db }) => {
    const { e, id } = await publicLateHold(db, 601);
    const locker = await Engine.open(db);
    await locker.query('begin');
    await locker.query(`select id from ripresa.tasks where state = 'held' and held_by = $1
                        order by claim_rank, run_at, id limit 500 for no key update`, [id]);
    let calls = 0;
    while ((await heldUnder(e, id)) > 500 && calls < 6) {
      await e.advance(1);
      const step = await snapshot(e, ['q']);
      await expiredFlowScoped(e);
      expect(await changed(e, step), `call ${calls + 1}`).toBeLessThanOrEqual(500);
      calls++;
    }
    expect(await heldUnder(e, id)).toBe(500);
    expect(calls).toBeLessThanOrEqual(3);
    await locker.query('rollback');
    for (let i = 0; i < 4 && (await heldUnder(e, id)); i++) await e.tick();
    expect(await heldUnder(e, id)).toBe(0);
    expect(await releaseAfter(e, id)).toBeNull();
    expect(await counts(e)).toEqual({ ready: 602, running: 1 });
  });

  test('the window: p_work - 1 tasks examined after the position, locked and deferred ones charged and passed over, the position written or deleted for 1; no room, nothing examined', async ({ db }) => {
    const { e, id } = await publicLateHold(db, 30);
    const order = (await e.query<{ id: string }>(
      "select id::text from ripresa.tasks where state = 'held' and held_by = $1 order by claim_rank, run_at, id", [id])).map((r) => r.id);
    const locker = await Engine.open(db);
    await locker.query('begin');
    await locker.query('select 1 from ripresa.tasks where id = any ($1) for no key update', [order.slice(0, 20)]);
    const win = async (work: number, clear = true) => e.one<{ o_work: number; o_capped: boolean; n: number }>(
      'select o_work, o_capped, cardinality(o_items)::int as n from ripresa.flow_held_window($1, $2, $3)', [id, work, clear]);
    // Low budget: no room for a task and the position's write.
    for (const work of [0, 1]) expect(await win(work)).toEqual({ o_work: 0, o_capped: true, n: 0 });
    expect(await releaseAfter(e, id)).toBeNull();
    // 11: 10 tasks and the position's write. 10 locked ones examined and charged, none taken; a task
    // after them (the look-ahead), so the position is written.
    expect(await win(11)).toEqual({ o_work: 11, o_capped: true, n: 0 });
    expect(await releaseAfter(e, id)).toBe(order[9] as string);
    expect(await win(11)).toEqual({ o_work: 11, o_capped: true, n: 0 });
    expect(await releaseAfter(e, id)).toBe(order[19] as string);
    // The 10 free ones behind the 20 locked; one deferred (the job's own backoff) is examined,
    // charged and passed over unless the deferrals are cleared. The last task reached: the position
    // deleted (1), not left behind the tasks the window took.
    await e.query('begin');
    await e.query("insert into ripresa.tick_deferrals (job, task_id, reason, until) values (40, $1, 'test', 'infinity')", [order[25]]);
    expect(await win(11, false)).toEqual({ o_work: 11, o_capped: false, n: 9 });
    await e.query('rollback');
    expect(await releaseAfter(e, id)).toBe(order[19] as string);
    expect(await win(11)).toEqual({ o_work: 11, o_capped: false, n: 10 });
    expect(await releaseAfter(e, id)).toBeNull();
    // The window only selects: the batch admits.
    expect(await heldUnder(e, id)).toBe(30);
    // The next window from the first again.
    expect(await win(11)).toEqual({ o_work: 11, o_capped: true, n: 0 });
    expect(await releaseAfter(e, id)).toBe(order[9] as string);
    await locker.query('rollback');
    // Free, with room for all: the 20 after the position, the last reached, the position deleted;
    // then every task from the first, no position to write or delete.
    expect(await win(500)).toEqual({ o_work: 21, o_capped: false, n: 20 });
    expect(await releaseAfter(e, id)).toBeNull();
    expect(await win(500)).toEqual({ o_work: 30, o_capped: false, n: 30 });
    expect(await releaseAfter(e, id)).toBeNull();
  });
});

/**
 * Late holds of per-key buckets (scenario L2 of R6's open-paths note), by public calls only: a
 * per-key rate of 1 a day (and, when `queueRate`, the queue's own rate, which stays), each key's
 * first task running and one held by its bucket; a producer's uncommitted enqueue of `n` more for
 * each key; the per-key rate removed and a tick retiring the key buckets; then the producer
 * commits. Under a queue with a rate the visit releases them by a removal's step 2
 * (flow_rate_release_work), under one without by its window (flow_held_window).
 */
async function publicKeyLateHolds(db: Parameters<typeof Engine.open>[0], n: number, keys: string[], queueRate: boolean): Promise<{ e: Engine; ids: string[] }> {
  const e = await Engine.open(db);
  await e.query("set lock_timeout = '2s'; set statement_timeout = '60s'");
  await e.putQueue('q', {
    ...(queueRate ? { rate_limit: 1_000_000, rate_burst: 1_000_000 } : {}),
    rate_limit_per_key: 1, rate_interval_ms_per_key: DAY, rate_burst_per_key: 1,
  });
  for (const k of keys) {
    await e.enqueue('q', 'job', `first-${k}`, { concurrency_key: k });
    expect(await e.claim('q')).toHaveLength(1);
    await e.enqueue('q', 'job', `anchor-${k}`, { concurrency_key: k });
    expect(await e.claim('q')).toHaveLength(0);
  }
  const ids = (await e.query<{ id: string }>(
    "select id::text from ripresa.flow_rates where queue = 'q' and key = any ($1) and shard = 0 order by key", [keys])).map((r) => r.id);
  expect(ids).toHaveLength(keys.length);
  const producer = await Engine.open(db);
  await producer.query('begin');
  for (const k of keys) {
    await producer.query("select ripresa_v1.enqueue('q', 'job', to_jsonb(g), jsonb_build_object('concurrency_key', $2::text)) from generate_series(1, $1) as g", [n, k]);
  }
  await e.putQueue('q', { rate_limit_per_key: null });
  await e.tick();
  expect((await e.one<{ n: number }>("select count(*)::int as n from ripresa.flow_rates where key > ''")).n).toBe(0);
  await producer.query('commit');
  for (const id of ids) expect(await heldUnder(e, id)).toBe(n);
  return { e, ids };
}

async function positionCount(e: Engine): Promise<number> {
  return (await e.one<{ n: number }>('select count(*)::int as n from ripresa.flow_rates_release')).n;
}

/** The statements of `plans` with a scan node on relation `rel`. */
function onRelation(plans: StatementPlan[], rel: string): StatementPlan[] {
  const has = (n: PlanNode): boolean => n['Relation Name'] === rel || ((n.Plans ?? []) as PlanNode[]).some(has);
  return plans.filter((s) => has(s.plan));
}

/**
 * The job quiet: no release position, and its call takes the idle exit, whose test is the only
 * statement on flow_rates_release (a call past it also runs the sweep's own head probe).
 */
async function expectQuiet(e: Engine): Promise<void> {
  expect(await positionCount(e)).toBe(0);
  const plans = await statementPlans(e.client, "select ripresa.tick_flow(ripresa.now(), clock_timestamp() + interval '1 second', 64)");
  expect(onRelation(plans, 'flow_rates_release').length, 'statements on flow_rates_release').toBe(1);
  expect((await e.tick()).report.flow?.more ?? false).toBe(false);
}

/** `n` release positions of ids that hold nothing (-n .. -1), as a cut walk leaves after its tasks leave. */
async function orphanPositions(e: Engine, n: number): Promise<void> {
  await e.query(`insert into ripresa.flow_rates_release (held_by, after_rank, after_run_at, after_id)
    select -g, now(), now(), gen_random_uuid() from generate_series(1, $1::int) as g`, [n]);
}

test.describe('R7: a release position never outlives the tasks of its id (exact cut, cancellation, deadline), and the sweep that deletes the others is bounded, charged and round robin', () => {
  for (const rated of [false, true]) {
    for (const n of [498, 499, 600]) {
      test(`public: ${n} late holds ${rated ? 'under a queue with a rate (step 2\'s walk)' : 'under a queue with no rate (the window)'}, cancelled by a public cancel that commits after a tick met them locked: no position is left, and the job goes quiet`, { timeout: 120_000 }, async ({ db }) => {
        const { e, id } = rated
          ? await publicKeyLateHolds(db, n, ['k'], true).then(({ e, ids }) => ({ e, id: ids[0] as string }))
          : await publicLateHold(db, n);
        const locker = await Engine.open(db);
        await locker.query('begin');
        await locker.query("select ripresa_v1.cancel(id) from ripresa.tasks where state = 'held' and held_by = $1", [id]);
        await e.tick();
        // Every one examined locked: none released. Under no rate (the window: the allowance less the
        // visit cursor's unit and the position's, 498): 499 and 600, a cut, its position kept (its id
        // still holds tasks); 498, exactly the window and no task after it, so none. Under a rate,
        // path 1's work first may leave step 2 less, so it may be cut too, with tasks left; either
        // way the position must go once they leave.
        expect(await heldUnder(e, id)).toBe(n);
        if (!rated) expect(await releaseAfter(e, id) !== null, 'position while locked').toBe(n > 498);
        await locker.query('commit');
        // The last held task of the id left by its cancellation: the job still runs (a position keeps
        // it from its idle exit) and its sweep deletes the position.
        for (let i = 0; i < 3; i++) await e.tick();
        expect(await heldUnder(e, id)).toBe(0);
        expect(await releaseAfter(e, id)).toBeNull();
        await expectQuiet(e);
      });
    }
  }

  test('public: 600 late holds with a start deadline, the window cut by a spent budget: the deadlines job fails those left held, and the position goes with them; the job goes quiet', { timeout: 120_000 }, async ({ db }) => {
    const { e, id } = await publicLateHold(db, 600, { deadlines: { start_ms: 60_000 } });
    await e.advance(1);
    await expiredFlowScoped(e);
    // One pass: a window made ready (498 tasks: the ledger tests below pin its size), cut before the
    // rest, its position kept.
    const left = await heldUnder(e, id);
    expect(left).toBeGreaterThan(0);
    expect(await releaseAfter(e, id)).not.toBeNull();
    await e.advance(61_000);
    for (let i = 0; i < 4 && (await heldUnder(e, id)); i++) await e.tick();
    expect(await heldUnder(e, id)).toBe(0);
    expect((await e.one<{ n: number }>("select count(*)::int as n from ripresa_test.tasks where state = 'failed'")).n).toBeGreaterThanOrEqual(left);
    for (let i = 0; i < 2; i++) await e.tick();
    expect(await releaseAfter(e, id)).toBeNull();
    await expectQuiet(e);
  });

  test('public: three late-hold ids of 501 each, every task cancelled by a public cancel that commits after ticks cut each id\'s window: all three positions go in the next call', { timeout: 180_000 }, async ({ db }) => {
    const { e, ids } = await publicKeyLateHolds(db, 501, ['k1', 'k2', 'k3'], false);
    const locker = await Engine.open(db);
    await locker.query('begin');
    await locker.query("select ripresa_v1.cancel(id) from ripresa.tasks where state = 'held' and held_by = any ($1::bigint[])", [ids]);
    for (let i = 0; i < 4 && (await positionCount(e)) < 3; i++) await e.tick();
    for (const id of ids) expect(await releaseAfter(e, id), `position of ${id} while locked`).not.toBeNull();
    await locker.query('commit');
    await e.tick();
    for (const id of ids) {
      expect(await heldUnder(e, id)).toBe(0);
      expect(await releaseAfter(e, id), `position of ${id}`).toBeNull();
    }
    await expectQuiet(e);
  });

  test('shared budget: 250 positions whose ids hold nothing beside 601 late holds whose oldest 500 another transaction holds, the budget spent: the 101 are made ready within 3 calls, each within 500, as without them, while the sweep deletes at most 100 a call; all drain once free', { timeout: 120_000 }, async ({ db }) => {
    const { e, id } = await publicLateHold(db, 601);
    await orphanPositions(e, 250);
    const locker = await Engine.open(db);
    await locker.query('begin');
    await locker.query(`select id from ripresa.tasks where state = 'held' and held_by = $1
                        order by claim_rank, run_at, id limit 500 for no key update`, [id]);
    let calls = 0;
    let orphans = 250;
    while ((await heldUnder(e, id)) > 500 && calls < 6) {
      await e.advance(1);
      const step = await snapshot(e, ['q']);
      await expiredFlowScoped(e);
      expect(await changed(e, step), `call ${calls + 1}`).toBeLessThanOrEqual(500);
      const left = (await e.one<{ n: number }>('select count(*)::int as n from ripresa.flow_rates_release where held_by < 0')).n;
      expect(orphans - left, `positions deleted, call ${calls + 1}`).toBeLessThanOrEqual(100);
      expect(orphans - left, `positions deleted, call ${calls + 1}`).toBeGreaterThan(0);
      orphans = left;
      calls++;
    }
    expect(await heldUnder(e, id)).toBe(500);
    expect(calls).toBeLessThanOrEqual(3);
    await locker.query('rollback');
    for (let i = 0; i < 6 && ((await heldUnder(e, id)) || (await positionCount(e))); i++) await e.tick();
    expect(await heldUnder(e, id)).toBe(0);
    expect(await positionCount(e)).toBe(0);
    expect(await counts(e)).toEqual({ ready: 602, running: 1 });
    await expectQuiet(e);
  });

  test('the sweep: nothing examined without room for 4; 100 examined a call, each probe charged, locked ones passed over and live ones kept, round robin from its cursor; once free all go, and a live one goes with the last cancellation of its id', async ({ db }) => {
    const { e, id } = await publicLateHold(db, 30);
    const order = (await e.query<{ id: string }>(
      "select id::text from ripresa.tasks where state = 'held' and held_by = $1 order by claim_rank, run_at, id", [id])).map((r) => r.id);
    // A live position: a window cut after 10, its id still holding all 30.
    expect(await e.one('select o_capped from ripresa.flow_held_window($1, 11, true)', [id])).toEqual({ o_capped: true });
    expect(await releaseAfter(e, id)).toBe(order[9] as string);
    await orphanPositions(e, 250);
    const locker = await Engine.open(db);
    await locker.query('begin');
    // The first 120 in the sweep's order (-250 .. -131).
    await locker.query('select 1 from ripresa.flow_rates_release where held_by between -250 and -131 for update');
    const sweep = async (work: number) => e.one<{ o_deleted: number; o_work: number; o_more: boolean }>(
      'select * from ripresa.flow_rates_release_sweep($1)', [work]);
    const cursor = async () => (await e.one<{ a: string | null }>('select rates_release_after::text as a from ripresa.flow_sweep where one')).a;
    for (const work of [0, 3]) expect(await sweep(work)).toEqual({ o_deleted: 0, o_work: 0, o_more: false });
    expect(await cursor()).toBeNull();
    // 4: one examined (locked: its probe), and the cursor's write.
    expect(await sweep(4)).toEqual({ o_deleted: 0, o_work: 2, o_more: false });
    expect(await cursor()).toBe('-250');
    await e.query('update ripresa.flow_sweep set rates_release_after = null where one');
    // 100 locked: 100 probes and the cursor; none deleted, so not more (no spin on held rows).
    expect(await sweep(500)).toEqual({ o_deleted: 0, o_work: 101, o_more: false });
    expect(await cursor()).toBe('-151');
    // 20 locked (20) and 80 free (3 each): cut at 100 with positions left, after deleting some.
    expect(await sweep(500)).toEqual({ o_deleted: 80, o_work: 261, o_more: true });
    // 50 free (150), the live one (its probe and its test, 2: kept), then round to the first: 49
    // locked (49) and the cursor.
    expect(await sweep(500)).toEqual({ o_deleted: 50, o_work: 202, o_more: true });
    expect(await cursor()).toBe('-202');
    expect(await positionCount(e)).toBe(121);
    expect(await releaseAfter(e, id)).toBe(order[9] as string);
    await locker.query('rollback');
    // Free: 71 (213), the live one (2), round to the first, 28 (84), the cursor: 300.
    expect(await sweep(500)).toEqual({ o_deleted: 99, o_work: 300, o_more: true });
    // The last 21 (63), the live one (2), round to the first (the live one, where it started), the cursor.
    expect(await sweep(500)).toEqual({ o_deleted: 21, o_work: 66, o_more: false });
    expect(await e.query('select held_by::text as h from ripresa.flow_rates_release')).toEqual([{ h: id }]);
    expect(await releaseAfter(e, id)).toBe(order[9] as string);
    // Its id's last tasks cancelled: the position goes (its probe, its test, its delete; the cursor
    // where it was).
    await e.query("select ripresa_v1.cancel(id) from ripresa.tasks where state = 'held' and held_by = $1", [id]);
    expect(await sweep(500)).toEqual({ o_deleted: 1, o_work: 3, o_more: false });
    expect(await positionCount(e)).toBe(0);
    expect(await sweep(500)).toEqual({ o_deleted: 0, o_work: 0, o_more: false });
  });

  test('2,000 positions another transaction holds, then one free: each call examines 100, each probe charged, its plans bounded; the free one goes at the 21st call', { timeout: 120_000 }, async ({ db }) => {
    const e = await Engine.open(db);
    await e.query("set lock_timeout = '1s'; set statement_timeout = '20s'");
    await e.putQueue('q', { rate_limit: 1000 });
    await e.putQueue('q', { rate_limit: null });
    for (let i = 0; i < 2; i++) await e.tick();
    await orphanPositions(e, 2000);
    await e.query("insert into ripresa.flow_rates_release values (1000000000000, now(), now(), gen_random_uuid())");
    await e.query('vacuum analyze ripresa.flow_rates_release');
    const locker = await Engine.open(db);
    await locker.query('begin');
    await locker.query('select 1 from ripresa.flow_rates_release where held_by < 0 for update');
    const run = 'select * from ripresa.flow_rates_release_sweep(500)';
    // Every statement of the call, and the public tick's on the positions, read at most a few rows,
    // by index: 100 candidates and 100 lock probes, nonempty.
    const plans = await statementPlans(e.client, run);
    expect(onRelation(plans, 'flow_rates_release').length).toBeGreaterThanOrEqual(200);
    // Each statement of the sweep reads at most 2 rows of any table (one index entry and its row).
    expect(planProblems(plans, 2)).toEqual([]);
    const onPositions = onRelation(await statementPlans(e.client, 'select * from ripresa_v1.tick(null, 1000)'), 'flow_rates_release');
    expect(onPositions.length).toBeGreaterThanOrEqual(200);
    expect(planProblems(onPositions, 150)).toEqual([]);
    expect(await e.one(run)).toEqual({ o_deleted: 0, o_work: 101, o_more: false });
    let calls = 1;
    while ((await positionCount(e)) > 2000 && calls < 25) {
      await e.one(run);
      calls++;
    }
    // 2,000 held ahead of it, 100 a call.
    expect(calls).toBe(21);
    await locker.query('rollback');
  });
});

/** Rows the session's open transaction has written to the tasks, the flow job's cursors and the release positions. */
const LEDGER = `select coalesce(sum(n_tup_ins + n_tup_upd + n_tup_del), 0)::int as n from pg_stat_xact_user_tables
  where schemaname = 'ripresa' and relname in ('tasks', 'flow_sweep', 'flow_rates_release')`;

test.describe('R7 (bg32\'s ledger): one admission batch writes at most 500 rows, the tasks it admits, the release positions and the visit cursor included', () => {
  // bg32's shape (.empryo/evidence/rates-r6-review/shared-ledger-v2.mts): late holds under several
  // ids, one public tick with a 1 ms budget (one batch), measured by a fresh backend from a zero
  // baseline. Before round 7, 1 + 600 wrote 499 tasks, the second id's position and the cursor
  // moved past the first id: 501. Single lists are the controls (the cursor doesn't move). With
  // release positions left before the tick (250 of ids that hold nothing), the sweep's 4 are held
  // back from the batch and it deletes one in it, its cursor written: still within 500.
  const cases: { lists: number[]; orphans: number }[] = [
    { lists: [600], orphans: 0 }, { lists: [1, 600], orphans: 0 }, { lists: [1, 1, 600], orphans: 0 },
    { lists: [497, 600], orphans: 0 }, { lists: [498, 600], orphans: 0 }, { lists: [1, 600], orphans: 250 },
  ];
  for (const { lists, orphans } of cases) {
    for (const iso of ['read committed', 'repeatable read', 'serializable']) {
      test(`public: late holds of ${lists.join(' + ')} under removed rates${orphans ? `, ${orphans} positions of ids that hold nothing` : ''}, ${iso}: one tick, one batch, at most 500 writes`, { timeout: 120_000 }, async ({ db }) => {
        const e = await Engine.open(db);
        await e.query("set lock_timeout = '2s'; set statement_timeout = '60s'");
        const producers: Engine[] = [];
        for (const [i, n] of lists.entries()) {
          const q = `l${i}`;
          await e.putQueue(q, { rate_limit: 1, rate_burst: 1, rate_interval_ms: DAY });
          await e.enqueue(q, 'job', 'running');
          expect(await e.claim(q)).toHaveLength(1);
          await e.enqueue(q, 'job', 'anchor');
          expect(await e.claim(q)).toHaveLength(0);
          const p = await Engine.open(db);
          await p.query('begin');
          await p.query("select ripresa_v1.enqueue($1, 'job', to_jsonb(g), '{}') from generate_series(1, $2::int) as g", [q, n]);
          producers.push(p);
          await e.putQueue(q, { rate_limit: null });
        }
        await e.tick();
        expect((await e.one<{ n: number }>('select count(*)::int as n from ripresa.flow_rates')).n).toBe(0);
        for (const p of producers) await p.query('commit');
        const total = lists.reduce((s, n) => s + n, 0);
        expect((await e.one<{ n: number }>("select count(*)::int as n from ripresa.tasks where state = 'held'")).n).toBe(total);
        if (orphans) await orphanPositions(e, orphans);
        const m = await Engine.open(db);
        await m.query(`begin isolation level ${iso}`);
        expect((await m.one<{ n: number }>(LEDGER)).n).toBe(0);
        const { report } = await m.one<{ report: Record<string, Record<string, unknown>> }>('select * from ripresa_v1.tick(null, 1)');
        const writes = (await m.one<{ n: number }>(LEDGER)).n;
        await m.query('commit');
        const raw = JSON.stringify({ writes, flow: report.flow });
        expect(report.flow?.batches, raw).toBe(1);
        expect(writes, raw).toBeLessThanOrEqual(500);
        // And the batch is the visit's whole allowance less its held-back units: 498 tasks (494 with
        // the sweep's 4 held back, which deletes one position).
        expect(report.flow?.admitted, raw).toBe(Math.min(total, orphans ? 494 : 498));
        if (orphans) expect((await e.one<{ n: number }>('select count(*)::int as n from ripresa.flow_rates_release where held_by < 0')).n).toBe(orphans - 1);
      });
    }
  }
});
