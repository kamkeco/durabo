// Rate limits' holding and admission (E09, contract: "Flow control (E09)", "Rate limits";
// docs/design/rate-limits.md section 3; sql/ripresa/780_flow_rates.sql and 760_flow_tick.sql): a task
// without a token is held off the ready structure with its bucket's due time, held_due; the flow job
// admits at it (path 1) and visits buckets that hold tasks (path 3); a claim and enqueue don't overtake
// held tasks (path 4); removing a rate releases what its buckets hold before they go.

import { expect, test } from '../../fixtures/index.ts';
import { callBuffers, claimSql, HEAVY, lit, T0 } from '../claims/helpers.ts';
import { Engine, sqlError } from '../engine/helpers.ts';
import { enqueueKeyed } from './helpers.ts';

/** Bucket (queue, key)'s shard 0: its id and held_due as ms after T0 (null: none); null before its first take. */
async function bucket(e: Engine, key = '', queue = 'q'): Promise<{ id: string; due: number | null } | null> {
  const rows = await e.query<{ id: string; due: number | null }>(
    `select id::text, (extract(epoch from held_due - ${lit(T0)}::timestamptz) * 1000)::int as due
     from ripresa.flow_rates where queue = $1 and key = $2 and shard = 0`,
    [queue, key],
  );
  return rows[0] ?? null;
}

async function counts(e: Engine, queue = 'q'): Promise<Record<string, number>> {
  const rows = await e.query<{ state: string; n: number }>(
    'select state, count(*)::int as n from ripresa.tasks where queue = $1 group by state order by state', [queue]);
  return Object.fromEntries(rows.map((r) => [r.state, r.n]));
}

/** The flow job's admissions and next_due_at (ms after T0) in a tick's report, with tick's due_in_ms. */
async function tickFlow(e: Engine): Promise<{ admitted: number; due: number | null; dueInMs: number | null }> {
  const { report } = await e.tick();
  const flow = report.flow as { admitted?: number; next_due_at?: string | null };
  const next = flow.next_due_at ?? null;
  return {
    admitted: flow.admitted ?? 0,
    due: next === null ? null : Date.parse(next) - Date.parse(T0),
    dueInMs: (report as unknown as { due_in_ms: number | null }).due_in_ms,
  };
}

test.describe('rate limits: holding and the due time (path 1)', () => {
  test('held, not retried: a task without a token is held by the bucket with its due time, out of the ready structure; claims pass it by', async ({ db }) => {
    const e = await Engine.open(db);
    // 10 a second, burst 5: T 100 ms, q 1.
    await e.putQueue('q', { rate_limit: 10, rate_burst: 5 });
    const ids = await enqueueKeyed(e, 20, null);
    expect((await e.claim('q', { limit: 20 })).map((c) => c.task_id)).toEqual(ids.slice(0, 5));
    const b = await bucket(e);
    // The 5 takes left tat at T0 + 500 ms: the next token, 4 tokens of debt less, at T0 + 100 ms.
    expect(b?.due).toBe(100);
    expect(await counts(e)).toEqual({ held: 15, running: 5 });
    expect(await e.one("select count(*)::int as n from ripresa.tasks where state = 'held' and held_by = $1", [b?.id])).toEqual({ n: 15 });
    // Nothing of the queue is in tasks_ready, so a claim reads none of it, and parks nothing more.
    for (let i = 0; i < 3; i++) expect(await e.claim('q', { limit: 20 })).toEqual([]);
    expect((await bucket(e))?.due).toBe(100);
    // Every park wrote held_due under the bucket's lock, keeping the first.
    await e.advance(50);
    await e.enqueue('q', 'job', 'late');
    expect(await e.claim('q', { limit: 20 })).toEqual([]);
    expect((await bucket(e))?.due).toBe(100);
  });

  test(`held, not retried: a claim reads the same buffers behind ${HEAVY ? '1,000,000' : '10,000'} held tasks as behind none`, { timeout: 300_000 }, async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { rate_limit_per_key: 1, rate_interval_ms_per_key: 86_400_000, rate_burst_per_key: 1 });
    // Key full's token spent; a ready task of key other is the claim's work.
    await e.enqueue('q', 'job', 'running', { concurrency_key: 'full' });
    await e.claimOne('q');
    await e.enqueue('q', 'job', 'parks', { concurrency_key: 'full' });
    expect(await e.claim('q', { limit: 1 })).toEqual([]);
    const full = await bucket(e, 'full');
    await e.enqueue('q', 'job', 'other', { concurrency_key: 'other' });
    for (let i = 0; i < 5; i++) await e.enqueue('q', 'job', i);
    // The same rows in both measurements, so the indexes keep their depth: first held in another
    // queue by a limit of no consequence, then moved behind key full's bucket, older than any task.
    const n = HEAVY ? 1_000_000 : 10_000;
    await e.putQueue('elsewhere', {});
    await e.query(`
      insert into ripresa.tasks (id, queue, task, state, run_at, payload, max_attempts, retry, enqueued_at, root_id, flow_key, held_by)
      select x.id, 'elsewhere', 'job', 'held', ${lit(T0)}::timestamptz - interval '1 hour' + g * interval '1 ms', '{}', 1,
        '{"kind": "none"}', ${lit(T0)}::timestamptz - interval '1 hour', x.id, 'full', -1
      from generate_series(1, ${n}) as g
      cross join lateral (select ('00000000-0000-7000-00f3-' || lpad(to_hex(g), 12, '0'))::uuid as id) as x`);
    await e.query('vacuum analyze ripresa.tasks, ripresa.flow_rates');
    const sql = claimSql('q', [{ task: 'job', version: 1 }], 2);
    await callBuffers(e.client, sql);
    const before = Math.min(await callBuffers(e.client, sql), await callBuffers(e.client, sql));
    await e.query(`update ripresa.tasks set queue = 'q', held_by = ${full?.id} where queue = 'elsewhere'`);
    await e.query('vacuum analyze ripresa.tasks');
    await callBuffers(e.client, sql);
    const after = Math.min(await callBuffers(e.client, sql), await callBuffers(e.client, sql));
    expect(after).toBeLessThanOrEqual(before + 5);
  });

  test("admission: tick at held_due admits q tasks, oldest first, and sets the next due time; tick's due_in_ms is the bucket's due time", async ({ db }) => {
    const e = await Engine.open(db);
    // 100 a second, burst 50: T 10 ms, one shard, q = ceil(100 ms / T) = 10.
    await e.putQueue('q', { rate_limit: 100, rate_burst: 50 });
    const ids = await enqueueKeyed(e, 100, null);
    expect(await e.claim('q', { limit: 100 })).toHaveLength(50);
    // The bucket's 10th token beyond none admitted: tat T0 + 500 ms, less 40 tokens of debt.
    expect((await bucket(e))?.due).toBe(100);
    expect(await tickFlow(e)).toEqual({ admitted: 0, due: 100, dueInMs: 100 });
    await e.advance(60);
    expect(await tickFlow(e)).toEqual({ admitted: 0, due: 100, dueInMs: 40 });
    await e.advance(40);
    expect(await tickFlow(e)).toMatchObject({ admitted: 10, due: 200, dueInMs: 100 });
    const ready = await e.query<{ id: string; rate_admitted: boolean; held_by: string | null }>(
      "select id, rate_admitted, held_by::text from ripresa.tasks where state = 'ready' order by claim_rank, run_at, id");
    expect(ready.map((r) => r.id).sort()).toEqual(ids.slice(50, 60).sort());
    expect(ready.every((r) => r.rate_admitted && r.held_by === null)).toBe(true);
    // Their claims spend 10 tokens (tat T0 + 600 ms); at T0 + 200 ms the bucket has 10 again.
    expect(await e.claim('q', { limit: 100 })).toHaveLength(10);
    await e.advance(100);
    expect(await tickFlow(e)).toMatchObject({ admitted: 10, due: 300 });
    // Admitted and not yet claimed, those 10 hold the room: of the 20 tokens at T0 + 300 ms, 10 are
    // left to admit, and the next due time counts them too.
    await e.advance(100);
    expect(await tickFlow(e)).toMatchObject({ admitted: 10, due: 400 });
    // The last held tasks admitted (the bucket full, 20 admitted: room 30): held_due goes.
    await e.advance(5_000);
    expect(await tickFlow(e)).toMatchObject({ admitted: 20 });
    expect((await bucket(e))?.due).toBeNull();
    expect(await counts(e)).toEqual({ ready: 40, running: 60 });
    expect((await tickFlow(e)).due).toBeNull();
  });

  test('admission: a slow rate is due at its next token; the due bucket a claim holds is left for the next call', async ({ db }) => {
    const e = await Engine.open(db);
    // 2 a minute, burst 1: T 30 s, q 1.
    await e.putQueue('q', { rate_limit: 2, rate_interval_ms: 60_000, rate_burst: 1 });
    await enqueueKeyed(e, 3, null);
    expect(await e.claim('q', { limit: 3 })).toHaveLength(1);
    expect((await bucket(e))?.due).toBe(30_000);
    await e.advance(30_000);
    // A claim's transaction holds the bucket's shard 0: the job skips it, without waiting.
    const other = await Engine.open(db);
    await other.query('begin');
    await other.query("select 1 from ripresa.flow_rates where queue = 'q' and shard = 0 for no key update");
    expect(await tickFlow(e)).toMatchObject({ admitted: 0, due: 30_000, dueInMs: 0 });
    await other.query('rollback');
    expect(await tickFlow(e)).toMatchObject({ admitted: 1, due: 60_000 });
  });
});

test.describe('rate limits: admission by the claim (path 2)', () => {
  test('a claim spending a token of a bucket that holds tasks admits the room left after its take, without tick', async ({ db }) => {
    const e = await Engine.open(db);
    // 100 a second, burst 50: T 10 ms.
    await e.putQueue('q', { rate_limit: 100, rate_burst: 50 });
    await enqueueKeyed(e, 100, null);
    expect(await e.claim('q', { limit: 100 })).toHaveLength(50);
    await e.advance(100);
    expect(await tickFlow(e)).toMatchObject({ admitted: 10 });
    // At T0 + 150 ms: 15 tokens, 10 admitted. A claim takes one admitted task, spending a token, and
    // admits the 5 the bucket has room for beside the 9 still admitted.
    await e.advance(50);
    expect(await e.claim('q', { limit: 1 })).toHaveLength(1);
    expect(await counts(e)).toEqual({ held: 35, ready: 14, running: 51 });
    expect(await e.one("select count(*)::int as n from ripresa.tasks where state = 'ready' and rate_admitted")).toEqual({ n: 14 });
    // Nothing over-admitted: the room is 0, and the next claims start the 14, no more, until a token.
    expect(await e.one(`select (ripresa.flow_rate_room('q', '', 100, null, 50, ripresa.fence_now())).o_room as n`)).toEqual({ n: 0 });
    expect(await e.claim('q', { limit: 100 })).toHaveLength(14);
    expect(await counts(e)).toEqual({ held: 35, running: 65 });
  });
});

async function task(e: Engine, id: string): Promise<{ state: string; held_by: string | null; rate_admitted: boolean }> {
  return e.one('select state, held_by::text, rate_admitted from ripresa.tasks where id = $1', [id]);
}

test.describe('rate limits: no overtaking (path 4), enqueue\'s hold and the visit (path 3)', () => {
  test('no overtaking: a task enqueued while the bucket holds tasks is held at once; a ready one a claim finds then is parked, not started, though a token is there; an admitted one starts', async ({ db }) => {
    const e = await Engine.open(db);
    // 10 a second, burst 1: T 100 ms.
    await e.putQueue('q', { rate_limit: 10, rate_burst: 1 });
    const ids = await enqueueKeyed(e, 2, null);
    // A task due at T0 + 50 ms, ready from then (promote doesn't hold).
    const s = await e.enqueue('q', 'job', 'scheduled', { delay_ms: 50 });
    expect((await e.claim('q', { limit: 2 })).map((c) => c.task_id)).toEqual([ids[0]]);
    const b = await bucket(e);
    expect(b?.due).toBe(100);
    expect(await task(e, ids[1] as string)).toEqual({ state: 'held', held_by: b?.id, rate_admitted: false });
    await e.advance(50);
    expect(await tickFlow(e)).toMatchObject({ admitted: 0, due: 100 });
    expect((await task(e, s)).state).toBe('ready');
    // At the token's time, s, ready, would overtake the held task: the claim parks it. Its walk
    // over, the claim's own admission (path 5) gives the token to the oldest held task, which no
    // rule of no-overtaking parks again, and the claim's second walk starts it.
    await e.advance(50);
    expect((await e.claim('q', { limit: 1 })).map((c) => c.task_id)).toEqual([ids[1]]);
    expect(await task(e, s)).toEqual({ state: 'held', held_by: b?.id, rate_admitted: false });
    // Enqueue holds at once, by a plain read of held_due.
    const late = await e.enqueue('q', 'job', 'late');
    expect(await task(e, late)).toEqual({ state: 'held', held_by: b?.id, rate_admitted: false });
    // The token spent, the job has nothing to admit before the next one.
    expect(await tickFlow(e)).toMatchObject({ admitted: 0 });
    expect(await counts(e)).toEqual({ held: 2, running: 2 });
    // Held in claim order, they start in it, one each 100 ms.
    const starts: string[] = [];
    for (let k = 0; k < 2; k++) {
      await e.advance(100);
      await e.tick();
      starts.push(...(await e.claim('q', { limit: 5 })).map((c) => c.task_id));
    }
    expect(starts).toEqual([s, late]);
  });

  test('no overtaking under both rates: while a key\'s bucket holds tasks a new task of that key is held by it; other keys and keyless tasks start', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { rate_limit: 100, rate_burst: 100, rate_limit_per_key: 1, rate_interval_ms_per_key: 1000, rate_burst_per_key: 1 });
    const a = await enqueueKeyed(e, 2, 'a');
    expect((await e.claim('q', { limit: 2 })).map((c) => c.task_id)).toEqual([a[0]]);
    const key = await bucket(e, 'a');
    expect(await task(e, a[1] as string)).toMatchObject({ state: 'held', held_by: key?.id });
    // Key a's bucket holds a task: a new one of key a is held by it at enqueue; one of key b and a
    // keyless one start, the queue's bucket holding nothing.
    const a2 = await e.enqueue('q', 'job', 'a2', { concurrency_key: 'a' });
    expect(await task(e, a2)).toMatchObject({ state: 'held', held_by: key?.id });
    const others = [await e.enqueue('q', 'job', 'b', { concurrency_key: 'b' }), await e.enqueue('q', 'job', 'none')];
    expect((await e.claim('q', { limit: 5 })).map((c) => c.task_id).sort()).toEqual([...others].sort());
  });

  test('stranding: a task enqueue holds while the job clears held_due is held with no due time; the next visit gives the bucket one, and it is admitted', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { rate_limit: 10, rate_burst: 1 });
    const ids = await enqueueKeyed(e, 2, null);
    expect(await e.claim('q', { limit: 2 })).toHaveLength(1);
    const b = await bucket(e);
    expect(b?.due).toBe(100);
    await e.advance(100);
    // The producer reads held_due set and holds its task, uncommitted.
    const p = await Engine.open(db, new Date(Date.parse(T0) + 100).toISOString());
    await p.query('begin');
    const x = await p.enqueue('q', 'job', 'x');
    // Meanwhile the job admits ids[1], sees no other task held, and clears held_due.
    expect(await tickFlow(e)).toMatchObject({ admitted: 1, due: null });
    await p.query('commit');
    expect(await task(e, x)).toEqual({ state: 'held', held_by: b?.id, rate_admitted: false });
    expect((await bucket(e))?.due).toBeNull();
    // The next visit finds the bucket holding a task without a due time and gives it one: ids[1],
    // admitted and unclaimed, has the room until T0 + 200 ms.
    expect(await tickFlow(e)).toMatchObject({ admitted: 0, due: 200 });
    expect((await e.claim('q', { limit: 2 })).map((c) => c.task_id)).toEqual([ids[1]]);
    await e.advance(100);
    expect(await tickFlow(e)).toMatchObject({ admitted: 1 });
    expect(await task(e, x)).toEqual({ state: 'ready', held_by: null, rate_admitted: true });
    expect((await e.claim('q', { limit: 2 })).map((c) => c.task_id)).toEqual([x]);
  });
});

const DAY = 86_400_000;

/** A queue under its own rate and a per-key rate, each 1 a day, burst 1, both spent by a running task of key k. */
async function spent(e: Engine): Promise<void> {
  await e.putQueue('q', { rate_limit: 1, rate_interval_ms: DAY, rate_burst: 1, rate_limit_per_key: 1, rate_interval_ms_per_key: DAY, rate_burst_per_key: 1 });
  await e.enqueue('q', 'job', 'first', { concurrency_key: 'k' });
  await e.claimOne('q');
}

/** Held tasks whose held_by names neither a bucket nor a slot limit. */
async function heldByNothing(e: Engine): Promise<number> {
  return (await e.one<{ n: number }>(`select count(*)::int as n from ripresa.tasks as t
    where t.state = 'held' and not exists (select 1 from ripresa.flow_rates as r where r.id = t.held_by)
      and not exists (select 1 from ripresa.flow_keys as k where k.id = t.held_by)`)).n;
}

test.describe('rate limits: removing a rate', () => {
  test('removal with 1,200 held: the job releases a batch of work a call, oldest first, moving those under the key\'s bucket to it; the rows survive the first two calls and go when nothing is held', { timeout: 120_000 }, async ({ db }) => {
    const e = await Engine.open(db);
    await spent(e);
    // A keyless task parked on the queue's bucket, then 1,200 held by enqueue behind it, every other
    // one of key k.
    await e.enqueue('q', 'job', 'parked');
    expect(await e.claim('q', { limit: 1 })).toEqual([]);
    await e.query(`select ripresa_v1.enqueue('q', 'job', to_jsonb(g),
                     case when g % 2 = 0 then '{"concurrency_key": "k"}' else '{}' end::jsonb)
                   from generate_series(1, 1200) as g`);
    const own = (await bucket(e))?.id;
    const key = (await bucket(e, 'k'))?.id;
    expect(await e.one('select count(*)::int as n from ripresa.tasks where state = \'held\' and held_by = $1', [own])).toEqual({ n: 1201 });
    const order = (await e.query<{ id: string }>('select id from ripresa.tasks where held_by = $1 order by claim_rank, run_at, id', [own])).map((r) => r.id);
    await e.putQueue('q', { rate_limit: null });
    expect(await e.query('select queue from ripresa.flow_rates_retire')).toEqual([{ queue: 'q' }]);
    const left = async (): Promise<number> => (await e.one<{ n: number }>("select count(*)::int as n from ripresa.tasks where state = 'held' and held_by = $1", [own])).n;
    const rows = async (): Promise<number> => (await e.one<{ n: number }>("select count(*)::int as n from ripresa.flow_rates where queue = 'q' and key = ''")).n;
    // A call's retirement batch is 500 units of work (round 2b, Astra's R2-B1): the queue's marker 2,
    // the bucket's shard locked 1 and its deletion reserved 1, key k's bucket used 3 (one shard
    // locked, made if missing, its held_due written), the round robin cursor's write held back 1
    // (Astra R3), the release position's write and delete held back 1 each (Astra R4), and 1 a
    // task: 490 released a call. From the second call on, the position the first one wrote is left
    // at the call's start, so the retirement's batch also holds back the 4 of the release
    // positions' sweep, which shares it should the deadline pass (round 8): 486.
    for (const [released, stays] of [[490, 711], [486, 225]] as const) {
      const { report } = await e.tick();
      expect(report.flow).toMatchObject({ rates_released: released, rates_retired: 0, more: true });
      expect(await left()).toBe(stays);
      expect(await rows()).toBe(1);
      // Oldest first: what is left is the newest.
      expect((await e.query<{ id: string }>('select id from ripresa.tasks where held_by = $1 order by claim_rank, run_at, id', [own])).map((r) => r.id))
        .toEqual(order.slice(1201 - stays));
    }
    const { report } = await e.tick();
    expect(report.flow).toMatchObject({ rates_released: 225, rates_retired: 1 });
    expect(await rows()).toBe(0);
    expect(await e.query('select queue from ripresa.flow_rates_retire')).toEqual([]);
    // Every keyed task moved to key k's bucket (no token: held, with its due time); every keyless one ready.
    expect(await e.one(`select count(*) filter (where state = 'held' and held_by = $1 and flow_key = 'k')::int as moved,
                               count(*) filter (where state = 'ready' and held_by is null and flow_key is null)::int as ready,
                               count(*) filter (where state = 'held' and held_by is distinct from $1)::int as other
                        from ripresa.tasks where id = any ($2)`, [key, order]))
      .toEqual({ moved: 600, ready: 601, other: 0 });
    expect((await bucket(e, 'k'))?.due).toBe(DAY);
    expect(await heldByNothing(e)).toBe(0);
  });

  test('removal racing a re-enable: before the job\'s statement the bucket stays, tat and all; between its lock and its commit it goes, and the re-enabled rate makes a fresh bucket, full', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { rate_limit: 3, rate_interval_ms: DAY, rate_burst: 3 });
    const ids = await enqueueKeyed(e, 5, null);
    expect(await e.claim('q', { limit: 5 })).toHaveLength(3);
    const b = await bucket(e);
    const tat = await e.one("select tat::text from ripresa.flow_rates where queue = 'q'");
    // Removed and set again before the job runs: kept.
    await e.putQueue('q', { rate_limit: null });
    await e.putQueue('q', { rate_limit: 3, rate_interval_ms: DAY, rate_burst: 3 });
    await e.tick();
    expect(await e.one("select tat::text from ripresa.flow_rates where queue = 'q'")).toEqual(tat);
    expect(await e.query('select queue from ripresa.flow_rates_retire')).toEqual([]);
    expect(await e.one('select count(*)::int as n from ripresa.tasks where state = \'held\' and held_by = $1', [b?.id])).toEqual({ n: 2 });
    // Removed; the job locks and retires the bucket; the rate is set again before it commits.
    await e.putQueue('q', { rate_limit: null });
    const j = await Engine.open(db);
    await j.query('begin');
    expect((await j.tick()).report.flow).toMatchObject({ rates_released: 2, rates_retired: 1 });
    const p = await Engine.open(db);
    await p.putQueue('q', { rate_limit: 3, rate_interval_ms: DAY, rate_burst: 3 });
    await j.query('commit');
    expect(await heldByNothing(e)).toBe(0);
    expect(await e.query("select 1 from ripresa.flow_rates where queue = 'q'")).toEqual([]);
    expect(await e.one('select count(*)::int as n from ripresa.tasks where id = any ($1) and state = \'ready\'', [ids.slice(3)])).toEqual({ n: 2 });
    // The first claim under the re-enabled rate makes a fresh bucket, full: both start.
    expect((await e.claim('q', { limit: 5 })).map((c) => c.task_id).sort()).toEqual(ids.slice(3).sort());
    expect((await bucket(e))?.id).not.toBe(b?.id);
  });

  // Until FD-A the late enqueue acted on its snapshot's settings and held the task by the retired
  // bucket, which the next visit repaired. The queue's settings are now the ones in force at every
  // level (contract section 3, "Snapshots"): the stale enqueue raises 40001, and its retry holds the
  // task by its key's bucket at once.
  test('removal racing a late hold: enqueue with the old settings in its snapshot raises 40001, and its retry holds the task by its key\'s bucket', async ({ db }) => {
    const e = await Engine.open(db);
    await spent(e);
    await e.enqueue('q', 'job', 'parked', { concurrency_key: 'k' });
    expect(await e.claim('q', { limit: 1 })).toEqual([]);
    const own = (await bucket(e))?.id;
    const key = (await bucket(e, 'k'))?.id;
    // The producer's snapshot: the queue's rate set, its bucket holding a task.
    const p = await Engine.open(db);
    await p.query('begin isolation level repeatable read');
    await p.query('select 1 from ripresa.queues limit 1');
    await e.putQueue('q', { rate_limit: null });
    expect((await e.tick()).report.flow).toMatchObject({ rates_released: 1, rates_retired: 1 });
    expect(await e.query("select 1 from ripresa.flow_rates where queue = 'q' and key = ''")).toEqual([]);
    expect((await sqlError(p.enqueue('q', 'job', 'late', { concurrency_key: 'k' })))?.code).toBe('40001');
    await p.query('rollback');
    expect(await heldByNothing(e)).toBe(0);
    await p.query('begin isolation level repeatable read');
    const late = await p.enqueue('q', 'job', 'late', { concurrency_key: 'k' });
    await p.query('commit');
    expect(own).not.toBe(key);
    expect(await task(e, late)).toEqual({ state: 'held', held_by: key, rate_admitted: false });
    await e.tick();
    expect(await task(e, late)).toEqual({ state: 'held', held_by: key, rate_admitted: false });
    expect(await heldByNothing(e)).toBe(0);
    expect((await bucket(e, 'k'))?.due).toBe(DAY);
  });
});
