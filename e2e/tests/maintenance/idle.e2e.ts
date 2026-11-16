// E05: an idle tick answers from index heads. With 1M ready and 1M finished tasks it touches
// about the buffers it touches on an empty database, and none of its statements scans or sorts.

import { expect, test } from '../../fixtures/index.ts';
import { callBuffers, growBacklog, HEAVY, lit, p50, planProblems, record, statementPlans, T0 } from '../claims/helpers.ts';

const TICK = 'select * from ripresa_v1.tick()';
// 1M ready and 1M finished with RIPRESA_E2E_HEAVY=1; 10k of each by default.
const ROWS = HEAVY ? 1_000_000 : 10_000;
const LABEL = HEAVY ? '1M' : '10k';

test(`an idle tick and next_due_at touch a small constant number of buffers with ${LABEL} ready and ${LABEL} finished tasks`, { timeout: HEAVY ? 600_000 : 120_000 }, async ({
  db,
  invariants,
}) => {
  invariants.optOut('grows its finished tasks with generate_series inserts, without the attempts the engine would write', ['I5']);
  const s = await db.session();
  await s.query(`set ripresa.fake_now = ${lit(T0)}`);
  await s.query("select ripresa_v1.put_queue('q', '{}')");

  const measure = async (rows: number) => {
    // The metrics job (E18) folds the grown tasks' deltas first, until it has nothing to do.
    for (let i = 0; i < 100_000; i++) {
      const { rows: r } = await s.query<{ report: { metrics: { batches?: number } } }>('select report from ripresa_v1.tick(null, 1000)');
      if (r[0]?.report.metrics.batches === 0) break;
    }
    await s.query(TICK);
    await s.query(TICK);
    const problems = planProblems(await statementPlans(s, TICK));
    const buffers = await callBuffers(s, TICK);
    const p50ms = await p50(s, TICK, 20);
    record({ test: 'idle tick', rows, buffers, p50_ms: p50ms });
    return { problems, buffers };
  };

  const empty = await measure(0);
  await growBacklog(s, { queue: 'q', series: 1, state: 'ready', version: 1, runAt: `${lit(T0)}::timestamptz - interval '1 hour'` }, 0, ROWS);
  await growBacklog(s, { queue: 'q', series: 2, state: 'succeeded', version: 1, runAt: `${lit(T0)}::timestamptz - interval '2 hours'` }, 0, ROWS);
  await s.query('vacuum analyze ripresa.tasks');
  const full = await measure(2 * ROWS);

  expect(empty.problems).toEqual([]);
  expect(full.problems).toEqual([]);
  // Each job's probes, its deferred rows and retention's sweep: a constant, whatever the backlog.
  expect(full.buffers).toBeLessThanOrEqual(160);
  expect(full.buffers - empty.buffers).toBeLessThanOrEqual(10);

  // Nothing was due; the next item is the oldest finished task's retention, from the index head.
  const { rows } = await s.query<{ next_due_at: Date; report: Record<string, Record<string, unknown>> & { due_in_ms: number } }>(TICK);
  const tick = rows[0];
  for (const job of ['running', 'promote', 'deadlines', 'retention']) {
    expect({ job, processed: tick?.report[job]?.processed }).toEqual({ job, processed: 0 });
  }
  const retentionAt = Date.parse(T0) - 3_600_000 + 7 * 86_400_000;
  expect(tick?.next_due_at.getTime()).toBe(retentionAt);
  expect(tick?.report.due_in_ms).toBe(retentionAt - Date.parse(T0));
});

// Each job of the hot path plans its statements once per session, like claim
// (plan_cache_mode = force_generic_plan on the job's function). With PostgreSQL's default, custom
// plans, which beat generic ones that tick's planner settings price high, every call planned them
// all again, so each idle tick paid for planning: measured after warming up, running 9 buffers,
// promote 17, deadlines 17 and retention 32, against 5, 5, 5 and 23 planned once, and more once
// waits joins (12, 26, 26 and 38). So each job costs the same in an idle tick whether the session
// forces generic plans or not.
test('each hot-path job plans its statements once: after warming up, its idle call costs the same whether the session forces generic plans or not', { timeout: 120_000 }, async ({
  db,
  invariants,
}) => {
  invariants.optOut('grows its finished tasks with generate_series inserts, without the attempts the engine would write', ['I5']);
  const s = await db.session();
  await s.query(`set ripresa.fake_now = ${lit(T0)}`);
  await s.query("select ripresa_v1.put_queue('q', '{}')");
  await growBacklog(s, { queue: 'q', series: 1, state: 'ready', version: 1, runAt: `${lit(T0)}::timestamptz - interval '1 hour'` }, 0, 10_000);
  await growBacklog(s, { queue: 'q', series: 2, state: 'succeeded', version: 1, runAt: `${lit(T0)}::timestamptz - interval '2 hours'` }, 0, 10_000);
  await s.query('alter table ripresa.tasks set (autovacuum_enabled = off)');
  await s.query('vacuum analyze ripresa.tasks');
  // Each job alone, under tick's planner settings, after warming up.
  for (const setting of ['jit = off', 'enable_seqscan = off', 'enable_bitmapscan = off', 'enable_sort = off']) await s.query(`set ${setting}`);
  const measure = async () => {
    const out: Record<string, number> = {};
    for (const job of ['running', 'promote', 'deadlines', 'retention']) {
      const sql = `select ripresa.tick_${job}(ripresa.now(), clock_timestamp() + interval '100 milliseconds', 4)`;
      for (let i = 0; i < 8; i++) await s.query(sql);
      out[job] = await callBuffers(s, sql);
    }
    return out;
  };
  const auto = await measure();
  await s.query('set plan_cache_mode = force_generic_plan');
  const generic = await measure();
  record({ test: 'idle jobs, default and generic plans', auto, generic });
  expect(auto).toEqual(generic);
});

// E17's bucket job at the partition cap (B, "The cap on that path"): the install's buckets stop at
// the cap (37fd9a93), so past the middle of the current bucket the horizon (the longest retention
// plus two buckets) wants one bucket more than the cap allows. The job can't make it until the
// oldest bucket retires, and an idle tick took the job's full path for it on every call there: 104
// buffers in the bucket's second day against 80 in its first on the bench server (bench gate,
// tick_idle_buffers, 2026-11-16). An idle tick costs the same wherever now falls in its bucket.
test('an idle tick at the partition cap costs the same early and late in its bucket, where the horizon wants a bucket the cap leaves out', { timeout: 120_000 }, async ({
  db,
}) => {
  const s = await db.session();
  const { rows: [b] } = await s.query<{ lo: Date; hi: Date; attached: number; cap: number }>(
    `select b.lo, b.hi, ripresa.history_attached() as attached, ripresa.history_cap() as cap
     from ripresa.history_buckets as b where b.id > 0 and b.state = 'open' order by b.lo limit 1`,
  );
  // The default max_locks_per_transaction, 64: a cap of 6 two-day buckets, all made by the install.
  test.skip(b!.attached < b!.cap, `the install is below its partition cap (${b!.attached} of ${b!.cap})`);
  const median = (xs: number[]) => [...xs].sort((x, y) => x - y)[Math.floor(xs.length / 2)] as number;
  const at = async (when: Date) => {
    await s.query(`set ripresa.fake_now = ${lit(when.toISOString())}`);
    // The metrics job (E18) publishes its cut for the new time first, until it has nothing to do.
    for (let i = 0; i < 100; i++) {
      const { rows: r } = await s.query<{ report: { metrics: { batches?: number } } }>('select report from ripresa_v1.tick(null, 1000)');
      if (r[0]?.report.metrics.batches === 0) break;
    }
    // Warmed up as bench/gate.py's call_buffers is, then the median of five.
    for (let i = 0; i < 10; i++) await s.query(TICK);
    const samples: number[] = [];
    for (let i = 0; i < 5; i++) samples.push(await callBuffers(s, TICK));
    await s.query('begin');
    const { rows: r } = await s.query<{ report: { buckets: Record<string, unknown> } }>('select report from ripresa_v1.tick(null, 100)');
    await s.query('rollback');
    return { buffers: median(samples), buckets: r[0]!.report.buckets };
  };
  const hour = 3_600_000;
  const early = await at(new Date(b!.lo.getTime() + hour));
  const late = await at(new Date(b!.hi.getTime() - hour));
  record({ test: 'idle tick at the cap, early and late in its bucket', cap: b!.cap, early: early.buffers, late: late.buffers });

  for (const [when, r] of [['early', early], ['late', late]] as const) {
    expect({ when, created: r.buckets.created, closed: r.buckets.closed, next_due_at: r.buckets.next_due_at }).toEqual({
      when,
      created: 0,
      closed: 0,
      next_due_at: b!.hi.toISOString().replace(/\.(\d{3})Z$/, '.$1000Z'),
    });
  }
  // What the attaching step would say: late in the bucket, the cap stopped it.
  expect(early.buckets.cap_reached).toBe(false);
  expect(late.buckets.cap_reached).toBe(true);
  expect(late.buffers).toBe(early.buffers);
});
