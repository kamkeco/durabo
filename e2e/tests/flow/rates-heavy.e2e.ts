// E09's third "done when" ("a limit of N per second holds within 1% over 10 minutes across 8
// workers"; .ael/limits.k, invariant.admission_order): real worker processes (rates-worker.ts, through
// the workbench's `procs`) claim in batches and complete at once from two queues on the real clock,
// one at N a second with burst B on its own limit (rate_limit) and one at the same on one key
// (rate_limit_per_key, every task of key k). Demand stays above the rate throughout: a backlog of
// 1.5 · S · N each, held from the start (enqueued once a setup claim has spent the burst and the
// bucket parked a task, so every task enqueued after it is held at once), plus 50 a second enqueued;
// this process runs tick as a deployment would. For each queue, over the S seconds from the
// workers' first start, by attempts.started_at (the fence time the bucket spent at): the starts are
// between 0.99 · S · N and S · N + B; every 1 s window, the setup's starts included, holds at most
// N + B; at the end no task is held without a due time (its bucket's held_due), and tasks are left
// (the backlog never ran out). The default suite runs it for 30 s; DURABO_E2E_HEAVY=1 adds the
// Done-when itself (N 200, burst 200, 8 workers, 600 s), then 1,000 a second (8 shards: clamp(ceil(
// 1000 / 100), 1, least(8, 1000))) and 32 workers. DURABO_E2E_RATES_S sets the heavy runs' seconds.
// bench/flow_rates.py measures the same on the durable server.
//
// Held from the start and, in the default suite, ready too: a ready backlog
// under a bucket that holds tasks is parked by claims at most 100 a claim (no overtaking, path 4),
// and the tasks the bucket admits meanwhile keep their place in claim order (T21 keeps run_at, G1b),
// ahead of the backlog still unparked, so the next claims start them. Before G1b an admission's
// run_at was its time, the admitted tasks sat behind that backlog until claims had parked all of
// it, and the bucket's tokens past its burst were lost (G1, 2026-11-23: a 9,000-task ready backlog
// cost 8 workers about 5 s of starts; e2e/tests/flow/admitted-order.e2e.ts is the regression).

import { availableParallelism } from 'node:os';
import { join } from 'node:path';

import { expect, test } from '../../fixtures/index.ts';
import type { ManagedProcess } from '../../fixtures/processes.ts';
import { Engine } from '../engine/helpers.ts';

const HEAVY = process.env.DURABO_E2E_HEAVY === '1';
const HEAVY_S = Number(process.env.DURABO_E2E_RATES_S ?? 600);
const WORKER = join(import.meta.dirname, 'rates-worker.ts');
const BATCH = 100;
const ENQUEUED_PER_S = 50;
const SETUP_WORKER = '00000000-0000-4000-8000-0000000000a1';
const CAPS = JSON.stringify([{ task: 'job', version: 1 }]);
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

// DURABO_E2E_RATES_CEILING=<workers> (with DURABO_E2E_HEAVY=1) adds the machine's ceiling: the
// same workers, queues and demand with no rate set, a backlog of 5 · S · 1,000 ready each, starts a
// second per queue printed (flow-ceiling:), nothing asserted but that demand lasted. A run below its
// bound is the laptop's when the ceiling is below the rate (both queues) plus 20% (G1b brief).
const CEILING = Number(process.env.DURABO_E2E_RATES_CEILING ?? 0);
// DURABO_E2E_RATES_EXTRA=<rate> (with DURABO_E2E_HEAVY=1) adds that rate, burst the same, 8
// workers: the largest rate the machine sustains with its margin, when 1,000 a second is past it.
const EXTRA = Number(process.env.DURABO_E2E_RATES_EXTRA ?? 0);
const SETUP_BATCH = 1_000;

interface Shape { rate: number; burst: number; workers: number; seconds: number; backlog?: 'held' | 'ready'; ceiling?: boolean }

// Both queues run at once. Leave headroom for the producer and tick on small hosts and CI's
// two CPUs, where 200 starts/s per queue exceeds the workers' throughput.
const SHORT = !HEAVY && (process.env.CI || availableParallelism() <= 4)
  ? { rate: 50, burst: 50, workers: 4, seconds: 30 }
  : { rate: 200, burst: 200, workers: 8, seconds: 30 };
const SHAPES: Shape[] = [
  SHORT,
  { ...SHORT, backlog: 'ready' },
  ...(HEAVY ? [
    { rate: 200, burst: 200, workers: 8, seconds: HEAVY_S },
    { rate: 1000, burst: 1000, workers: 8, seconds: HEAVY_S },
    { rate: 200, burst: 200, workers: 32, seconds: HEAVY_S },
  ] : []),
  ...(HEAVY && EXTRA > 0 ? [{ rate: EXTRA, burst: EXTRA, workers: 8, seconds: HEAVY_S }] : []),
  ...(HEAVY && CEILING > 0 ? [{ rate: 1000, burst: 1000, workers: CEILING, seconds: HEAVY_S, backlog: 'ready' as const, ceiling: true }] : []),
];

/** The two queues: the queue's own bucket and one key's (no rate at all for the ceiling). */
const QUEUES = [
  { queue: 'own', key: null, settings: (s: Shape) => (s.ceiling ? {} : { rate_limit: s.rate, rate_burst: s.burst }) },
  { queue: 'key', key: 'k', settings: (s: Shape) => (s.ceiling ? {} : { rate_limit_per_key: s.rate, rate_burst_per_key: s.burst }) },
] as const;

const ENQUEUE = `select count(*)::int as n from generate_series(1, $3::int) as g,
  lateral durabo_v1.enqueue($1::text, 'job', to_jsonb(g), $2::jsonb) as x`;

async function enqueue(e: Engine, queue: string, key: string | null, n: number): Promise<void> {
  const options = JSON.stringify(key === null ? {} : { concurrency_key: key });
  for (let i = 0; i < n; i += 5_000) await e.query(ENQUEUE, [queue, options, Math.min(5_000, n - i)]);
}

/**
 * Spends the bucket's burst with setup claims, back to back, until one parks a task: from then on
 * it holds every task enqueued. Claims outpace the refill (a round that also completed its tasks
 * didn't, at 1,000 a second); what they started is completed after.
 */
async function holdFromTheStart(e: Engine, queue: string, key: string | null, burst: number): Promise<void> {
  const claimed: Array<{ task_id: string; epoch: string; lease_token: string }> = [];
  await enqueue(e, queue, key, 2 * burst + SETUP_BATCH);
  // Until the bucket holds tasks. Tasks still ready then are ahead of the backlog in claim order and
  // part of the demand. Waiting also for no ready task it didn't admit raced the refill at 1,000 a
  // second once admitted tasks kept their place (G1b): a claim that fills up with them parks none.
  // Claims of 1,000 a round: one of 100 with a count after it didn't outpace a refill of 1,000 a
  // second on a loaded machine (heavy-1000b: held 0, ready 100 after 1,000 rounds).
  let done = false;
  let n = { held: 0, ready: 0 };
  for (let round = 0; round < 1_000 && !done; round++) {
    claimed.push(...await e.query<{ task_id: string; epoch: string; lease_token: string }>(
      'select task_id, epoch, lease_token from durabo_v1.claim($1, $2, $3, $4, 600000) where task_id is not null',
      [SETUP_WORKER, queue, CAPS, SETUP_BATCH]));
    n = await e.one<{ held: number; ready: number }>(
      `select count(*) filter (where state = 'held')::int as held, count(*) filter (where state = 'ready')::int as ready
       from durabo.tasks where queue = $1 and state in ('held', 'ready')`, [queue]);
    done = n.held > 0;
    if (!done && n.ready < SETUP_BATCH) await enqueue(e, queue, key, 2 * burst + SETUP_BATCH);
  }
  if (!done) {
    const tasks = await e.query(
      `select state, rate_admitted, held_by::text, run_at <= durabo.fence_now() as due, count(*)::int as n,
              min(run_at)::text as min_run_at, max(entered_by) as entered_by
       from durabo.tasks where queue = $1 and state in ('ready', 'held', 'running') group by 1, 2, 3, 4`, [queue]);
    const shards = await e.query(
      `select id::text, shard, (tat - durabo.flow_rate_us(durabo.fence_now()))::bigint as tat_ahead_us, held_due::text
       from durabo.flow_rates where queue = $1 order by shard`, [queue]);
    const probe = await e.query(
      `select count(*)::int as rows, count(task_id)::int as tasks
       from durabo_v1.claim($1, $2, $3, $4, 600000)`, [SETUP_WORKER, queue, CAPS, BATCH]);
    const others = await e.query(
      `select pid, state, left(query, 120) as query from pg_stat_activity
       where datname = current_database() and pid <> pg_backend_pid() and state <> 'idle'`);
    throw new Error(`${queue}: the setup claims left no task held (last: ${JSON.stringify(n)}; tasks ${JSON.stringify(tasks)}; `
      + `shards ${JSON.stringify(shards)}; a claim now ${JSON.stringify(probe)}; other sessions ${JSON.stringify(others)})`);
  }
  for (let i = 0; i < claimed.length; i += 1_000) {
    const part = claimed.slice(i, i + 1_000);
    await e.query(
      `select count(*) from unnest($1::uuid[], $2::bigint[], $3::uuid[]) as c (id, epoch, token),
         lateral durabo_v1.complete(c.id, c.epoch, c.token, 'null'::jsonb) as s`,
      [part.map((r) => r.task_id), part.map((r) => r.epoch), part.map((r) => r.lease_token)]);
  }
}

interface Outcome {
  queue: string; starts: number; lower: number; upper: number; achieved_per_s: number;
  worst_1s: number; window_bound: number; held_without_due: number; left: number;
}

/**
 * What the run did on one queue: its starts in the S seconds from the first after `after`, the
 * worst 1 s window of all its starts, its held tasks without a due time and its tasks left.
 */
async function outcome(e: Engine, queue: string, s: Shape, after: string): Promise<Outcome> {
  const r = await e.one<{ starts: number; worst: number; held_without_due: number; left: number }>(
    `with s as (
       select a.started_at from durabo_test.attempts as a join durabo_test.tasks as t on t.id = a.task_id
       where t.queue = $1),
     t0 as (select min(started_at) as t0 from s where started_at > $3::timestamptz)
     select (select count(*) from s, t0 where s.started_at >= t0.t0 and s.started_at < t0.t0 + make_interval(secs => $2))::int as starts,
            (select coalesce(max(n), 0) from (
               select count(*) over (order by started_at range between current row and interval '999999 microseconds' following) as n
               from s) as w)::int as worst,
            (select count(*) from durabo.tasks as h left join durabo.flow_rates as b on b.id = h.held_by and b.shard = 0
             where h.queue = $1 and h.state = 'held' and b.held_due is null)::int as held_without_due,
            (select count(*) from durabo.tasks as h where h.queue = $1 and h.state in ('ready', 'held'))::int as left`,
    [queue, s.seconds, after]);
  return {
    queue, starts: r.starts, lower: Math.ceil(0.99 * s.seconds * s.rate), upper: s.seconds * s.rate + s.burst,
    achieved_per_s: Math.round((r.starts / s.seconds) * 100) / 100, worst_1s: r.worst, window_bound: s.rate + s.burst,
    held_without_due: r.held_without_due, left: r.left,
  };
}

/** Per queue: the samples' count, p10, p50 and p90, and how many sat at `edge` (empty, or the burst). */
function spread(by: Record<string, number[]>, edge: () => number): Record<string, Record<string, number>> {
  return Object.fromEntries(Object.entries(by).map(([k, v]) => {
    const xs = [...v].sort((a, b) => a - b);
    const at = (p: number) => xs[Math.min(xs.length - 1, Math.floor(p * xs.length))] ?? 0;
    return [k, { samples: xs.length, p10: at(0.1), p50: at(0.5), p90: at(0.9), at_edge: xs.filter((x) => x === edge()).length }];
  }));
}

for (const s of SHAPES) {
  const backlog = Math.ceil((s.ceiling ? 5 : 1.5) * s.seconds * s.rate);
  const title = s.ceiling
    ? `no rate, ${s.workers} worker processes, ${s.seconds} s: the machine's ceiling, starts a second`
    : `${s.rate} a second, burst ${s.burst}, ${s.workers} worker processes, ${s.seconds} s`
      + `${s.backlog === 'ready' ? ', the backlog ready before the bucket holds a task' : ''}: `
      + 'the starts within 1% of the rate, every 1 s window within rate + burst, no held task without a due time';
  test(title, { timeout: (s.seconds * 1000) + 300_000 + (backlog * 2 * 0.2) + (s.seconds > 60 ? 900_000 : 0) }, async ({ db, procs, invariants }) => {
    const e = await Engine.openRealClock(db);
    for (const q of QUEUES) {
      await e.putQueue(q.queue, q.settings(s));
      if (s.backlog === 'ready') {
        // Ready before the bucket holds any task: claims park it 100 a claim, and what the bucket
        // admits meanwhile keeps its place in claim order, ahead of the rest (G1b).
        await enqueue(e, q.queue, q.key, backlog);
        continue;
      }
      await holdFromTheStart(e, q.queue, q.key, s.burst);
      await enqueue(e, q.queue, q.key, backlog);
      expect((await e.one<{ n: number }>("select count(*)::int as n from durabo.tasks where queue = $1 and state = 'held'", [q.queue])).n,
        `${q.queue}: the backlog is held from the start`).toBeGreaterThan(backlog);
    }
    await e.query('analyze durabo.tasks');
    const { after } = await e.one<{ after: string }>('select clock_timestamp()::text as after');
    const workers: ManagedProcess[] = await Promise.all(Array.from({ length: s.workers }, async (_, i) => {
      const p = await procs.node(`rates-worker-${i}`, WORKER, [db.url, QUEUES.map((q) => q.queue).join(','), String(BATCH)]);
      await p.waitForLine('ready', { timeoutMs: 30_000 });
      return p;
    }));
    let running = true;
    const failures: string[] = [];
    const ticker = (async () => {
      const t = await Engine.openRealClock(db);
      while (running) {
        await t.tick(250);
        await sleep(20);
      }
    })().catch((error: unknown) => { failures.push(`tick: ${String(error)}`); });
    const producer = (async () => {
      const p = await Engine.openRealClock(db);
      while (running) {
        for (const q of QUEUES) await enqueue(p, q.queue, q.key, ENQUEUED_PER_S / 10);
        await sleep(100);
      }
    })().catch((error: unknown) => { failures.push(`enqueue: ${String(error)}`); });
    // Until both queues' first starts by a worker are S seconds and a little ago, on the database clock.
    let first: number | null = null;
    // Once a second, each queue's pool: the tasks its bucket admitted that no claim has taken yet (to
    // 2,000). Near the burst throughout, the workers can't keep up with what the bucket admits (the
    // machine's bound); often empty with starts short, the admission is (the engine's).
    // And its bucket's tokens: at the burst, the bucket is losing what it refills.
    const pool: Record<string, number[]> = Object.fromEntries(QUEUES.map((q) => [q.queue, []]));
    const tokens: Record<string, number[]> = {};
    for (;;) {
      const gone = workers.find((w) => !w.running);
      if (gone !== undefined) failures.push(`${gone.name} ${gone.status()}:\n${gone.tail()}`);
      if (failures.length > 0) break;
      first ??= (await e.one<{ f: number | null }>(
        `select case when count(f) = count(*) then extract(epoch from max(f))::float8 end as f from (
           select (select min(a.started_at) from durabo_test.attempts as a join durabo_test.tasks as t on t.id = a.task_id
                   where t.queue = q.name and a.started_at > $2::timestamptz) as f
           from unnest($1::text[]) as q (name)) as x`, [QUEUES.map((q) => q.queue), after])).f;
      if (first !== null) {
        for (const q of QUEUES.filter(() => !s.ceiling)) {
          const r = await e.one<{ n: number; tokens: number }>(
            `select (select count(*)::int from (select 1 from durabo.tasks
                     where queue = $1 and state = 'ready' and rate_admitted limit 2000) as x) as n,
                    (select coalesce((durabo.flow_rate_state(q.name, coalesce($2, ''),
                       case when $2::text is null then q.rate_limit else q.rate_limit_per_key end,
                       case when $2::text is null then q.rate_interval_ms else q.rate_interval_ms_per_key end,
                       case when $2::text is null then q.rate_burst else q.rate_burst_per_key end,
                       durabo.fence_now())).tokens::int, -1)
                     from durabo.queues as q where q.name = $1) as tokens`, [q.queue, q.key]);
          pool[q.queue]?.push(r.n);
          (tokens[q.queue] ??= []).push(r.tokens);
        }
        const { now } = await e.one<{ now: number }>('select extract(epoch from clock_timestamp())::float8 as now');
        if (now >= first + s.seconds + 1.5) break;
      }
      await sleep(1_000);
    }
    for (const w of workers) w.signal('SIGKILL');
    running = false;
    await Promise.all([ticker, producer]);
    expect(failures).toEqual([]);
    // One more tick, as a deployment's next: a task enqueue held while the job cleared its bucket's
    // held_due is due again after the visit's next round (contract: "Rate limits").
    await e.tick(1_000);
    const outcomes = [];
    for (const q of QUEUES) outcomes.push(await outcome(e, q.queue, s, after));
    console.log(`${s.ceiling ? 'flow-ceiling' : 'rates-heavy'}: ${JSON.stringify({ ...s, backlog, batch: BATCH, enqueued_per_s: ENQUEUED_PER_S, outcomes,
      total_per_s: outcomes.reduce((a, o) => a + o.achieved_per_s, 0),
      pool: spread(pool, () => 0), tokens: spread(tokens, () => s.burst) })}`);
    if (s.ceiling) {
      for (const o of outcomes) expect(o.left, `${o.queue}: demand lasted`).toBeGreaterThan(0);
    }
    for (const o of s.ceiling ? [] : outcomes) {
      expect(o.starts, `${o.queue}: starts in ${s.seconds} s`).toBeGreaterThanOrEqual(o.lower);
      expect(o.starts, `${o.queue}: starts in ${s.seconds} s`).toBeLessThanOrEqual(o.upper);
      expect(o.worst_1s, `${o.queue}: the worst 1 s window`).toBeLessThanOrEqual(o.window_bound);
      expect(o.held_without_due, `${o.queue}: held without a due time`).toBe(0);
      expect(o.left, `${o.queue}: demand above the rate throughout`).toBeGreaterThan(0);
    }
    if (s.seconds > 60 || s.ceiling) {
      // The catalog on what the run left, every worker gone, with no time budget: the teardown's
      // check (25 s) doesn't cover a few hundred thousand tasks (G1's first heavy run: S timed out).
      await invariants.expectHold({ statementTimeoutMs: 900_000 });
      invariants.optOut('checked in full just before, after the run, with a 15-minute statement timeout: the teardown budget does not cover this many tasks');
    }
  });
}
