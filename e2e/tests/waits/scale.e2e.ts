// Waiting costs its rows and nothing else (E06, Done-when 6): waiting tasks hold no lease, and
// neither a claim nor an idle tick reads more for them than on an empty install, but for the index
// levels any table that size adds (shared buffers from EXPLAIN (ANALYZE, BUFFERS), which don't
// depend on load). A million waiting tasks make it a heavy test, run with RIPRESA_E2E_HEAVY=1; by
// default it runs at 5,000.

import { expect, test } from '../../fixtures/index.ts';
import { callBuffers, record } from '../claims/helpers.ts';
import { CAPS, Engine, T0, WORKER_A } from '../engine/helpers.ts';
import { send } from './helpers.ts';

const HEAVY = process.env.RIPRESA_E2E_HEAVY === '1';
const WAITING = HEAVY ? 1_000_000 : 5_000;
/** Rows a statement grows: a long transaction would hold back pruning for every test beside it. */
const BATCH = 25_000;
/** What a table of WAITING rows may add to an idle tick: a B-tree level or two on each index it probes (maintenance/idle.e2e.ts's bound). */
const TICK_LEVELS = 10;
/**
 * The B-tree levels each index on ripresa.tasks gains from an empty install to WAITING rows (uuid
 * keys, a few hundred to a page): one at 5,000 rows, two at a million. A claim's writes descend
 * each of them once (measured: 43 buffers on an empty install, 50 at 5,000 rows finished or waiting).
 */
const LEVELS = HEAVY ? 2 : 1;

/** An idle tick's buffers, once the metrics job (E18) has folded every delta the growth left. */
async function idleTickBuffers(e: Engine): Promise<number> {
  for (let i = 0; i < 100_000; i++) {
    const r = await e.one<{ report: { metrics?: { batches?: number } } }>('select report from ripresa_v1.tick(null, 1000)');
    if ((r.report.metrics?.batches ?? 0) === 0) break;
  }
  const sql = 'select * from ripresa_v1.tick()';
  await e.query(sql);
  await e.query(sql);
  return callBuffers(e.client, sql);
}

interface PlanNode {
  'Shared Hit Blocks': number;
  'Shared Read Blocks': number;
}

/** Buffers a claim of one task touches, measured inside a transaction that's rolled back. */
async function claimBuffers(e: Engine): Promise<number> {
  await e.query('begin');
  try {
    const rows = await e.query<{ 'QUERY PLAN': Array<{ Plan: PlanNode }> }>(
      `explain (analyze, buffers, format json)
       select * from ripresa_v1.claim('${WORKER_A}', 'q', '${JSON.stringify(CAPS)}', 1, 10000)`,
    );
    const plan = (rows[0] as { 'QUERY PLAN': Array<{ Plan: PlanNode }> })['QUERY PLAN'][0]!.Plan;
    return plan['Shared Hit Blocks'] + plan['Shared Read Blocks'];
  } finally {
    await e.query('rollback');
  }
}

async function steadyClaimBuffers(e: Engine): Promise<number> {
  // The first calls in a session plan the function's statements and read the catalog.
  await claimBuffers(e);
  await claimBuffers(e);
  return claimBuffers(e);
}

test(`${WAITING.toLocaleString('en')} waiting tasks hold no leases and add nothing to a claim or an idle tick`, { timeout: HEAVY ? 3_600_000 : 300_000 }, async ({ db, invariants }) => {
  invariants.optOut('grows its tables with direct inserts, without the attempts, waits and leases the engine would write behind them', ['I2r', 'I3', 'I5']);
  // I9's catalog query reads every task: over a million it outruns the teardown's 10 s statement timeout.
  if (HEAVY) invariants.optOut("a million tasks: I9's query outruns the teardown's statement timeout", ['I9']);
  const e = await Engine.open(db);
  const began = Date.now();
  for (let i = 0; i < 5; i++) await e.enqueue('q', 'job', { i });
  // An empty install, but for the five ready tasks a claim needs.
  const empty = { claim: await steadyClaimBuffers(e), tick: await idleTickBuffers(e) };

  // The same rows twice: first as finished history, then waiting. A bigger table costs a
  // claim's writes a B-tree level or so, whatever its rows are; waiting must cost nothing more.
  for (let done = 0; done < WAITING; done += BATCH) {
    await e.query(
      `insert into ripresa.tasks (id, queue, task, state, run_at, payload, max_attempts, retry, epoch,
         enqueued_at, finished_at, root_id)
       select s.id, 'q', 'job', 'succeeded', $1, '{}', 5, '{"kind": "none"}', 1, $1, $1, s.id
       from (select ripresa.uuidv7() as id from generate_series(1, $2)) as s`,
      [T0, Math.min(BATCH, WAITING - done)],
    );
  }
  await e.query('vacuum analyze ripresa.tasks');
  const finished = { claim: await steadyClaimBuffers(e), tick: await idleTickBuffers(e) };

  // Each batch turns finished tasks into waiting ones, each with a receive due in a day.
  for (let done = 0; done < WAITING; done += BATCH) {
    await e.query(
      `with b as (select id from ripresa.tasks where state = 'succeeded' order by id limit $2),
            u as (update ripresa.tasks as t set state = 'waiting', finished_at = null from b where t.id = b.id returning t.id)
       insert into ripresa.waits (task_id, seq, kind, name, epoch, topic, deadline_at, created_at)
       select u.id, 0, 'receive', 'approval', 1, 'decision', $1::timestamptz + interval '1 day', $1 from u`,
      [T0, BATCH],
    );
  }
  await e.query('vacuum analyze ripresa.tasks');
  await e.query('vacuum analyze ripresa.waits');
  expect((await e.one<{ n: number }>("select count(*)::int as n from ripresa.tasks where state = 'waiting'")).n).toBe(WAITING);
  expect((await e.one<{ n: number }>('select count(*)::int as n from ripresa.waits')).n).toBe(WAITING);
  expect((await e.one<{ n: number }>('select count(*)::int as n from ripresa.leases')).n).toBe(0);

  const waiting = { claim: await steadyClaimBuffers(e), tick: await idleTickBuffers(e) };
  const indexes = (await e.one<{ n: number }>("select count(*)::int as n from pg_index where indrelid = 'ripresa.tasks'::regclass")).n;
  record({ test: 'waiting tasks cost only their rows', waiting_tasks: WAITING, empty, finished, waiting, task_indexes: indexes, seconds: Math.round((Date.now() - began) / 1000) });
  expect(waiting.claim).toBeLessThanOrEqual(finished.claim + 1);
  expect(waiting.claim).toBeLessThanOrEqual(empty.claim + indexes * LEVELS);
  expect(waiting.tick).toBeLessThanOrEqual(empty.tick + TICK_LEVELS);

  // tick finds the next wait deadline from its index head, and a send still wakes one waiter.
  const t = await e.tick(60_000);
  expect(t.report.waits).toMatchObject({ processed: 0, more: false });
  expect(t.next_due_at).toEqual(new Date(Date.parse(T0) + 86_400_000));
  const one = await e.one<{ id: string }>('select task_id as id from ripresa.waits order by task_id limit 1');
  expect((await send(e, one.id, 'decision', { ok: true })).status).toBe('delivered');
  expect((await e.task(one.id)).state).toBe('ready');
});
