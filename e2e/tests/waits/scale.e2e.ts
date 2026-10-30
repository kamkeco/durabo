// Waiting costs its rows and nothing else: 100,000 waiting tasks hold no lease and don't change
// what a claim reads (shared buffers from EXPLAIN (ANALYZE, BUFFERS), which don't depend on load).
// 100,000 rows make it a heavy test, run with RIPRESA_E2E_HEAVY=1; by default it runs at 5,000.

import { expect, test } from '../../fixtures/index.ts';
import { CAPS, Engine, T0, WORKER_A } from '../engine/helpers.ts';
import { send } from './helpers.ts';

const WAITING = process.env.RIPRESA_E2E_HEAVY === '1' ? 100_000 : 5_000;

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

test(`${WAITING.toLocaleString('en')} waiting tasks hold no leases and add nothing to a claim`, { timeout: 300_000 }, async ({ db, invariants }) => {
  invariants.optOut('grows its tables with direct inserts, without the attempts, waits and leases the engine would write behind them', ['I2r', 'I3', 'I5']);
  const e = await Engine.open(db);
  for (let i = 0; i < 5; i++) await e.enqueue('q', 'job', { i });
  const empty = await steadyClaimBuffers(e);

  // The same rows twice: first as finished history, then waiting. A bigger table costs a
  // claim's writes a B-tree level or so, whatever its rows are; waiting must cost nothing more.
  await e.query(
    `insert into ripresa.tasks (id, queue, task, state, run_at, payload, max_attempts, retry, epoch,
       enqueued_at, finished_at, root_id)
     select s.id, 'q', 'job', 'succeeded', $1, '{}', 5, '{"kind": "none"}', 1, $1, $1, s.id
     from (select ripresa.uuidv7() as id from generate_series(1, $2)) as s`,
    [T0, WAITING],
  );
  await e.query('vacuum analyze ripresa.tasks');
  const finished = await steadyClaimBuffers(e);

  await e.query("update ripresa.tasks set state = 'waiting', finished_at = null where state = 'succeeded'");
  await e.query(
    `insert into ripresa.waits (task_id, seq, kind, name, epoch, topic, deadline_at, created_at)
     select t.id, 0, 'receive', 'approval', 1, 'decision', $1::timestamptz + interval '1 day', $1
     from ripresa.tasks as t where t.state = 'waiting'`,
    [T0],
  );
  await e.query('vacuum analyze ripresa.tasks');
  await e.query('vacuum analyze ripresa.waits');
  expect((await e.one<{ n: number }>("select count(*)::int as n from ripresa.tasks where state = 'waiting'")).n).toBe(WAITING);
  expect((await e.one<{ n: number }>('select count(*)::int as n from ripresa.leases')).n).toBe(0);

  const waiting = await steadyClaimBuffers(e);
  console.log(`claim of 1: ${empty} buffers with 5 ready tasks, ${finished} with ${WAITING} finished, ${waiting} with ${WAITING} waiting`);
  expect(waiting).toBeLessThanOrEqual(finished + 1);

  // tick finds the next wait deadline from its index head, and a send still wakes one waiter.
  const t = await e.tick(60_000);
  expect(t.report.waits).toMatchObject({ processed: 0, more: false });
  expect(t.next_due_at).toEqual(new Date(Date.parse(T0) + 86_400_000));
  const one = await e.one<{ id: string }>('select task_id as id from ripresa.waits order by task_id limit 1');
  expect((await send(e, one.id, 'decision', { ok: true })).status).toBe('delivered');
  expect((await e.task(one.id)).state).toBe('ready');
});
