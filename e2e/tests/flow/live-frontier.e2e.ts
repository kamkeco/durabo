// Round 10 of the rate build (the coordinator's decision of 2026-11-10; docs/design/core-contract.md,
// "Flow control (E09)", and rate-limits.md section 3): the flow job's visit of a live slot limit
// takes its held tasks through a charged, resumable frontier (780 flow_limit_window), not
// `limit room ... skip locked`, which read past every locked held task, uncharged. Every visit
// re-examines the limit's first 10 and goes on from the saved position; every task examined costs
// 1; a frontier that reaches the last task deletes its position.

import { expect, test } from '../../fixtures/index.ts';
import { planProblems, statementPlans, type PlanNode, type StatementPlan } from '../claims/helpers.ts';
import { Engine } from '../engine/helpers.ts';

const ISOLATIONS = ['read committed', 'repeatable read', 'serializable'] as const;
const TICK = "select ripresa.tick_flow(ripresa.fence_now(), clock_timestamp() - interval '1 second', 48)";
/** Rows the session's open transaction has written to every table the flow job's batches write. */
const LEDGER = `select coalesce(sum(n_tup_ins + n_tup_upd + n_tup_del), 0)::int as n from pg_stat_xact_user_tables
  where schemaname = 'ripresa' and relname in ('tasks', 'flow_sweep', 'flow_rates_release', 'flow_rates', 'flow_rates_retire',
                                               'tick_deferrals', 'tick_bisections', 'maintenance_errors')`;

/** The most rows one scan of tasks read in the statements that use tasks_held, and how many those are. */
function tasksHeldReads(plans: StatementPlan[]): { statements: number; maxRead: number; on: StatementPlan[] } {
  const nodes = (n: PlanNode): PlanNode[] => [n, ...((n.Plans ?? []) as PlanNode[]).flatMap(nodes)];
  const on = plans.filter((s) => nodes(s.plan).some((n) => n['Index Name'] === 'tasks_held'));
  let maxRead = 0;
  for (const s of on) {
    for (const n of nodes(s.plan)) {
      if (n['Relation Name'] !== 'tasks') continue;
      maxRead = Math.max(maxRead, Number(n['Actual Loops'] ?? 1) * (Number(n['Actual Rows'] ?? 0) + Number(n['Rows Removed by Filter'] ?? 0)));
    }
  }
  return { statements: on.length, maxRead, on };
}

/**
 * A live limit of 1 on queue v with its one slot free and `n` held tasks, every one locked by another
 * transaction while the running task's end freed the slot (so its own one-task admission took
 * none): the locker that holds them, and their ids in claim order.
 */
async function lockedLimit(db: Parameters<typeof Engine.open>[0], n: number): Promise<{ e: Engine; locker: Engine; order: string[] }> {
  const e = await Engine.open(db);
  await e.query("set lock_timeout = '2s'; set statement_timeout = '60s'");
  await e.putQueue('v', { max_running: 1 });
  await e.enqueue('v', 'job', 'run');
  const [run] = await e.claim('v', { limit: 1, leaseMs: 3_600_000 });
  await e.query("select ripresa_v1.enqueue('v', 'job', to_jsonb(g), '{}') from generate_series(1, $1) as g", [n]);
  const order = (await e.query<{ id: string }>(
    "select id::text from ripresa.tasks where queue = 'v' and state = 'held' order by claim_rank, run_at, id")).map((r) => r.id);
  expect(order.length).toBe(n);
  await e.query('vacuum analyze ripresa.tasks');
  const locker = await Engine.open(db);
  await locker.query('begin');
  await locker.query('select 1 from ripresa.tasks where id = any ($1::uuid[]) for no key update', [order]);
  await e.complete({ task_id: run!.task_id, epoch: run!.epoch, lease_token: run!.lease_token });
  expect(await ready(e, order)).toEqual([]);
  expect((await e.one<{ n: number }>("select ripresa.flow_room((select id from ripresa.flow_keys where queue = 'v'), 500) as n")).n).toBe(1);
  return { e, locker, order };
}

/** Claim-order indexes of the queue's ready tasks. */
async function ready(e: Engine, order: string[]): Promise<number[]> {
  const ids = (await e.query<{ id: string }>("select id::text from ripresa.tasks where queue = 'v' and state = 'ready'")).map((r) => r.id);
  return ids.map((id) => order.indexOf(id)).sort((a, b) => a - b);
}

/** One flow job call, budget spent, in a fresh backend at the isolation: its writes from a zero baseline. */
async function call(db: Parameters<typeof Engine.open>[0], iso: string): Promise<{ zero: number; writes: number }> {
  const m = await Engine.open(db);
  await m.query("set lock_timeout = '2s'; set statement_timeout = '60s'");
  await m.query(`begin isolation level ${iso}`);
  const zero = (await m.one<{ n: number }>(LEDGER)).n;
  await m.query(TICK);
  const writes = (await m.one<{ n: number }>(LEDGER)).n;
  await m.query('commit');
  return { zero, writes };
}

test.describe('R10: a live limit\'s visit takes its held tasks through a charged, resumable frontier', () => {
  for (const iso of ISOLATIONS) {
    test(`public: 2,001 held under a live limit with room 1, the oldest 2,000 locked by another transaction, ${iso}: each call reads at most the window of tasks_held, plan guard clean, at most 500 writes; the last task is admitted within a bounded number of calls, and nothing else`, { timeout: 240_000 }, async ({ db }) => {
      const { e, locker, order } = await lockedLimit(db, 2001);
      // The newest free: the oldest 2,000 stay locked.
      const rest = await Engine.open(db);
      await locker.query('rollback');
      await rest.query('begin');
      await rest.query('select 1 from ripresa.tasks where id = any ($1::uuid[]) for no key update', [order.slice(0, 2000)]);
      // The first call's statements, measured and rolled back.
      const plans = await statementPlans(e.client, TICK);
      const reads = tasksHeldReads(plans);
      const raw = JSON.stringify({ statements: reads.statements, maxRead: reads.maxRead, problems: planProblems(reads.on, 500) });
      expect(reads.statements, raw).toBeGreaterThan(0);
      expect(reads.maxRead, raw).toBeGreaterThan(100);
      // Round 9 and before: `limit 1 ... skip locked` read 2,001 rows of tasks_held.
      expect(reads.maxRead, raw).toBeLessThanOrEqual(500);
      expect(planProblems(reads.on, 500), raw).toEqual([]);
      const seen: { zero: number; writes: number; ready: number[] }[] = [];
      for (let i = 0; i < 12 && (await ready(e, order)).length === 0; i++) seen.push({ ...(await call(db, iso)), ready: await ready(e, order) });
      const all = JSON.stringify(seen);
      for (const s of seen) {
        expect(s.zero, all).toBe(0);
        expect(s.writes, all).toBeLessThanOrEqual(500);
      }
      // About 488 examined a visit past the head; a limit passed over (nothing taken, all it read
      // locked) is visited again after the visit wraps, every other call with one limit.
      expect(seen.length, all).toBeLessThanOrEqual(10);
      expect(await ready(e, order), all).toEqual([2000]);
      await rest.query('rollback');
    });
  }

  test('public: 601 held under a live limit with room 1, the oldest 500 locked: the oldest free task (claim order 500) is the one admitted, within 4 calls, each reading at most 500', { timeout: 120_000 }, async ({ db }) => {
    const { e, locker, order } = await lockedLimit(db, 601);
    const prefix = await Engine.open(db);
    await locker.query('rollback');
    await prefix.query('begin');
    await prefix.query('select 1 from ripresa.tasks where id = any ($1::uuid[]) for no key update', [order.slice(0, 500)]);
    const reads = tasksHeldReads(await statementPlans(e.client, TICK));
    expect(reads.maxRead, JSON.stringify(reads.maxRead)).toBeLessThanOrEqual(500);
    let calls = 0;
    while (calls < 4 && (await ready(e, order)).length === 0) {
      await call(db, 'read committed');
      calls++;
    }
    expect(await ready(e, order)).toEqual([500]);
    await prefix.query('rollback');
  });

  test('public: 2,000 held under a live limit, all locked, a call passes over them; once they are free the head takes the oldest (claim order 0) first, not the task after the frontier', { timeout: 120_000 }, async ({ db }) => {
    const { e, locker, order } = await lockedLimit(db, 2000);
    await call(db, 'read committed');
    expect(await ready(e, order)).toEqual([]);
    // The frontier is kept past the head.
    const { n } = await e.one<{ n: number }>(
      "select count(*)::int as n from ripresa.flow_rates_release where held_by = (select id from ripresa.flow_keys where queue = 'v')");
    expect(n).toBe(1);
    await locker.query('rollback');
    for (let i = 0; i < 3 && (await ready(e, order)).length === 0; i++) await call(db, 'read committed');
    expect(await ready(e, order)).toEqual([0]);
  });

  test('public: 601 held, all locked; one behind the head (claim order 100) is let go after the frontier passed it: it is admitted within one round of the frontier, which deletes its position at the end', { timeout: 120_000 }, async ({ db }) => {
    const { e, locker, order } = await lockedLimit(db, 601);
    await call(db, 'read committed');
    expect(await ready(e, order)).toEqual([]);
    const rest = await Engine.open(db);
    await locker.query('rollback');
    await rest.query('begin');
    await rest.query('select 1 from ripresa.tasks where id = any ($1::uuid[]) for no key update', [order.filter((_, i) => i !== 100)]);
    const seen: number[][] = [];
    for (let i = 0; i < 6 && (await ready(e, order)).length === 0; i++) {
      await call(db, 'read committed');
      seen.push(await ready(e, order));
    }
    expect(await ready(e, order), JSON.stringify(seen)).toEqual([100]);
    // The round that reached the last task deleted the position; the one that took 100 wrote a new one.
    const { n } = await e.one<{ n: number }>(
      "select count(*)::int as n from ripresa.flow_rates_release where held_by = (select id from ripresa.flow_keys where queue = 'v')");
    expect(n).toBe(1);
    await rest.query('rollback');
  });

  test('the window\'s mechanics: no room or 1 unit examines nothing; the head is the first 10, the frontier goes on from the position, every examined task charged 1 and the position 1, and reaching the last task deletes the position', async ({ db }) => {
    const { e, locker, order } = await lockedLimit(db, 40);
    const key = (await e.one<{ id: string }>("select id::text from ripresa.flow_keys where queue = 'v'")).id;
    const win = async (room: number, work: number) => e.one<{ o_work: number; o_capped: boolean; n: number }>(
      'select o_work, o_capped, cardinality(o_items)::int as n from ripresa.flow_limit_window($1, $2, $3, true)', [key, room, work]);
    const pos = async () => (await e.one<{ id: string | null }>(
      'select (select after_id::text from ripresa.flow_rates_release where held_by = $1) as id', [key])).id;
    expect(await win(0, 500)).toEqual({ o_work: 0, o_capped: false, n: 0 });
    expect(await win(1, 1)).toEqual({ o_work: 0, o_capped: true, n: 0 });
    // 21 units: 20 examined (head 10, then 10 more), all locked, and the position: 21.
    expect(await win(1, 21)).toEqual({ o_work: 21, o_capped: true, n: 0 });
    expect(await pos()).toBe(order[19]!);
    // Next: head 10, then from the position 20..29: the position moves to 29.
    expect(await win(1, 21)).toEqual({ o_work: 21, o_capped: true, n: 0 });
    expect(await pos()).toBe(order[29]!);
    // Then 30..39 reach the last task: 10 + 10 examined and the delete, not capped.
    expect(await win(1, 21)).toEqual({ o_work: 21, o_capped: false, n: 0 });
    expect(await pos()).toBeNull();
    await locker.query('rollback');
    // Free: the head takes the oldest within the room.
    await e.query('begin');
    const taken = await e.one<{ ids: string[] }>(
      'select array(select (i).id::text from unnest(o_items) as i) as ids from ripresa.flow_limit_window($1, 3, 500, true)', [key]);
    await e.query('rollback');
    expect(taken.ids).toEqual(order.slice(0, 3));
  });
});
