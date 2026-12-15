// Round 10 of the rate build, item 3 (docs/design/core-contract.md, "Flow control (E09)"): the flow
// job's four scans that read past every row another transaction held, uncharged (`limit n for
// update skip locked`; evidence .empryo r6-builder open-paths-diagnosis), now read a bounded,
// charged, resumable window: debts paid (tokens and owed rows), a removed limit's tokens and owed
// rows, the fold of count rows, and the establishing passes. Each test locks a prefix of 2,000 (500
// for the passes) in another transaction: one call reads at most the window, and the rows behind
// the prefix are reached within a bounded number of calls.

import { expect, test } from '../../fixtures/index.ts';
import { planProblems, statementPlans, type PlanNode, type StatementPlan } from '../claims/helpers.ts';
import { Engine } from '../engine/helpers.ts';

const ISOLATIONS = ['read committed', 'repeatable read', 'serializable'] as const;
const TICK = "select durabo.tick_flow(durabo.fence_now(), clock_timestamp() - interval '1 second', 48)";
// Calling the job directly bypasses tick's planner settings. With fresh statistics a
// single key matches every row, so even a one-token EXISTS can otherwise use a Seq Scan.
const TICK_SETTINGS = `select set_config(split_part(setting, '=', 1), split_part(setting, '=', 2), true)
                        from pg_proc as p, unnest(p.proconfig) as setting
                       where p.oid = 'durabo_v1.tick(uuid,integer)'::regprocedure`;
type Db = Parameters<typeof Engine.open>[0];

/** The most rows one scan node of `rel` read over the statements of a call, and those statements. */
async function reads(e: Engine, rel: string): Promise<{ rel: string; statements: number; maxRead: number; on: StatementPlan[] }> {
  const plans = await statementPlans(e.client, `${TICK_SETTINGS}; ${TICK}`);
  const nodes = (n: PlanNode): PlanNode[] => [n, ...((n.Plans ?? []) as PlanNode[]).flatMap(nodes)];
  const on = plans.filter((s) => nodes(s.plan).some((n) => n['Relation Name'] === rel));
  let maxRead = 0;
  for (const s of on) {
    for (const n of nodes(s.plan)) {
      if (n['Relation Name'] !== rel) continue;
      maxRead = Math.max(maxRead, Number(n['Actual Loops'] ?? 1) * (Number(n['Actual Rows'] ?? 0) + Number(n['Rows Removed by Filter'] ?? 0)));
    }
  }
  return { rel, statements: on.length, maxRead, on };
}

/** One flow job call, budget spent, in a fresh backend at the isolation; its report. */
async function call(db: Db, iso: string): Promise<Record<string, unknown>> {
  const m = await Engine.open(db);
  await m.query("set lock_timeout = '2s'; set statement_timeout = '60s'");
  await m.query(`begin isolation level ${iso}`);
  await m.query(TICK_SETTINGS);
  const { r } = await m.one<{ r: Record<string, unknown> }>(`${TICK} as r`);
  await m.query('commit');
  return r;
}

const n = async (e: Engine, sql: string, p: unknown[] = []): Promise<number> => (await e.one<{ n: number }>(`select (${sql})::int as n`, p)).n;

/** Queue d with a limit of 2,001, 2,001 running tasks, lowered to 1 and raised again: 2,000 tokens beside 2,000 debts. */
async function tokensBesideDebts(db: Db): Promise<Engine> {
  const e = await Engine.open(db);
  await e.query("set lock_timeout = '5s'; set statement_timeout = '120s'");
  await e.putQueue('d', { max_running: 2001 });
  await e.query("select durabo_v1.enqueue('d', 'job', to_jsonb(g), '{}') from generate_series(1, 2001) as g");
  let claimed = 0;
  for (let i = 0; i < 30 && claimed < 2001; i++) claimed += (await e.claim('d', { limit: 100, leaseMs: 3_600_000 })).length;
  expect(claimed).toBe(2001);
  await e.putQueue('d', { max_running: 1 });
  await e.putQueue('d', { max_running: 2001 });
  expect(await n(e, 'select count(*) from durabo.flow_free')).toBe(2000);
  expect(await n(e, 'select count(*) from durabo.flow_owed')).toBe(2000);
  await e.query('analyze durabo.flow_keys, durabo.flow_free, durabo.flow_owed');
  return e;
}

/** Another session's transaction holding rows of `table` in primary key order: all but the last `free`. */
async function lockPrefix(db: Db, table: string, order: string, free: number): Promise<Engine> {
  const locker = await Engine.open(db);
  await locker.query('begin');
  const total = (await locker.one<{ n: number }>(`select count(*)::int as n from durabo.${table}`)).n;
  await locker.query(`select 1 from durabo.${table} order by ${order} limit $1 for update`, [total - free]);
  return locker;
}

function guard(r: { rel: string; statements: number; maxRead: number; on: StatementPlan[] }, bound: number): void {
  // The relation's own scans: the job's other statements over its small fixed tables (an idle
  // probe of flow_keys, say) are planned as the planner likes and aren't what this measures.
  const problems = planProblems(r.on, bound).filter((p) => p.includes(` on ${r.rel} `));
  const raw = JSON.stringify({ statements: r.statements, maxRead: r.maxRead, problems });
  expect(r.statements, raw).toBeGreaterThan(0);
  expect(r.maxRead, raw).toBeLessThanOrEqual(bound);
  expect(problems, raw).toEqual([]);
}

test.describe('R10: the flow job\'s scans of tokens, owed rows, count rows and establishing passes read a bounded, charged, resumable window', () => {
  for (const iso of ISOLATIONS) {
    test(`public: 2,000 debts beside 2,000 tokens, all but the last token locked by another transaction, ${iso}: a call reads at most 500 tokens, and the free token pays a debt within 10 calls`, { timeout: 300_000 }, async ({ db }) => {
      const e = await tokensBesideDebts(db);
      const locker = await lockPrefix(db, 'flow_free', 'key_id, slot', 1);
      // Round 9 and before: `limit owed for update skip locked` read every locked token.
      guard(await reads(e, 'flow_free'), 500);
      let calls = 0;
      while (calls < 10 && (await n(e, 'select count(*) from durabo.flow_owed')) === 2000) {
        await call(db, iso);
        calls++;
      }
      expect(await n(e, 'select count(*) from durabo.flow_owed'), `calls ${calls}`).toBe(1999);
      await locker.query('rollback');
      // Free: the windows go on and pay the rest.
      for (let i = 0; i < 40 && (await n(e, 'select count(*) from durabo.flow_owed')) > 0; i++) await call(db, iso);
      expect(await n(e, 'select count(*) from durabo.flow_owed')).toBe(0);
      expect(await n(e, 'select count(*) from durabo.flow_windows')).toBe(0);
    });

    test(`public: a removed limit's 2,000 owed rows, all but the last locked by another transaction, ${iso}: a call reads at most 500 of them, and the free one is deleted within 10 calls (a removed limit cut with nothing deleted is passed over, so with one it is visited every other call)`, { timeout: 300_000 }, async ({ db }) => {
      const e = await tokensBesideDebts(db);
      await e.putQueue('d', { max_running: null });
      expect(await n(e, 'select count(*) from durabo.flow_removed')).toBe(1);
      const owed = await n(e, 'select count(*) from durabo.flow_owed');
      expect(owed).toBe(2000);
      const locker = await lockPrefix(db, 'flow_owed', 'key_id, slot', 1);
      guard(await reads(e, 'flow_owed'), 500);
      let calls = 0;
      while (calls < 10 && (await n(e, 'select count(*) from durabo.flow_owed')) === 2000) {
        await call(db, iso);
        calls++;
      }
      expect(await n(e, 'select count(*) from durabo.flow_owed'), `calls ${calls}`).toBe(1999);
      await locker.query('rollback');
      for (let i = 0; i < 20 && (await n(e, 'select count(*) from durabo.flow_owed')) > 0; i++) await call(db, iso);
      expect(await n(e, 'select count(*) from durabo.flow_owed')).toBe(0);
    });

    test(`public: a queue's 2,000 count rows, all but the last 2 locked by another transaction, ${iso}: a call reads at most 1,000 (and its look-ahead), and the 2 free ones are folded within 3 calls`, { timeout: 300_000 }, async ({ db }) => {
      const e = await Engine.open(db);
      await e.query("set lock_timeout = '5s'; set statement_timeout = '120s'");
      await e.putQueue('f', { max_outstanding: 1_000_000 });
      await e.tick();
      // A REPEATABLE READ producer adds a count row an enqueue.
      await e.query('begin isolation level repeatable read');
      await e.query("select durabo_v1.enqueue('f', 'job', to_jsonb(g), '{}') from generate_series(1, 2000) as g");
      await e.query('commit');
      expect(await n(e, "select count(*) from durabo.flow_counts where queue = 'f'")).toBe(2000);
      await e.query('analyze durabo.flow_counts');
      const locker = await lockPrefix(db, 'flow_counts', 'queue, id', 2);
      guard(await reads(e, 'flow_counts'), 1001);
      let calls = 0;
      while (calls < 3 && (await n(e, "select count(*) from durabo.flow_counts where queue = 'f'")) === 2000) {
        await call(db, iso);
        calls++;
      }
      expect(await n(e, "select count(*) from durabo.flow_counts where queue = 'f'"), `calls ${calls}`).toBe(1999);
      await locker.query('rollback');
      for (let i = 0; i < 10 && (await n(e, "select count(*) from durabo.flow_counts where queue = 'f'")) > 1; i++) await call(db, iso);
      expect(await n(e, "select count(*) from durabo.flow_counts where queue = 'f'")).toBe(1);
      expect(await n(e, "select sum(n) from durabo.flow_counts where queue = 'f'")).toBe(2000);
    });

    test(`public: 600 queues establishing a count, the oldest 500 rows locked by another transaction, ${iso}: each statement reads at most one row, and the passes behind them progress within 7 calls`, { timeout: 300_000 }, async ({ db }) => {
      const e = await Engine.open(db);
      await e.query("set lock_timeout = '5s'; set statement_timeout = '120s'");
      await e.query("select durabo_v1.put_queue('e' || g, '{\"max_outstanding\": 10}') from generate_series(1, 600) as g");
      expect(await n(e, 'select count(*) from durabo.flow_establish')).toBe(600);
      await e.query('analyze durabo.flow_establish');
      const locker = await lockPrefix(db, 'flow_establish', 'started_at, queue', 100);
      guard(await reads(e, 'flow_establish'), 100);
      let calls = 0;
      while (calls < 7 && (await n(e, 'select count(*) from durabo.flow_establish')) === 600) {
        await call(db, iso);
        calls++;
      }
      expect(await n(e, 'select count(*) from durabo.flow_establish'), `calls ${calls}`).toBeLessThan(600);
      await locker.query('rollback');
      for (let i = 0; i < 200 && (await n(e, 'select count(*) from durabo.flow_establish')) > 0; i++) await call(db, iso);
      expect(await n(e, 'select count(*) from durabo.flow_establish')).toBe(0);
    });
  }
});
