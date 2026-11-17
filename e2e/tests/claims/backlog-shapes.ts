// E04: a claim costs the same whatever waits behind it. The backlog shapes of
// research/pgtask/p1_claims.py, each grown to 0, 1k and 10k rows (and 1M with
// RIPRESA_E2E_HEAVY=1) once with generate_series inserts and measured at each size: claims of 1 and
// of 10 return the right tasks, no statement they run scans a table, sorts what it read or
// compiles, the buffers they touch stay within a small constant, and they grow by at most one
// B-tree level from one nonzero size to the next (1k to 10k by default). p50s are recorded
// (e2e/.e2e/hot-path.jsonl), never asserted: latency targets are certified on E16's reference
// environment. Three files run the shapes, so no file runs long: backlogs-*.e2e.ts.

import { expect, test } from '../../fixtures/index.ts';
import {
  type Backlog,
  backlogId,
  claimSql,
  growBacklog,
  HEAVY,
  lit,
  p50,
  planProblems,
  record,
  rolledBack,
  statementPlans,
  steadyBuffers,
  T0,
} from './helpers.ts';

// 1M only with RIPRESA_E2E_HEAVY=1. By default 0, 1k and 10k: the growth check compares the nonzero
// sizes, so 1k against 10k, across which the index gains a level, all a backlog-dependent cost
// needs to show.
const SIZES = HEAVY ? [0, 1_000, 10_000, 1_000_000] : [0, 1_000, 10_000];
const CAPS = [{ task: 'job', version: 2 }];
const at = (offset: string): string => `${lit(T0)}::timestamptz ${offset}`;

// Buffers a claim may touch at any size (measured: 34-47 for one task, 324-454 for ten), and how
// much more at 1M than at 10k: one more B-tree level on each of a claimed task's index descents
// (measured: at most 8 and 59).
export const MAX_BUFFERS = { 1: 80, 10: 600 } as const;
export const MAX_GROWTH = { 1: 12, 10: 100 } as const;

interface Shape {
  name: string;
  backlog: Omit<Backlog, 'queue' | 'series'>;
  /** Whether 10 due tasks the worker runs are enqueued besides the backlog. */
  due10: boolean;
}

const SHAPES: Shape[] = [
  {
    name: 'due',
    backlog: { state: 'ready', version: 2, runAt: at("- interval '1 day' + g * interval '1 ms'") },
    due10: false,
  },
  { name: 'due tomorrow', backlog: { state: 'scheduled', version: 2, runAt: at("+ interval '1 day'") }, due10: true },
  {
    name: 'due tomorrow at a higher priority',
    backlog: { state: 'scheduled', version: 2, priority: 10, runAt: at("+ interval '1 day'") },
    due10: true,
  },
  {
    name: 'of a version no worker serves',
    backlog: { state: 'ready', version: 1, runAt: at("- interval '60 seconds'") },
    due10: true,
  },
  {
    name: 'of a version no worker serves, older than any starvation window',
    backlog: { state: 'ready', version: 1, runAt: at("- interval '1 hour'") },
    due10: true,
  },
  { name: 'of finished history', backlog: { state: 'succeeded', version: 2, runAt: at("- interval '2 hours'") }, due10: true },
  { name: 'waiting', backlog: { state: 'waiting', version: 2, runAt: at("- interval '1 hour'") }, due10: true },
];

/**
 * The catalog invariants a backlog grown with generate_series inserts breaks on purpose, opted out of
 * at teardown: its finished tasks have no attempts behind them, its waiting ones no wait.
 */
const CATALOG_OPT_OUTS: Readonly<Record<string, readonly string[]>> = { 'of finished history': ['I5'], waiting: ['I3'] };

/** Defines one test per named shape. */
export function backlogTests(names: readonly string[]): void {
  for (const shape of SHAPES.filter((s) => names.includes(s.name))) {
    const sizes = HEAVY ? '0, 1k, 10k and 1M' : '0, 1k and 10k';
    test(`a claim costs the same over ${sizes} tasks ${shape.name}`, { timeout: HEAVY ? 600_000 : 120_000 }, async ({ db, invariants }) => {
      const out = CATALOG_OPT_OUTS[shape.name];
      if (out !== undefined) invariants.optOut('grows its backlog with generate_series inserts, without the attempts or waits the engine would write', out);
      const s = await db.session();
      const fault = await db.session();
      await s.query(`set ripresa.fake_now = ${lit(T0)}`);
      await s.query("select ripresa_v1.put_queue('cp', '{}')");
      let due10: string[] = [];
      if (shape.due10) {
        const { rows } = await s.query<{ task_id: string }>(`
          select task_id from ripresa_v1.enqueue_many((
            select jsonb_agg(jsonb_build_object('queue', 'cp', 'task', 'job', 'payload', i,
                                                'options', jsonb_build_object('handler_version', 2)))
            from generate_series(1, 10) as i))`);
        // Same rank and run_at: claim order is id order.
        due10 = rows.map((r) => r.task_id).sort();
      }
      const backlog: Backlog = { ...shape.backlog, queue: 'cp', series: 1 };
      const measured: { size: number; buffers1: number; buffers10: number }[] = [];
      let size = 0;
      for (const target of SIZES) {
        await growBacklog(s, backlog, size, target);
        size = target;
        await s.query('vacuum analyze ripresa.tasks');

        const expected = shape.due10
          ? due10
          : Array.from({ length: Math.min(10, size) }, (_, i) => backlogId(backlog.series, i + 1));
        const one = claimSql('cp', CAPS, 1);
        const ten = claimSql('cp', CAPS, 10);
        // Warm up: the first call in a session plans every statement.
        await rolledBack(s, one);
        await rolledBack(s, ten);

        const got1 = await rolledBack<{ task_id: string }>(s, one);
        const got10 = await rolledBack<{ task_id: string }>(s, ten);
        expect({ size, ids: got1.map((r) => r.task_id) }).toEqual({ size, ids: expected.slice(0, 1) });
        expect({ size, ids: got10.map((r) => r.task_id) }).toEqual({ size, ids: expected });

        const plans = [...(await statementPlans(s, one)), ...(await statementPlans(s, ten))];
        expect(plans.length).toBeGreaterThan(0);
        expect({ size, problems: planProblems(plans) }).toEqual({ size, problems: [] });

        // A plan invalidation just before the measurement, as autovacuum's analyze of the table
        // brings at any moment (FT, item 3: a claim of 1 read 406 buffers on 15, its replanning):
        // the bound is on the claim's steady cost, which a replanning's one-off reads don't change.
        await fault.query('analyze ripresa.tasks');
        const buffers1 = await steadyBuffers(s, one);
        const buffers10 = await steadyBuffers(s, ten);
        measured.push({ size, buffers1, buffers10 });
        record({
          test: 'claim',
          shape: shape.name,
          size,
          claim1: { buffers: buffers1, p50_ms: await p50(s, one) },
          claim10: { buffers: buffers10, p50_ms: await p50(s, ten) },
        });
      }

      for (const m of measured) {
        expect(m.buffers1).toBeLessThanOrEqual(MAX_BUFFERS[1]);
        expect(m.buffers10).toBeLessThanOrEqual(MAX_BUFFERS[10]);
      }
      // From one size to the next, at most one more B-tree level.
      for (let i = 1; i < measured.length; i++) {
        const [small, big] = [measured[i - 1], measured[i]];
        if (small === undefined || big === undefined || small.size === 0) continue;
        expect(big.buffers1 - small.buffers1).toBeLessThanOrEqual(MAX_GROWTH[1]);
        expect(big.buffers10 - small.buffers10).toBeLessThanOrEqual(MAX_GROWTH[10]);
      }
    });
  }
}
