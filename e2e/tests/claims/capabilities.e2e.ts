// E04: a claim's cost follows its capabilities, not the backlog. A worker with 50 capabilities
// pays about what a worker with one does when one routing key has work, and a worker whose 50
// routing keys all have work still takes them in one claim order.

import type pg from 'pg';

import { expect, test } from '../../fixtures/index.ts';
import {
  type Backlog,
  backlogId,
  callBuffers,
  claimSql,
  growBacklog,
  HEAVY,
  lit,
  p50,
  planProblems,
  record,
  rolledBack,
  statementPlans,
  T0,
  vacuumTasks,
  warmClaim,
} from './helpers.ts';

const ONE = [{ task: 'job', version: 2 }];
// 49 capabilities with nothing ready, on both sides of (job, 2) in index order, and (job, 2).
const FIFTY = [
  ...Array.from({ length: 16 }, (_, i) => ({ task: `aaa-${i}`, version: 1 })),
  ...Array.from({ length: 16 }, (_, i) => ({ task: 'job', version: 3 + i })),
  ...Array.from({ length: 17 }, (_, i) => ({ task: `zzz-${i}`, version: 1 })),
  { task: 'job', version: 2 },
];

/**
 * What a measured claim reads stops depending on timing: autovacuum stays out, and commits flush at
 * once, so a vacuum can mark the backlog's pages all-visible right after it is written (with
 * synchronous_commit off, as on the test servers, it can't until the WAL writer has flushed the
 * commits, and a probe visits the heap page of each head whose page isn't all-visible).
 */
async function settle(s: pg.Client): Promise<void> {
  await s.query('alter table ripresa.tasks set (autovacuum_enabled = off)');
  await s.query('set synchronous_commit = on');
}

test.describe('capabilities', () => {
  test('a worker with 50 capabilities claims at about the buffer cost of a worker with 1', { timeout: 300_000 }, async ({
    db,
  }) => {
    const s = await db.session();
    await s.query(`set ripresa.fake_now = ${lit(T0)}`);
    await s.query("select ripresa_v1.put_queue('cp', '{}')");
    await settle(s);
    const warm = await warmClaim(s, 950);
    const at = `${lit(T0)}::timestamptz - interval '1 hour' + g * interval '1 ms'`;
    const served: Backlog = { queue: 'cp', series: 1, state: 'ready', version: 2, runAt: at };
    // Routing keys nobody serves sit between the served ones in the index.
    const unserved: Backlog[] = [
      { queue: 'cp', series: 2, state: 'ready', version: 1, runAt: at },
      { queue: 'cp', series: 3, state: 'ready', version: 99, runAt: at },
      { queue: 'cp', series: 4, state: 'ready', version: 1, runAt: at, task: 'mmm' },
    ];
    // 100k a routing key with RIPRESA_E2E_HEAVY=1, 10k by default.
    const rows = HEAVY ? 100_000 : 10_000;
    await growBacklog(s, served, 0, rows);
    for (const b of unserved) await growBacklog(s, b, 0, rows);
    await s.query('vacuum analyze ripresa.tasks');

    const expected = Array.from({ length: 10 }, (_, i) => backlogId(1, i + 1));
    const variants = (['1 capability', '50 capabilities'] as const).flatMap((name) =>
      [1, 10].map((limit) => ({ name, limit, sql: claimSql('cp', name === '1 capability' ? ONE : FIFTY, limit) })),
    );
    const cost: Record<string, Record<string, number>> = {};
    for (const v of variants) {
      await rolledBack(s, v.sql);
      const got = await rolledBack<{ task_id: string }>(s, v.sql);
      expect({ v: v.name, ids: got.map((r) => r.task_id) }).toEqual({ v: v.name, ids: expected.slice(0, v.limit) });
      expect({ v: v.name, problems: planProblems(await statementPlans(s, v.sql)) }).toEqual({ v: v.name, problems: [] });
      // Rolled-back claims leave dead row versions behind: clear them so each variant starts alike,
      // then let a claim on another queue replan what the vacuum invalidated.
      await vacuumTasks(s);
      await warm();
      cost[`${v.name}, claim of ${v.limit}`] = { buffers: await callBuffers(s, v.sql) };
    }
    for (const v of variants) {
      const entry = cost[`${v.name}, claim of ${v.limit}`] as Record<string, number>;
      entry.p50_ms = await p50(s, v.sql);
    }
    record({ test: 'capabilities', backlog: `${rows} served, ${3 * rows} unserved`, cost });
    for (const limit of [1, 10]) {
      const one = cost[`1 capability, claim of ${limit}`]?.buffers ?? 0;
      const fifty = cost[`50 capabilities, claim of ${limit}`]?.buffers ?? Infinity;
      // The 50-capability walk adds a probe or two, not one per capability.
      expect(fifty - one).toBeLessThanOrEqual(20);
    }
  });

  test('a worker whose 50 routing keys all have work takes them in one claim order', { timeout: 120_000 }, async ({ db }) => {
    const s = await db.session();
    await s.query(`set ripresa.fake_now = ${lit(T0)}`);
    await s.query("select ripresa_v1.put_queue('cp', '{}')");
    await settle(s);
    const warm = await warmClaim(s, 950);
    const caps = Array.from({ length: 50 }, (_, i) => ({ task: `t${String(i).padStart(2, '0')}`, version: 1 }));
    // Interleaved ready times and priorities across the 50 routing keys.
    for (const [i, cap] of caps.entries()) {
      await growBacklog(
        s,
        {
          queue: 'cp',
          series: 100 + i,
          state: 'ready',
          version: 1,
          task: cap.task,
          priority: i % 3,
          runAt: `${lit(T0)}::timestamptz - interval '1 hour' + (g * 50 + ${i}) * interval '1 ms'`,
        },
        0,
        200,
      );
    }
    await s.query('vacuum analyze ripresa.tasks');
    const order = await s.query<{ id: string }>(`
      select id from ripresa.tasks where state = 'ready' and queue = 'cp' order by claim_rank, run_at, id limit 25`);
    const sql = claimSql('cp', caps, 25);
    await rolledBack(s, sql);
    const got = await rolledBack<{ task_id: string }>(s, sql);
    expect(got.map((r) => r.task_id)).toEqual(order.rows.map((r) => r.id));
    expect(planProblems(await statementPlans(s, sql))).toEqual([]);
    // The rolled-back claims leave dead versions behind, and pages that aren't all-visible: the
    // costs are measured on a vacuumed structure, each after a claim that replanned.
    await vacuumTasks(s);
    await warm();
    const fiftyBusy = await callBuffers(s, claimSql('cp', caps, 1));
    await warm();
    const oneBusy = await callBuffers(s, claimSql('cp', caps.slice(0, 1), 1));
    record({ test: 'capabilities', backlog: '50 busy routing keys x 200', claim1: { fiftyBusy, oneBusy } });
    // Every busy routing key costs one probe, so the cost grows with capabilities, not with the
    // backlog: 49 probes more than the one-key claim, each an index-only probe of tasks_ready that
    // reads at most 4 buffers: its descent, the root and one leaf (10,000 entries are about 86
    // leaves under one root), the visibility-map page, and the head's heap page when that page
    // isn't all-visible. Measured: 149 on 15, 17 and 18 alike, with the same plan on each.
    expect(fiftyBusy - oneBusy).toBeLessThanOrEqual((caps.length - 1) * 4);
  });
});
