// Rule (g) for the message log's reads (agents.md 2.2 and 2.9): log_tail, log_head and log_entries
// reach a log through its primary key, never a scan or a sort of the table, under statistics taken
// before the table grew and after, with custom and generic plans; and their buffers depend on the
// window they return, not on the log's length. The Done-when's shape: 500 entries of 20 KB.

import type pg from 'pg';

import { expect, test } from '../../fixtures/index.ts';
import { callBuffers, lit, planProblems, statementPlans } from '../claims/helpers.ts';
import { Engine } from '../engine/helpers.ts';

/** Inserts n entries of about `bytes` bytes of incompressible-ish text into a task's log. */
async function grow(s: pg.Client, taskId: string, log: string, n: number, bytes: number): Promise<void> {
  const chunks = Math.ceil(bytes / 32);
  await s.query('insert into ripresa.logs (task_id, log) values ($1, $2) on conflict do nothing', [taskId, log]);
  await s.query(
    `insert into ripresa.log_entries (task_id, log, position, run, seq, value, created_at)
     select $1, $2, g, 1, 0,
            jsonb_build_object('role', 'user', 'text', (select string_agg(md5(g::text || ':' || k::text), '') from generate_series(1, $4) as k)),
            now()
     from generate_series(0, $3 - 1) as g`,
    [taskId, log, n, chunks],
  );
}

const SUM = (call: string) => `select count(*) as n, sum(octet_length(value::text)) as bytes from ${call}`;

test.describe("the log's reads under rule (g)", () => {
  test('log_tail, log_head and log_entries are primary-key probes and ranges, with buffers bounded by the window, under stale and fresh statistics', { timeout: 120_000 }, async ({ db }) => {
    const e = await Engine.open(db);
    const s = await db.session();
    const big = await e.enqueue('q', 'job', {});
    const small = await e.enqueue('q', 'job', {});
    const others: string[] = [];
    for (let i = 0; i < 20; i++) others.push(await e.enqueue('q', 'job', {}));
    // Statistics taken while the table is empty, then frozen: the stale case.
    await s.query('alter table ripresa.log_entries set (autovacuum_enabled = off)');
    await s.query('analyze ripresa.log_entries');
    await grow(s, big, 'chat', 500, 20_000);
    await grow(s, small, 'chat', 50, 20_000);
    for (const id of others) await grow(s, id, 'chat', 1000, 64);

    const calls = {
      tail: (id: string) => `ripresa_v1.log_tail(${lit(id)}, 'chat', 40)`,
      entries: (id: string) => `ripresa_v1.log_entries(${lit(id)}, 'chat', 9, 40)`,
      head: (id: string) => `(select ripresa_v1.log_head(${lit(id)}, 'chat') as value) as h`,
    };
    const check = async (label: string): Promise<Record<string, number>> => {
      const p = await db.session();
      const buffers: Record<string, number> = {};
      for (const [name, call] of Object.entries(calls)) {
        // The first calls plan per call; after five, plpgsql may keep a generic plan: both are checked.
        for (let round = 0; round < 7; round++) {
          const plans = await statementPlans(p, SUM(call(big)));
          expect(planProblems(plans), `${label} ${name} round ${round}`).toEqual([]);
          const scans = plans.flatMap((pl) => JSON.stringify(pl.plan).match(/"Index Name":"[a-z_]+"/g) ?? []);
          if (round === 0 || round === 6) expect(scans.filter((x) => x.includes('log_entries')).length, `${label} ${name}`).toBeGreaterThan(0);
        }
        const onBig = await callBuffers(p, SUM(call(big)));
        const onSmall = await callBuffers(p, SUM(call(small)));
        buffers[`${name}:500`] = onBig;
        buffers[`${name}:50`] = onSmall;
        // Independent of the log's length: a log ten times longer costs at most a few index pages more.
        expect(onBig - onSmall, `${label} ${name}: ${onBig} vs ${onSmall}`).toBeLessThanOrEqual(4);
      }
      const rows = await p.query<{ n: string; bytes: string }>(SUM(calls.tail(big)));
      expect(Number(rows.rows[0]!.n)).toBe(40);
      expect(Number(rows.rows[0]!.bytes)).toBeGreaterThan(40 * 20_000);
      return buffers;
    };
    const stale = await check('stale');
    await s.query('analyze ripresa.log_entries');
    const fresh = await check('fresh');

    for (const b of [stale, fresh]) {
      // A window of 40 entries of 20 KB: their TOAST pages and a few index pages (234 measured).
      expect(b['tail:500'], JSON.stringify(b)).toBeLessThanOrEqual(300);
      expect(b['entries:500'], JSON.stringify(b)).toBeLessThanOrEqual(300);
      expect(b['head:500'], JSON.stringify(b)).toBeLessThanOrEqual(8);
    }
  });
});
