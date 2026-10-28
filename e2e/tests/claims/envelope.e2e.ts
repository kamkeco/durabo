// Hot-path review, F6: the MVCC and vacuum envelope of the constant-cost claim (contract section 7).
// The constant holds on a vacuumed ready structure; dead index entries, and entries an old snapshot
// can still see, cost in proportion until vacuum removes them. These tests document that envelope
// and check the aggressive per-table autovacuum settings that keep it small.

import { expect, test } from '../../fixtures/index.ts';
import { callBuffers, claimSql, growBacklog, HEAVY, lit, record, T0 } from './helpers.ts';

const CAPS = [{ task: 'job', version: 1 }];
// 1M deleted rows with RIPRESA_E2E_HEAVY=1 (the review's shape); 10k by default.
const ROWS = HEAVY ? 1_000_000 : 10_000;
const READY = { queue: 'q', state: 'ready' as const, version: 1, runAt: `${lit(T0)}::timestamptz - interval '1 hour'` };

test.describe('the vacuum envelope', () => {
  test('tasks and leases are vacuumed after a small number of dead rows, not 20% of the table', async ({ db }) => {
    const rows = await db.query<{ relname: string; reloptions: string[] }>(
      `select c.relname, c.reloptions from pg_class as c join pg_namespace as n on n.oid = c.relnamespace
       where n.nspname = 'ripresa' and c.relname in ('tasks', 'leases') order by c.relname`,
    );
    const autovacuum = (options: string[]) => options.filter((o) => o.startsWith('autovacuum_')).sort();
    expect(rows.map((r) => [r.relname, autovacuum(r.reloptions)])).toEqual([
      ['leases', ['autovacuum_analyze_scale_factor=0', 'autovacuum_analyze_threshold=500', 'autovacuum_vacuum_scale_factor=0', 'autovacuum_vacuum_threshold=500']],
      [
        'tasks',
        [
          'autovacuum_analyze_scale_factor=0.02',
          'autovacuum_analyze_threshold=1000',
          'autovacuum_vacuum_insert_scale_factor=0.01',
          'autovacuum_vacuum_insert_threshold=1000',
          'autovacuum_vacuum_scale_factor=0.01',
          'autovacuum_vacuum_threshold=1000',
        ],
      ],
    ]);
  });

  test(`a claim over ${ROWS.toLocaleString('en')} dead ready rows costs in proportion until vacuum, then a constant; a pinned snapshot keeps the cost`, { timeout: HEAVY ? 900_000 : 120_000 }, async ({
    db,
  }) => {
    const s = await db.session();
    await s.query(`set ripresa.fake_now = ${lit(T0)}`);
    await s.query("select ripresa_v1.put_queue('q', '{}')");
    // Autovacuum stays out of the measurement.
    await s.query('alter table ripresa.tasks set (autovacuum_enabled = off)');
    const claim = claimSql('q', CAPS, 1);
    const build = async (series: number) => {
      await growBacklog(s, { ...READY, series }, 0, ROWS);
      await s.query('vacuum analyze ripresa.tasks');
    };
    // Dead rows at the head of the routing key, ten live ones behind them.
    const kill = async (series: number) => {
      await s.query(`delete from ripresa.tasks where queue = 'q' and id::text like ${lit(`00000000-0000-7000-${series.toString(16).padStart(4, '0')}-%`)}`);
      await growBacklog(s, { ...READY, series: series + 100, runAt: `${lit(T0)}::timestamptz` }, 0, 10);
    };
    // The vacuumed baseline: ten ready rows, measured once the session has planned the claim.
    await growBacklog(s, { ...READY, series: 900, runAt: `${lit(T0)}::timestamptz` }, 0, 10);
    await s.query('vacuum analyze ripresa.tasks');
    await callBuffers(s, claim);
    const baseline = await callBuffers(s, claim);
    await s.query("delete from ripresa.tasks where queue = 'q'");
    await s.query('vacuum ripresa.tasks');

    // Deleted, before vacuum: the probe steps over the dead entries.
    await build(1);
    await kill(1);
    const dead = await callBuffers(s, claim);
    // After vacuum: back to the constant. Another test's transaction can hold back the horizon
    // for a moment, so vacuum is retried until the dead entries are gone.
    let vacuumed = Number.POSITIVE_INFINITY;
    for (let i = 0; i < 20 && vacuumed > baseline + 10; i++) {
      await s.query('vacuum ripresa.tasks');
      vacuumed = Math.min(vacuumed, await callBuffers(s, claim));
      if (vacuumed > baseline + 10) await new Promise((r) => setTimeout(r, 250));
    }

    // A snapshot older than the deletion: vacuum can't remove what it can still see.
    await s.query("delete from ripresa.tasks where queue = 'q'");
    await s.query('vacuum ripresa.tasks');
    await build(2);
    const pinner = await db.session();
    await pinner.query('begin isolation level repeatable read');
    await pinner.query('select count(*) from ripresa.tasks');
    await kill(2);
    await s.query('vacuum ripresa.tasks');
    const pinned = await callBuffers(s, claim);
    await pinner.query('rollback');
    let released = Number.POSITIVE_INFINITY;
    for (let i = 0; i < 20 && released > baseline + 10; i++) {
      await s.query('vacuum ripresa.tasks');
      released = Math.min(released, await callBuffers(s, claim));
      if (released > baseline + 10) await new Promise((r) => setTimeout(r, 250));
    }

    record({ test: 'claim envelope', dead_rows: ROWS, baseline, dead, vacuumed, pinned, released });
    expect(dead).toBeGreaterThan(baseline + ROWS / 500);
    expect(vacuumed).toBeLessThanOrEqual(baseline + 10);
    expect(pinned).toBeGreaterThan(baseline + ROWS / 500);
    expect(released).toBeLessThanOrEqual(baseline + 10);
  });
});
