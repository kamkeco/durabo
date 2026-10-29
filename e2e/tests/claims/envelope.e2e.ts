// Hot-path review, F6: the MVCC and vacuum envelope of the constant-cost claim (contract section 7).
// The constant holds on a vacuumed ready structure; dead index entries, and entries an old snapshot
// can still see, cost in proportion until vacuum removes them. These tests document that envelope
// and check the aggressive per-table autovacuum settings that keep it small.
//
// A vacuum or analyze that changes ripresa.tasks's pg_class row makes each session's next claim
// rebuild the relcache entries and replan its statements once: about 70 buffers, whatever the
// backlog. So every claim measured here comes right after a claim on another queue, which pays
// that and never reaches q's entries, and every vacuum round invalidates the entry outright.
// Measured cold, the claim after vacuum read 105 buffers whenever the vacuum had changed pg_class:
// on a truncated table, which vacuum scans in part and re-estimates, every vacuum did.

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
      ['leases', ['autovacuum_vacuum_scale_factor=0', 'autovacuum_vacuum_threshold=500']],
      [
        'tasks',
        [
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
    await s.query("select ripresa_v1.put_queue('warm', '{}')");
    // Autovacuum stays out of the measurement.
    await s.query('alter table ripresa.tasks set (autovacuum_enabled = off)');
    const claim = claimSql('q', CAPS, 1);
    // One ready task in queue warm, whose claim plans every statement of the claim's path.
    await growBacklog(s, { ...READY, queue: 'warm', series: 950 }, 0, 1);
    const warm = claimSql('warm', CAPS, 1);
    const measure = async () => {
      await callBuffers(s, warm);
      return callBuffers(s, claim);
    };
    // A vacuum round, ending with what a vacuum that changes pg_class does to every session.
    const vacuum = async () => {
      await s.query('vacuum ripresa.tasks');
      await s.query('alter table ripresa.tasks set (autovacuum_enabled = off)');
    };
    const build = async (series: number) => {
      await growBacklog(s, { ...READY, series }, 0, ROWS);
      await s.query('vacuum analyze ripresa.tasks');
    };
    // Dead rows at the head of the routing key, ten live ones behind them.
    const kill = async (series: number) => {
      await s.query(`delete from ripresa.tasks where queue = 'q' and id::text like ${lit(`00000000-0000-7000-${series.toString(16).padStart(4, '0')}-%`)}`);
      await growBacklog(s, { ...READY, series: series + 100, runAt: `${lit(T0)}::timestamptz` }, 0, 10);
    };
    // The vacuumed baseline: ten ready rows.
    await growBacklog(s, { ...READY, series: 900, runAt: `${lit(T0)}::timestamptz` }, 0, 10);
    await s.query('vacuum analyze ripresa.tasks');
    const baseline = await measure();
    await s.query("delete from ripresa.tasks where queue = 'q'");
    await s.query('vacuum ripresa.tasks');

    // Deleted, before vacuum: the probe steps over the dead entries.
    await build(1);
    await kill(1);
    const dead = await measure();
    // After vacuum: back to the constant. Another test's transaction can hold back the horizon
    // for a moment, so vacuum is retried until the dead entries are gone.
    let vacuumed = Number.POSITIVE_INFINITY;
    for (let i = 0; i < 20 && vacuumed > baseline + 10; i++) {
      await vacuum();
      vacuumed = Math.min(vacuumed, await measure());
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
    await vacuum();
    const pinned = await measure();
    await pinner.query('rollback');
    let released = Number.POSITIVE_INFINITY;
    for (let i = 0; i < 20 && released > baseline + 10; i++) {
      await vacuum();
      released = Math.min(released, await measure());
      if (released > baseline + 10) await new Promise((r) => setTimeout(r, 250));
    }

    record({ test: 'claim envelope', dead_rows: ROWS, baseline, dead, vacuumed, pinned, released });
    expect(dead).toBeGreaterThan(baseline + ROWS / 500);
    expect(vacuumed).toBeLessThanOrEqual(baseline + 10);
    expect(pinned).toBeGreaterThan(baseline + ROWS / 500);
    expect(released).toBeLessThanOrEqual(baseline + 10);
  });
});
