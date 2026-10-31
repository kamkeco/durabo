// Hot-path review, F6: the MVCC and vacuum envelope of the constant-cost claim (contract section 7).
// The constant holds on a vacuumed ready structure; dead index entries, and entries an old snapshot
// can still see, cost in proportion until vacuum removes them. These tests document that envelope
// and check the aggressive per-table autovacuum settings that keep it small. On the vacuumed
// structure the constant is checked against the live backlog behind the head too, and that check
// is shown to catch a claim that walks the ready index from its start.
//
// A vacuum or analyze that changes ripresa.tasks's pg_class row makes each session's next claim
// rebuild the relcache entries and replan its statements once: about 70 buffers, whatever the
// backlog. So every claim measured here comes right after a claim on another queue (warmClaim),
// which pays that and never reaches q's entries, and every vacuum round invalidates the entry.
// Measured cold, the claim after vacuum read 105 buffers whenever the vacuum had changed pg_class:
// on a truncated table, which vacuum scans in part and re-estimates, every vacuum did.

import { expect, test } from '../../fixtures/index.ts';
import { backlogId, callBuffers, claimSql, growBacklog, HEAVY, HEAVY_I5, lit, record, rolledBack, T0, vacuumTasks, warmClaim } from './helpers.ts';

const CAPS = [{ task: 'job', version: 1 }];
// 1M deleted rows with RIPRESA_E2E_HEAVY=1 (the review's shape); 10k by default.
const ROWS = HEAVY ? 1_000_000 : 10_000;
const READY = { queue: 'q', state: 'ready' as const, version: 1, runAt: `${lit(T0)}::timestamptz - interval '1 hour'` };
// Live ready tasks behind the head: 10k and 1M with RIPRESA_E2E_HEAVY=1, 1k and 10k by default.
const BEHIND = HEAVY ? [10_000, 1_000_000] : [1_000, 10_000];
// How much more a claim may touch with the larger backlog behind its head: a B-tree level more on
// each of its index descents (measured: 0 from 1k to 10k, 6 from 10k to 1M). The walking claim
// touched 74 more from 1k to 10k, and 8,188 more from 10k to 1M.
const MAX_GROWTH = 12;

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
    // Autovacuum stays out of the measurement.
    await s.query('alter table ripresa.tasks set (autovacuum_enabled = off)');
    const claim = claimSql('q', CAPS, 1);
    const warm = await warmClaim(s, 950);
    const measure = async () => {
      await warm();
      return callBuffers(s, claim);
    };
    const vacuum = () => vacuumTasks(s);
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

  test(`after vacuum a claim costs the same with ${BEHIND.map((n) => n.toLocaleString('en')).join(' and ')} ready tasks behind its head, and a claim that walks the ready index from its start fails that check`, { timeout: HEAVY ? 900_000 : 120_000 }, async ({
    db,
    invariants,
  }) => {
    if (HEAVY) invariants.optOut(HEAVY_I5, ['I5']);
    const s = await db.session();
    await s.query(`set ripresa.fake_now = ${lit(T0)}`);
    await s.query("select ripresa_v1.put_queue('q', '{}')");
    await s.query('alter table ripresa.tasks set (autovacuum_enabled = off)');
    // The mutant: the claim itself, with its queue condition hidden from the index, so its probe
    // for the head starts at the start of the ready index and reads all of it.
    const [source] = await rolledBack<{ def: string }>(s, "select pg_get_functiondef('ripresa_v1.claim'::regproc) as def");
    const mutant = (source?.def ?? '').replace('ripresa_v1.claim(', 'public.claim_walk(').replaceAll('t.queue = p_queue', "t.queue || '' = p_queue");
    expect({ renamed: mutant.includes('public.claim_walk('), mutated: mutant.includes("t.queue || '' = p_queue") }).toEqual({
      renamed: true,
      mutated: true,
    });
    await s.query(mutant);
    const claims = { claim: claimSql('q', CAPS, 1), walk: claimSql('q', CAPS, 1).replace('ripresa_v1.claim(', 'public.claim_walk(') };
    const warm = await warmClaim(s, 950);
    // A measured claim follows a warm claim, and a call of its own that plans its statements.
    const measure = async (sql: string) => {
      await warm();
      await rolledBack(s, sql);
      return callBuffers(s, sql);
    };

    // The head: ten ready tasks. Behind them, a backlog grown to each size, then vacuumed.
    await growBacklog(s, { ...READY, series: 1, runAt: `${lit(T0)}::timestamptz` }, 0, 10);
    const behind = { ...READY, series: 2, runAt: `${lit(T0)}::timestamptz + interval '1 second' + g * interval '1 ms'` };
    const cost: { behind: number; claim: number; walk: number }[] = [];
    let size = 0;
    for (const n of BEHIND) {
      await growBacklog(s, behind, size, n);
      size = n;
      await s.query('vacuum analyze ripresa.tasks');
      await vacuumTasks(s);
      const [head] = await rolledBack<{ task_id: string }>(s, claims.claim);
      const [walked] = await rolledBack<{ task_id: string }>(s, claims.walk);
      // Both claim the head.
      expect({ n, claim: head?.task_id, walk: walked?.task_id }).toEqual({ n, claim: backlogId(1, 1), walk: backlogId(1, 1) });
      cost.push({ behind: n, claim: await measure(claims.claim), walk: await measure(claims.walk) });
    }

    record({ test: 'claim envelope behind the head', cost });
    const [small, large] = cost as [(typeof cost)[number], (typeof cost)[number]];
    expect(large.claim - small.claim).toBeLessThanOrEqual(MAX_GROWTH);
    expect(large.walk - small.walk).toBeGreaterThan(MAX_GROWTH);
  });
});
