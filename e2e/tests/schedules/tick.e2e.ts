// The schedules job inside E05's tick (contract section 8): it reports when it next falls due, also
// when another caller's lock makes it skip, and tick folds that into next_due_at and due_in_ms; under
// the one budget of 48 scopes, with promote taking its whole share every tick, it still parks one
// poisoned schedule per call on its minimum share, then fires the healthy ones.

import type pg from 'pg';

import { expect, test } from '../../fixtures/index.ts';
import type { TestDb } from '../../fixtures/index.ts';
import { growBacklog, HEAVY } from '../claims/helpers.ts';
import { Scheduler, T0 } from './helpers.ts';

const at = (ms: number) => new Date(Date.parse(T0) + ms);
const iso = (ms: number) => at(ms).toISOString().replace('Z', '000Z');

type TickReport = Record<string, unknown> & { due_in_ms: number | null; skipped: string[] };

async function tick(s: Scheduler): Promise<{ next_due_at: Date | null; report: TickReport }> {
  const { next_due_at, report } = await s.e.tick(60_000);
  return { next_due_at, report: report as unknown as TickReport };
}

test.describe('the schedules job in tick', () => {
  test('skipped while another caller holds its lock, it reports when it falls due, and tick folds it', async ({ db }) => {
    const s = await Scheduler.open(db, T0);
    await s.put('soon', { every_ms: 60_000, anchor: iso(30_000), queue: 'q', task: 'job' });
    const holder = await db.session();
    await holder.query('select pg_advisory_lock(1380536402, 50)');

    const first = await tick(s);
    expect(first.report.schedules).toEqual({ skipped: true, next_due_at: iso(30_000) });
    expect(first.report.skipped).toEqual(['schedules']);
    expect(first.next_due_at).toEqual(at(30_000));
    expect(first.report.due_in_ms).toBe(30_000);
    // Overdue while the lock is still held: due now, not forgotten.
    await s.advance(32_000);
    const overdue = await tick(s);
    expect(overdue.report.schedules).toEqual({ skipped: true, next_due_at: iso(30_000) });
    expect(overdue.next_due_at).toEqual(at(32_000));
    expect(overdue.report.due_in_ms).toBe(0);

    await holder.query('select pg_advisory_unlock(1380536402, 50)');
    const { report } = await s.tick();
    expect(report).toMatchObject({ fired: 1, next_due_at: iso(90_000) });
  });

  test("tick's next_due_at and due_in_ms include a schedule's next fire, a parking's end, and now for a schedule another transaction holds", async ({
    db,
  }) => {
    const s = await Scheduler.open(db, T0);
    await s.put('later', { every_ms: 3_600_000, anchor: iso(45_000), queue: 'q', task: 'job' });
    const idle = await tick(s);
    expect([idle.next_due_at, idle.report.due_in_ms]).toEqual([at(45_000), 45_000]);

    // A schedule whose row can't be written is parked for a second: due when its parking ends.
    await s.put('cursed', { every_ms: 1000, queue: 'q', task: 'job' });
    await s.e.query(`
      create function public.curse() returns trigger language plpgsql as $$
      begin
        if new.name = 'cursed' then
          raise exception 'cursed row';
        end if;
        return new;
      end $$`);
    await s.e.query('create trigger curse before update on ripresa.schedules for each row execute function public.curse()');
    await s.advance(1000);
    const parked = await tick(s);
    expect(parked.report.schedules).toMatchObject({ parked: 1, deferred: 1, next_due_at: iso(2000) });
    expect([parked.next_due_at, parked.report.due_in_ms]).toEqual([at(2000), 1000]);
    await s.e.query('drop trigger curse on ripresa.schedules');
    await s.remove('cursed');

    // A due schedule another transaction holds is passed over and stays due: now.
    await s.setNow(at(45_000));
    const holder = await db.session();
    await holder.query('begin');
    await holder.query("select 1 from ripresa.schedules where name = 'later' for update");
    const held = await tick(s);
    expect(held.report.schedules).toMatchObject({ fired: 0, next_due_at: iso(45_000) });
    expect([held.next_due_at, held.report.due_in_ms]).toEqual([at(45_000), 0]);
    await holder.query('rollback');
    expect((await s.tick()).report).toMatchObject({ fired: 1, next_due_at: iso(3_645_000) });
  });
});

/**
 * This session's subtransaction cache inside its open transaction, or null before PostgreSQL 16,
 * which has no pg_stat_get_backend_subxact.
 */
async function subxactCache(c: pg.Client): Promise<{ subxact_count: number; subxact_overflowed: boolean } | null> {
  const version = await c.query<{ v: number }>("select current_setting('server_version_num')::int as v");
  if ((version.rows[0]?.v ?? 0) < 160000) return null;
  const { rows } = await c.query<{ subxact_count: number; subxact_overflowed: boolean }>(`
    select s.subxact_count, s.subxact_overflowed
    from pg_stat_get_backend_idset() as b(id)
    cross join lateral pg_stat_get_backend_subxact(b.id) as s
    where pg_stat_get_backend_pid(b.id) = pg_backend_pid()`);
  return rows[0] as { subxact_count: number; subxact_overflowed: boolean };
}

type JobReport = { subxacts?: number; more?: boolean; fired?: number; parked?: number; errors?: number; processed?: number };

/**
 * `total` every-second schedules, of which the first `poisoned` (by name) can't be written at all,
 * so firing and quarantining them fail and each can only be parked. Before every call, more
 * scheduled tasks fall due than promote, which runs before schedules, can take in its whole share
 * of the tick's one budget of scopes (what the jobs after it are sure of left over, in batches of
 * 500), so schedules gets its minimum share, 4. The clock stays at the schedules' first fire time,
 * so no parking runs out. Each call parks one poisoned schedule (a single schedule's worst case is
 * 3 scopes, after 1 for the batch); once all are parked, one batch fires the healthy ones. No call
 * opens more scopes than the budget.
 *
 * `budget` below 48 is a test hook: this database's tick_max_subxacts() answers it instead, so
 * promote's share, and the rows that fill it, shrink (at 40: 8 batches, 4,500 rows a call, against
 * 16 batches at 48, with the 8 jobs after promote since E17's history and bucket jobs joined
 * tick_jobs()), while every job after promote keeps its minimum share as at 48.
 */
async function sustainedLoad(db: TestDb, total: number, poisoned: number, budget = 48): Promise<void> {
  if (budget !== 48) {
    // Before any session plans tick: the function is immutable, so a cached plan may have it inlined.
    await db.query(`create or replace function ripresa.tick_max_subxacts() returns int language sql immutable as $$ select ${Number(budget)} $$`);
  }
  const s = await Scheduler.open(db, T0);
  await s.e.query("select ripresa_v1.put_queue('load', '{}')");
  await s.e.query(
    `select ripresa_v1.put_schedule(format('s%s', lpad(i::text, 3, '0')), '{"every_ms": 1000, "queue": "q", "task": "job"}')
       from generate_series(1, $1::int) as i`,
    [total],
  );
  await s.e.query(`
    create function public.curse() returns trigger language plpgsql as $$
    begin
      if new.name <= format('s%s', lpad(${poisoned}::text, 3, '0')) then
        raise exception 'cursed row';
      end if;
      return new;
    end $$`);
  await s.e.query('create trigger curse before update on ripresa.schedules for each row execute function public.curse()');
  // Promote's whole share: what the jobs after it leave of the 48 (running has nothing to do).
  const { later } = await s.e.one<{ later: number }>(
    "select cardinality(ripresa.tick_jobs()) - array_position(ripresa.tick_jobs(), 'promote') as later",
  );
  const promoteShare = budget - 4 * later;
  expect(promoteShare).toBeGreaterThan(4);
  // A batch more than promote's share each call: what it leaves is due at the next one too.
  const rows = (promoteShare + 1) * 500;

  await s.setNow(at(1000));
  for (let call = 1; call <= poisoned + 1; call++) {
    await growBacklog(s.e.client, { queue: 'load', series: call, state: 'scheduled', version: 1, runAt: `'${iso(1000)}'::timestamptz` }, 0, rows);
    await s.e.query('begin');
    const { report } = await tick(s);
    const cache = await subxactCache(s.e.client);
    await s.e.query('commit');
    const jobs = Object.entries(report).filter(([, v]) => typeof v === 'object' && v !== null && !Array.isArray(v)) as [string, JobReport][];
    const scopes = jobs.reduce((n, [, j]) => n + (j.subxacts ?? 0), 0);
    const promote = report.promote as JobReport;
    const schedules = report.schedules as JobReport;
    expect({ call, scopes: scopes <= budget, promote: promote.subxacts }).toEqual({ call, scopes: true, promote: promoteShare });
    if (cache !== null) expect({ call, ...cache, ok: cache.subxact_count <= budget }).toMatchObject({ call, subxact_overflowed: false, ok: true });
    if (call <= poisoned) {
      expect({ call, ...schedules }).toMatchObject({ call, subxacts: 4, processed: 0, fired: 0, parked: 1, errors: 1, more: true });
    } else {
      expect({ call, ...schedules }).toMatchObject({ call, subxacts: 1, fired: total - poisoned, parked: 0, errors: 0, more: false });
    }
  }
  const { healthy, fired, parked } = await s.e.one<{ healthy: number; fired: number; parked: number }>(
    `select count(*) filter (where s.fired = 1)::int as healthy, sum(s.fired)::int as fired,
            (select count(*)::int from ripresa.schedule_parked) as parked
       from ripresa.schedules as s`,
  );
  expect({ healthy, fired, parked }).toEqual({ healthy: total - poisoned, fired: total - poisoned, parked: poisoned });
}

test.describe('the schedules job under sustained load', () => {
  // The budget at 40 (a test hook): 18,000 rows in all, against 34,000 at 48. At 32, the minimum
  // shares of the 8 jobs after promote left it none.
  test('with promote taking its whole share every call, 3 poisoned schedules of 10 are parked one per call, then the 7 healthy fire, no call above the budget of scopes', { timeout: 120_000 }, async ({
    db,
  }) => {
    await sustainedLoad(db, 10, 3, 40);
  });

  test('the same at the real budget of 48 scopes, with 30 poisoned schedules of 100 (heavy)', { timeout: 600_000 }, async ({ db }) => {
    test.skip(!HEAVY, 'heavy: set RIPRESA_E2E_HEAVY=1');
    await sustainedLoad(db, 100, 30);
  });
});
