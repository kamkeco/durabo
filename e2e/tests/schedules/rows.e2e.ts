// E05's rule f for the schedules job: a batch is bounded by the rows it touches, at most 500: each
// schedule's row and parking record, and a task and a key for each occurrence it creates. Schedules
// are admitted in due order while they fit; the rest stay due and are the next batch.

import { expect, test } from '../../fixtures/index.ts';
import { Scheduler, T0 } from './helpers.ts';

const MINUTE = 60_000;

/** 100 schedules firing every minute from T0, then the clock 10.5 minutes on: 10 fire times each, all missed. */
async function hundredMissingTen(s: Scheduler, missed: Record<string, unknown>): Promise<void> {
  await s.e.query(
    `select ripresa_v1.put_schedule(format('c%s', lpad(i::text, 3, '0')), $1)
       from generate_series(1, 100) as i`,
    [JSON.stringify({ every_ms: MINUTE, queue: 'q', task: 'job', grace_ms: 1000, ...missed })],
  );
  await s.advance(10 * MINUTE + 30_000);
}

type Report = { processed: number; fired: number; existed: number; dropped: number; missed: number; batches: number; batch_rows: number; more: boolean };

test.describe('the schedules batch bound', () => {
  test('100 catch-up schedules with 10 missed fire times each: no batch above 500 rows, every occurrence created once across the ticks', async ({
    db,
  }) => {
    const s = await Scheduler.open(db, T0);
    await hundredMissingTen(s, { missed: 'catch_up', catch_up_max: 10 });
    // A budget of 1 ms: the job checks it after each batch the bound cut short, so each tick runs
    // about one batch, and what didn't fit is left due for the next tick.
    const reports: Report[] = [];
    for (let i = 0; i < 20; i++) {
      const report = (await s.e.tick(1)).report.schedules as unknown as Report;
      reports.push(report);
      // A schedule and its parking record, then a task and its key per occurrence.
      const rows = 2 * report.processed + 2 * (report.fired + report.existed + report.dropped);
      expect({ tick: i + 1, max: report.batch_rows <= 500, all: rows <= 500 * report.batches }).toEqual({ tick: i + 1, max: true, all: true });
      if (report.batches === 1) expect({ tick: i + 1, rows }).toEqual({ tick: i + 1, rows: report.batch_rows });
      if (report.fired === 0 && !report.more) break;
    }
    const sum = (key: keyof Report) => reports.reduce((n, r) => n + Number(r[key]), 0);
    expect({ processed: sum('processed'), fired: sum('fired'), existed: sum('existed'), missed: sum('missed') }).toEqual({
      processed: 100,
      fired: 1000,
      existed: 0,
      missed: 0,
    });
    // 22 schedules of 22 rows fit in 500 (484), 23 don't: five batches.
    expect(sum('batches')).toBe(5);
    expect(Math.max(...reports.map((r) => r.batch_rows))).toBe(484);
    // Each schedule's ten fire times, each once.
    const { schedules, tasks, wrong } = await s.e.one<{ schedules: number; tasks: number; wrong: number }>(
      `select count(*)::int as schedules, sum(x.n)::int as tasks,
              count(*) filter (where x.at <> array(select $1::timestamptz + g * interval '1 minute' from generate_series(1, 10) as g))::int as wrong
         from (select t.headers ->> 'ripresa-schedule' as name, count(*) as n, array_agg(t.run_at order by t.run_at) as at
                 from ripresa.tasks as t where t.queue = 'q' group by 1) as x`,
      [T0],
    );
    expect({ schedules, tasks, wrong }).toEqual({ schedules: 100, tasks: 1000, wrong: 0 });
  });

  test("each occurrence's key row is written once: one insert, no update, so no dead version a fire", async ({ db }) => {
    const s = await Scheduler.open(db, T0);
    await hundredMissingTen(s, { missed: 'catch_up', catch_up_max: 10 });
    await s.e.query('begin');
    const report = (await s.e.tick(60_000)).report.schedules as unknown as Report;
    // This transaction's own writes to the reservations, nothing else writes them here.
    const writes = await s.e.one<{ ins: number; upd: number; del: number }>(
      `select n_tup_ins::int as ins, n_tup_upd::int as upd, n_tup_del::int as del
         from pg_stat_xact_all_tables where relid = 'ripresa.idempotency_keys'::regclass`,
    );
    await s.e.query('commit');
    expect(report.fired).toBeGreaterThan(0);
    expect(writes).toEqual({ ins: report.fired, upd: 0, del: 0 });
    // Each reservation points to its occurrence.
    const stray = await s.e.one<{ n: number }>(
      `select count(*)::int as n from ripresa.idempotency_keys as k
        where k.key like 'ripresa:schedule:%' and not exists (select 1 from ripresa.tasks as t where t.id = k.task_id and t.idempotency_key = k.key)`,
    );
    expect(stray.n).toBe(0);
  });

  test('with every schedule on missed: latest, the same 100 fit in one batch of 400 rows', async ({ db }) => {
    const s = await Scheduler.open(db, T0);
    await hundredMissingTen(s, { missed: 'latest' });
    const report = (await s.tick()).report as unknown as Report;
    expect(report).toMatchObject({ batches: 1, processed: 100, fired: 100, missed: 100, batch_rows: 400, more: false });
  });
});
