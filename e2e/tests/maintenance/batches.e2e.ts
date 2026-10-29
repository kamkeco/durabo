// E05: tick processes each batch with one set-based statement in one subtransaction, and only a
// batch whose statement raises is retried in halves to isolate the bad row. So a tick over
// 10,000 rows stays far from PostgreSQL's 64-subtransaction cache, clean or not.

import type pg from 'pg';

import { expect, test } from '../../fixtures/index.ts';
import { Engine } from '../engine/helpers.ts';

/** Enqueues n tasks due in 1 s, in batches of 1,000; returns their ids in order. */
async function enqueueDue(e: Engine, n: number): Promise<string[]> {
  const ids: string[] = [];
  for (let from = 0; from < n; from += 1000) {
    const rows = await e.query<{ task_id: string }>(
      `select task_id from ripresa_v1.enqueue_many((
         select jsonb_agg(jsonb_build_object('queue', 'q', 'task', 'job', 'payload', i,
                                             'options', jsonb_build_object('delay_ms', 1000)) order by i)
         from generate_series($1::int, $2::int) as i)) order by idx`,
      [from, Math.min(n, from + 1000) - 1],
    );
    ids.push(...rows.map((r) => r.task_id));
  }
  return ids;
}

/**
 * This session's subtransaction cache, as PostgreSQL sees it now (inside an open transaction), or
 * null before 16, which has no pg_stat_get_backend_subxact: there the tests keep every other
 * assertion, the report's own subtransaction count included.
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

test.describe('tick batches', () => {
  test('a clean tick over 10,000 due rows takes the set-based path: one subtransaction per batch', { timeout: 120_000 }, async ({
    db,
  }) => {
    const e = await Engine.open(db);
    await enqueueDue(e, 10_000);
    await e.advance(1000);
    await e.query('begin');
    const { report } = await e.tick(60_000);
    const cache = await subxactCache(e.client);
    await e.query('commit');
    expect(report.promote).toMatchObject({
      processed: 10_000,
      promoted: 10_000,
      quarantined: 0,
      errors: 0,
      batches: 20,
      split: 0,
      subxacts: 20,
      more: false,
    });
    if (cache !== null) expect(cache).toEqual({ subxact_count: 20, subxact_overflowed: false });
    const { ready } = await e.one<{ ready: string }>("select count(*) as ready from ripresa.tasks where state = 'ready'");
    expect(ready).toBe('10000');
  });

  // Every job that joins tick lowers promote's share of the 48 scopes (by 4 for each job after it), so
  // this ticks until promote is done, each tick in its own transaction, whatever the share. One tick
  // with the whole budget costs 37 to 39 scopes: 19 clean batches, 17 to 19 slices of the batch
  // holding the bad row (halving 500 rows down to it) and its quarantine. The spread is the bad row's
  // place in its batch: uuidv7 orders the ids of one millisecond at random. At today's share, 36, the
  // first tick isolates the bad row and stops (36 scopes); a second finishes (1 to 3). Lower shares
  // cut the halving short, and the next tick resumes from the slice that still raised, which the stop
  // deferred (401_tick_run.sql:81-83), so the bad row is quarantined or deferred after every tick that
  // split its batch. A resumed tick halves that slice together with the batch pieces left beside it,
  // so the sum grows with the ticks: measured at shares 36 to 8, and simulated for every place of the
  // bad row in its batch, it stayed within 39 + 3 * (ticks - 1), in at most 7 ticks. A runner that
  // halved the whole batch again instead took up to 56 at shares 28 to 12, and never finished at 8.
  // Each tick splits at most one batch, the one holding the bad row or the deferred slice of it: 1
  // split in all while the first tick isolates the bad row (shares 28 and up), 2 to 4 below.
  test('ticks over 10,000 due rows quarantine one injected bad row and process all the others, each tick within 48 scopes, for about one tick\'s scopes in all', { timeout: 120_000 }, async ({
    db,
  }) => {
    const e = await Engine.open(db);
    const ids = await enqueueDue(e, 10_000);
    const bad = ids[5123] as string;
    await e.query(`
      create function public.inject_fault() returns trigger language plpgsql as $$
      begin
        if new.id = '${bad}' and new.state <> 'quarantined' then
          raise exception 'injected fault';
        end if;
        return new;
      end $$`);
    await e.query('create trigger inject_fault before update on ripresa.tasks for each row execute function public.inject_fault()');

    await e.advance(1000);
    const sums = { ticks: 0, subxacts: 0, promoted: 0, quarantined: 0, errors: 0, split: 0 };
    let more = true;
    while (more && sums.ticks < 10) {
      await e.query('begin');
      const { report } = await e.tick(60_000);
      const cache = await subxactCache(e.client);
      await e.query('commit');
      const promote = report.promote as { subxacts: number; promoted: number; quarantined: number; errors: number; split: number; more: boolean };
      sums.ticks += 1;
      expect({ tick: sums.ticks, subxacts: promote.subxacts <= 48, split: promote.split <= 1 }).toEqual({
        tick: sums.ticks,
        subxacts: true,
        split: true,
      });
      if (cache !== null) {
        expect(cache.subxact_overflowed).toBe(false);
        expect(cache.subxact_count).toBeLessThanOrEqual(48);
      }
      for (const key of ['subxacts', 'promoted', 'quarantined', 'errors', 'split'] as const) sums[key] += promote[key];
      more = promote.more;
      // A tick that split the bad row's batch quarantined it, or deferred it for the next to resume.
      const { held } = await e.one<{ held: string }>(
        `select coalesce((select t.state from ripresa.tasks as t where t.id = $1 and t.state = 'quarantined'),
                         (select d.reason from ripresa.tick_deferrals as d where d.job = 1 and d.task_id = $1), 'due') as held`,
        [bad],
      );
      if (promote.split > 0) {
        expect({ tick: sums.ticks, held }).toEqual({ tick: sums.ticks, held: expect.stringMatching(/^(quarantined|suspect)$/) });
      }
    }
    // Done within 10 ticks; only the batch holding the bad row (or its deferred slice) was split.
    expect({ more, promoted: sums.promoted, quarantined: sums.quarantined, errors: sums.errors }).toEqual({
      more: false,
      promoted: 9_999,
      quarantined: 1,
      errors: 0,
    });
    expect(sums.split).toBeGreaterThanOrEqual(1);
    expect(sums.subxacts).toBeLessThanOrEqual(39 + 3 * (sums.ticks - 1));
    expect(await e.task(bad)).toMatchObject({
      state: 'quarantined',
      error: { type: 'maintenance_error', job: 'promote', message: 'injected fault', sqlstate: 'P0001' },
    });
    const { ready } = await e.one<{ ready: string }>("select count(*) as ready from ripresa.tasks where state = 'ready'");
    expect(ready).toBe('9999');
  });
});
