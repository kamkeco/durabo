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

  test('a tick over 10,000 due rows quarantines one injected bad row and processes all the others', { timeout: 120_000 }, async ({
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
    await e.query('begin');
    const { report } = await e.tick(60_000);
    const cache = await subxactCache(e.client);
    await e.query('commit');
    // Only the batch holding the bad row was split; halving found it in about ten steps.
    expect(report.promote).toMatchObject({ promoted: 9_999, quarantined: 1, errors: 0, split: 1, more: false });
    expect(report.promote?.subxacts).toBeLessThanOrEqual(48);
    if (cache !== null) {
      expect(cache.subxact_overflowed).toBe(false);
      expect(cache.subxact_count).toBeLessThanOrEqual(48);
    }
    expect(await e.task(bad)).toMatchObject({
      state: 'quarantined',
      error: { type: 'maintenance_error', job: 'promote', message: 'injected fault', sqlstate: 'P0001' },
    });
    const { ready } = await e.one<{ ready: string }>("select count(*) as ready from ripresa.tasks where state = 'ready'");
    expect(ready).toBe('9999');
  });
});
