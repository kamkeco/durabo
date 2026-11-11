// E05: tick processes each batch with one set-based statement in one subtransaction, and only a
// batch whose statement raises is retried in halves to isolate the bad row. So a tick over
// 10,000 rows stays far from PostgreSQL's 64-subtransaction cache, clean or not.

import type pg from 'pg';

import { expect, test } from '../../fixtures/index.ts';
import { backlogId, growBacklog, lit } from '../claims/helpers.ts';
import { Engine, T0 } from '../engine/helpers.ts';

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
    // Promote's whole share of the tick's one budget (rule a): what every job of tick_jobs() after
    // it is sure of left over (running has nothing to do). 16 batches of 500 since E17's history
    // and bucket jobs joined the list, so the 10,000 rows take two ticks, each batch one scope.
    const { share } = await e.one<{ share: number }>(
      `select ripresa.tick_max_subxacts()
                - ripresa.tick_min_share() * (cardinality(ripresa.tick_jobs()) - array_position(ripresa.tick_jobs(), 'promote')) as share`,
    );
    let done = 0;
    for (let call = 1; done < 10_000; call++) {
      expect(call).toBeLessThanOrEqual(Math.ceil(10_000 / (share * 500)));
      await e.query('begin');
      const { report } = await e.tick(60_000);
      const cache = await subxactCache(e.client);
      await e.query('commit');
      const batches = Math.min(share, Math.ceil((10_000 - done) / 500));
      expect(report.promote).toMatchObject({
        processed: batches * 500,
        promoted: batches * 500,
        quarantined: 0,
        errors: 0,
        batches,
        split: 0,
        subxacts: batches,
        more: done + batches * 500 < 10_000,
      });
      // Every scope the tick opened is in its report, and the cache never overflows.
      const scopes = Object.values(report).reduce<number>(
        (n, j) => n + (typeof j === 'object' && j !== null && !Array.isArray(j) ? Number((j as { subxacts?: number }).subxacts ?? 0) : 0),
        0,
      );
      if (cache !== null) expect(cache).toEqual({ subxact_count: scopes, subxact_overflowed: false });
      done += batches * 500;
    }
    const { ready } = await e.one<{ ready: string }>("select count(*) as ready from ripresa.tasks where state = 'ready'");
    expect(ready).toBe('10000');
  });

  // promote runs alone under fixed budgets of 20 and 12 scopes (whatever tick's job list gives it),
  // each call in its own transaction, until it reports more = false, over 10,000 due tasks whose
  // claim order is their id order, the 5,124th of which raises. The first call takes ten clean
  // batches and stops in the middle of halving the eleventh. A statement-level trigger reports every
  // slice the runner runs (the rows the statement updated, whether it then raised or not), so the
  // test sees what the stop left of the last slice that raised and what the next call runs first:
  // that slice alone, halved at once (401_tick_run.sql, tick_batch; contract section 8, rule d),
  // never the rows left beside it in the batch, nor all of it whole again. A runner that deferred
  // every pending slice of the batch, or re-ran the deferred slice whole, fails at both budgets:
  // here the stop always leaves upper halves of the batch pending beside the slice that raised.
  for (const budget of [20, 12]) {
    test(`promote under a budget of ${budget} quarantines one bad row among 10,000, and each call after a stop in the middle of a halving starts from what's left of the slice that raised, halved`, { timeout: 120_000 }, async ({
      db,
    }) => {
      const e = await Engine.open(db);
      const id = (g: number) => backlogId(1, g);
      const bad = id(5124);
      await e.putQueue('q', {});
      await growBacklog(e.client, { queue: 'q', series: 1, state: 'scheduled', version: 1, runAt: `${lit(T0)}::timestamptz - interval '1 second'` }, 0, 10_000);
      await e.query(`
        create function public.slices() returns trigger language plpgsql as $$
        declare
          v_ids text;
          v_bad boolean;
        begin
          select string_agg(c.id::text, ' ' order by c.id), bool_or(c.id = '${bad}') into v_ids, v_bad
          from changed as c where c.state = 'ready';
          if v_ids is not null then
            raise notice 'slice %', v_ids;
          end if;
          if v_bad then
            raise exception 'injected fault';
          end if;
          return null;
        end $$`);
      await e.query(`create trigger slices after update on ripresa.tasks referencing new table as changed
                     for each statement execute function public.slices()`);
      const slices: string[][] = [];
      e.client.on('notice', (n) => {
        if (n.message?.startsWith('slice ')) slices.push(n.message.slice('slice '.length).split(' '));
      });

      const sums = { calls: 0, subxacts: 0, promoted: 0, quarantined: 0, errors: 0, split: 0 };
      // What a stop in the middle of a halving left of the slice that raised last, for the next call.
      let left: Set<string> | null = null;
      let resumed = 0;
      let more = true;
      while (more && sums.calls < 20) {
        slices.length = 0;
        await e.query('begin');
        const { r } = await e.one<{ r: { subxacts: number; promoted: number; quarantined: number; errors: number; split: number; more: boolean } }>(
          `select ripresa.tick_promote(ripresa.now(), clock_timestamp() + interval '1 minute', ${budget}) as r`,
        );
        const cache = await subxactCache(e.client);
        await e.query('commit');
        sums.calls += 1;
        for (const key of ['subxacts', 'promoted', 'quarantined', 'errors', 'split'] as const) sums[key] += r[key];
        more = r.more;
        expect({ call: sums.calls, subxacts: r.subxacts <= budget, split: r.split <= 1 }).toEqual({ call: sums.calls, subxacts: true, split: true });
        if (cache !== null) {
          expect(cache.subxact_overflowed).toBe(false);
          expect(cache.subxact_count).toBeLessThanOrEqual(budget);
        }
        if (left !== null) {
          // The call after a stop starts from what was left of the slice that raised, halved.
          resumed += 1;
          const first = slices[0] ?? [];
          expect({
            call: sums.calls,
            fromWhatWasLeft: first.length > 0 && first.every((x) => left?.has(x)),
            halved: first.length <= Math.ceil(left.size / 2),
          }).toEqual({ call: sums.calls, fromWhatWasLeft: true, halved: true });
        }
        // The last slice that raised (the bad row's, of more than one row), less what ran clean after it.
        let raised: string[] | null = null;
        const clean = new Set<string>();
        for (const slice of slices) {
          if (slice.includes(bad)) {
            if (slice.length > 1) {
              raised = slice;
              clean.clear();
            }
          } else {
            for (const x of slice) clean.add(x);
          }
        }
        left = more && r.quarantined === 0 && raised !== null ? new Set(raised.filter((x) => !clean.has(x))) : null;
        if (left !== null) {
          // The stop deferred it as 'suspect'; the rows beside it in the batch weren't deferred.
          const { suspect } = await e.one<{ suspect: string[] }>(
            "select coalesce(array_agg(d.task_id::text order by d.task_id), '{}') as suspect from ripresa.tick_deferrals as d where d.job = 1 and d.reason = 'suspect'",
          );
          expect({ call: sums.calls, deferred: [...left].every((x) => suspect.includes(x)), bad: suspect.includes(bad) }).toEqual({
            call: sums.calls,
            deferred: true,
            bad: true,
          });
        }
      }
      expect({ more, promoted: sums.promoted, quarantined: sums.quarantined, errors: sums.errors }).toEqual({
        more: false,
        promoted: 9_999,
        quarantined: 1,
        errors: 0,
      });
      // Not vacuous: at least one call stopped in the middle of a halving and the next went on.
      expect({ resumed: resumed >= 1, split: sums.split >= 2 }).toEqual({ resumed: true, split: true });
      expect(await e.task(bad)).toMatchObject({
        state: 'quarantined',
        error: { type: 'maintenance_error', job: 'promote', message: 'injected fault', sqlstate: 'P0001' },
      });
      const { ready } = await e.one<{ ready: string }>("select count(*) as ready from ripresa.tasks where state = 'ready'");
      expect(ready).toBe('9999');
    });
  }
});
