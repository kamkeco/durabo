// The reset of the counts (E18, contract "Observability (E18)"): TRUNCATE ripresa.tasks, which only
// test installs do, takes the counts with it in the same transaction (900_metrics_counts.sql). A
// TRUNCATE isn't MVCC-safe, so a REPEATABLE READ or SERIALIZABLE snapshot older than the reset sees
// the truncated tasks table empty: it must see the counts empty too, or wait, or fail with a
// deadlock or a serialization error, never live gauges beside no task (GPT-6 Astra's B1 on 1a).
import { expect, test } from '../../fixtures/index.ts';
import { Engine } from '../engine/helpers.ts';
import { settle } from './helpers.ts';

const LIVE = "not in ('-', 'succeeded', 'failed', 'cancelled')";
const SIX = 'scheduled + ready + held + running + waiting + quarantined';
/**
 * The live tasks, and the live gauges as the counts keep them (each key's newest cut row, its live
 * pending row of the open round, the deltas from the low-water mark), in one statement.
 */
const SEEN = `
  with pub as (select gen, low from ripresa.metric_published order by gen desc limit 1)
  select (select count(*) from ripresa.tasks where state ${LIVE})::int as tasks,
         ((select coalesce(sum(case when kind in ('m', 'i', 'r') and to_state ${LIVE} then n else 0 end)
                         - sum(case when kind in ('m', 'o') and from_state ${LIVE} then n else 0 end), 0)
             from ripresa.metric_deltas where id >= (select low from pub))
          + (select coalesce(sum(${SIX}), 0) from (select distinct on (queue, task, version) * from ripresa.metric_key_cut
                                                 order by queue, task, version, gen desc) as c)
          + (select coalesce(sum(${SIX}), 0) from (select distinct on (queue, task, version) * from ripresa.metric_pending
                                                 where round = (select gen + 1 from pub) and version > 0
                                                 order by queue, task, version, batch desc) as p))::int as gauges`;

for (const level of ['repeatable read', 'serializable']) {
  test.describe(`a reset seen from an older ${level} snapshot`, () => {
    test('a snapshot taken on another relation sees the tasks and the counts both empty', async ({ db }) => {
      const e = await Engine.open(db);
      const a = await Engine.open(db);
      // Two tasks folded into a published cut, one still a delta.
      await e.enqueue('q', 'job', {});
      await e.enqueue('q', 'job', {});
      await settle(e.client);
      await e.enqueue('q', 'job', {});
      expect(await e.one(SEEN)).toEqual({ tasks: 3, gauges: 3 });
      await a.query(`begin isolation level ${level}`);
      await a.query('select 1 from ripresa.queues limit 1');
      await e.query('truncate ripresa.tasks cascade');
      const seen = await a.one<{ tasks: number; gauges: number }>(SEEN);
      expect(seen).toEqual({ tasks: 0, gauges: 0 });
      await a.query('commit');
      expect(await e.one(SEEN)).toEqual({ tasks: 0, gauges: 0 });
    });

    for (const first of ['metric_deltas', 'metric_key_cut', 'metric_pending']) test(`a snapshot that read ${first} first makes the reset wait, or one of the two fails`, async ({ db }) => {
      const e = await Engine.open(db);
      const a = await Engine.open(db);
      const b = await Engine.open(db);
      // A published cut row, a pending row of the open round (a one-batch run) and a delta.
      await e.enqueue('q', 'job', {});
      await settle(e.client);
      await e.enqueue('q', 'job', {});
      // A run that seals, then one that folds a batch and flushes, out of time before any apply.
      for (let i = 0; i < 2; i++) await e.query('select ripresa.tick_metrics(ripresa.fence_now(), clock_timestamp(), 0)');
      await e.enqueue('q', 'job', {});
      await a.query(`begin isolation level ${level}`);
      expect((await a.one<{ n: number }>(`select count(*)::int as n from ripresa.${first}`)).n).toBeGreaterThan(0);
      const pid = await b.pid();
      let done = false;
      const reset = b.query('truncate ripresa.tasks cascade').then(
        () => 'reset',
        (err: { code?: string }) => err.code ?? 'error',
      ).finally(() => { done = true; });
      // The reset waits on the snapshot's lock on that table (an engine that deleted the deltas didn't).
      await expect.poll(async () => done || (await e.one<{ w: string | null }>(
        'select wait_event_type as w from pg_stat_activity where pid = $1', [pid])).w === 'Lock', { timeout: 30_000 }).toBe(true);
      // The old snapshot reads the tasks: it waits on the reset, which waits on it, and PostgreSQL
      // ends one of the two; whichever goes on sees counts that agree with the table.
      const seen = await a.one<{ tasks: number; gauges: number }>(SEEN).then(
        (r) => r,
        (err: { code?: string }) => err.code ?? 'error',
      );
      if (typeof seen === 'string') {
        expect(['40P01', '40001']).toContain(seen);
        await a.query('rollback');
      } else {
        expect(seen.gauges).toBe(seen.tasks);
        await a.query('commit');
      }
      const outcome = await reset;
      expect(['reset', '40P01', '40001']).toContain(outcome);
      const after = await e.one<{ tasks: number; gauges: number }>(SEEN);
      expect(after.gauges).toBe(after.tasks);
      expect(after.tasks).toBe(outcome === 'reset' ? 0 : 3);
    });
  });
}
