// The reset of the counts (E18, contract "Observability (E18)"): TRUNCATE ripresa.tasks, which only
// test installs do, takes the counts with it in the same transaction (900_metrics_counts.sql). A
// TRUNCATE isn't MVCC-safe, so a REPEATABLE READ or SERIALIZABLE snapshot older than the reset sees
// the truncated tasks table empty: it must see the counts empty too, or wait, or fail with a
// deadlock or a serialization error, never live gauges beside no task (GPT-6 Astra's B1 on 1a).
import { expect, test } from '../../fixtures/index.ts';
import { Engine } from '../engine/helpers.ts';

const LIVE = "not in ('-', 'succeeded', 'failed', 'cancelled')";
/** The live tasks, and the live gauges summed from the deltas, in one statement. */
const SEEN = `
  select (select count(*) from ripresa.tasks where state ${LIVE})::int as tasks,
         (select coalesce(sum(case when kind in ('m', 'i', 'r') and to_state ${LIVE} then n else 0 end)
                        - sum(case when kind in ('m', 'o') and from_state ${LIVE} then n else 0 end), 0)
            from ripresa.metric_deltas)::int as gauges`;

for (const level of ['repeatable read', 'serializable']) {
  test.describe(`a reset seen from an older ${level} snapshot`, () => {
    test('a snapshot taken on another relation sees the tasks and the counts both empty', async ({ db }) => {
      const e = await Engine.open(db);
      const a = await Engine.open(db);
      await e.enqueue('q', 'job', {});
      await e.enqueue('q', 'job', {});
      await a.query(`begin isolation level ${level}`);
      await a.query('select 1 from ripresa.queues limit 1');
      await e.query('truncate ripresa.tasks cascade');
      const seen = await a.one<{ tasks: number; gauges: number }>(SEEN);
      expect(seen).toEqual({ tasks: 0, gauges: 0 });
      await a.query('commit');
      expect(await e.one(SEEN)).toEqual({ tasks: 0, gauges: 0 });
    });

    test('a snapshot that read the counts first makes the reset wait, or one of the two fails', async ({ db }) => {
      const e = await Engine.open(db);
      const a = await Engine.open(db);
      const b = await Engine.open(db);
      await e.enqueue('q', 'job', {});
      await a.query(`begin isolation level ${level}`);
      expect((await a.one<{ n: number }>('select count(*)::int as n from ripresa.metric_deltas')).n).toBe(1);
      const pid = await b.pid();
      let done = false;
      const reset = b.query('truncate ripresa.tasks cascade').then(
        () => 'reset',
        (err: { code?: string }) => err.code ?? 'error',
      ).finally(() => { done = true; });
      // The reset waits on the snapshot's lock on the deltas (an engine that deleted them didn't).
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
      expect(after.tasks).toBe(outcome === 'reset' ? 0 : 1);
    });
  });
}
