// The schedules job's overlap decision reads the previous occurrence, a task another transaction
// changes alone (a resume, a finish), so a tick whose snapshot predates that change must not decide
// on the state it saw (contract section 3, stale snapshots; "Schedules (E10)"): READ COMMITTED sees
// the change, and REPEATABLE READ or SERIALIZABLE fails with 40001, which the caller retries. Every
// interleaving commits, and each overlap policy keeps at most one unfinished occurrence.

import { expect, test } from '../../fixtures/index.ts';
import { BOOM, T0 } from '../engine/helpers.ts';
import { type Level, sessionAt, settle } from '../waits/helpers.ts';
import { Scheduler } from './helpers.ts';

const TICK_SQL = 'select * from ripresa_v1.tick(null, 60000)';
const at = (ms: number) => new Date(Date.parse(T0) + ms).toISOString();
const PAIRS: Array<[Level, Level]> = [
  ['read committed', 'read committed'],
  ['repeatable read', 'read committed'],
  ['serializable', 'read committed'],
  ['serializable', 'serializable'],
];

for (const event of ['resume', 'finish'] as const) {
  for (const overlap of ['skip', 'queue_one'] as const) {
    for (const [tickLevel, otherLevel] of PAIRS) {
      test(`${overlap}: a ${event} of the previous occurrence that commits after a ${tickLevel} tick's snapshot (${otherLevel}) is seen, never decided against`, async ({ db, sessions }) => {
        const s = await Scheduler.open(db);
        await s.put('every', { every_ms: 1_000, queue: 'q', task: 'job', overlap });
        await s.setNow(at(1_000));
        expect((await s.tick()).report).toMatchObject({ fired: 1 });
        const [first] = await s.occurrences('every');
        const lease = await s.e.claimOne('q', { leaseMs: 60_000 });
        expect(lease.task_id).toBe(first!.task_id);
        if (event === 'resume') expect((await s.e.fail(lease, BOOM, false)).status).toBe('failed');

        // The tick's transaction takes its snapshot; the other session's change commits after it.
        const ticker = await sessionAt(sessions, 'ticker', tickLevel);
        await ticker.query("select set_config('ripresa.fake_now', $1, false)", [at(2_000)]);
        await ticker.begin();
        await ticker.query('select 1');
        const other = await sessionAt(sessions, 'other', otherLevel);
        await other.query("select set_config('ripresa.fake_now', $1, false)", [at(1_500)]);
        if (event === 'resume') {
          expect(await other.query('select ripresa_v1.resume($1) as s', [first!.task_id])).toEqual([{ s: 'resumed' }]);
        } else {
          expect(await other.query('select ripresa_v1.complete($1, $2, $3, $4) as s', [lease.task_id, lease.epoch, lease.lease_token, '"done"'])).toEqual([
            { s: 'ok' },
          ]);
        }
        const [tick] = await settle<{ report: Record<string, Record<string, unknown>> }>(tickLevel, ticker, ticker.query(TICK_SQL), TICK_SQL, []);

        // Resumed, the previous occurrence is unfinished again: nothing fires (skip drops the fire
        // time, queue_one keeps it waiting). Finished, the next one fires.
        const unfinished = (await s.occurrences('every')).filter((o) => !['succeeded', 'failed', 'cancelled'].includes(o.state));
        if (event === 'resume') {
          expect(tick!.report.schedules).toMatchObject({ fired: 0, errors: 0, quarantined: 0 });
          expect(unfinished.map((o) => o.task_id)).toEqual([first!.task_id]);
          expect((await s.get('every')).pending_fire_at).toEqual(overlap === 'queue_one' ? new Date(at(2_000)) : null);
        } else {
          expect(tick!.report.schedules).toMatchObject({ fired: 1, errors: 0, quarantined: 0 });
          expect(unfinished.map((o) => o.run_at.toISOString())).toEqual([at(2_000)]);
        }
      });
    }
  }
}
