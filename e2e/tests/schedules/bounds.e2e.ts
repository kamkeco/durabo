// Every time a schedule computes is saturated at the value profile's last instant (ripresa.max_ts,
// 9999-12-31T00:00:00Z), and every time it stores is checked to be within the profile. A waiting
// occurrence (queue_one) at the end of time stays due then: its recheck isn't pushed past the
// profile, where nobody could decode it.

import { expect, test } from '../../fixtures/index.ts';
import { Scheduler, sqlError } from './helpers.ts';

const LAST = '9999-12-31T00:00:00.000Z';

test.describe('schedule times at the end of the profile', () => {
  test('a waiting occurrence at the last instant stays due at it, in the schedule and in both reports', async ({ db }) => {
    const s = await Scheduler.open(db, '9999-12-30T23:59:58.000Z');
    await s.put('upper', { every_ms: 1000, queue: 'q', task: 'job', overlap: 'queue_one' });
    await s.setNow('9999-12-30T23:59:59.000Z');
    expect((await s.tick()).report).toMatchObject({ fired: 1 });

    // The last fire time falls due while the first occurrence is unfinished: it waits.
    await s.setNow(LAST);
    const { report, next_due_at } = await s.e.tick(60_000);
    expect(report.schedules).toMatchObject({ fired: 0, quarantined: 0, errors: 0, next_due_at: '9999-12-31T00:00:00.000000Z' });
    expect(next_due_at).toEqual(new Date(LAST));
    expect(await s.get('upper')).toMatchObject({ state: 'active', next_fire_at: null, pending_fire_at: new Date(LAST) });
    expect(await s.e.one("select due_at from ripresa.schedules where name = 'upper'")).toEqual({ due_at: new Date(LAST) });

    // Once the first finishes, the waiting one is created, at the last instant.
    const [first] = await s.occurrences('upper');
    expect(await s.e.cancel(first?.task_id ?? '')).toBe('cancelled');
    expect((await s.tick()).report).toMatchObject({ fired: 1, quarantined: 0 });
    expect(await s.fired('upper')).toEqual(['9999-12-30T23:59:59.000Z', LAST]);
    expect(await s.get('upper')).toMatchObject({ next_fire_at: null, pending_fire_at: null });
  });

  test('a time outside the profile can\'t be stored for a schedule', async ({ db }) => {
    const s = await Scheduler.open(db);
    await s.put('x', { every_ms: 1000, queue: 'q', task: 'job' });
    for (const column of ['next_fire_at', 'pending_fire_at', 'pending_since', 'due_at', 'last_fire_at', 'handled_through', 'missed_through', 'anchor', 'updated_at']) {
      for (const at of ['9999-12-31T00:00:00.000001Z', '1969-12-31T23:59:59Z']) {
        const error = await sqlError(s.e.query(`update ripresa.schedules set ${column} = $1 where name = 'x'`, [at]));
        expect([column, at, error?.code]).toEqual([column, at, '23514']);
      }
    }
  });
});
