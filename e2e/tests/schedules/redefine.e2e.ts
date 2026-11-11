// A new definition drops a waiting occurrence (queue_one), counted in `dropped`: whatever changed
// (timing, queue, task, payload, options, overlap), the next occurrence is the new definition's,
// never the old definition's fire time created with the new task.

import { expect, test } from '../../fixtures/index.ts';
import { Scheduler } from './helpers.ts';

const T0 = '2030-01-01T00:00:00.000Z';
const at = (ms: number) => new Date(Date.parse(T0) + ms).toISOString();
const HOUR = 3_600_000;

const base = { every_ms: 1000, queue: 'q', task: 'job', overlap: 'queue_one', payload: { v: 1 } };

// [what changes, the change, what the occurrence after the change must look like]
const CHANGES: [string, Record<string, unknown>, Record<string, unknown>][] = [
  ['payload', { payload: { v: 2 } }, { payload: { v: 2 } }],
  ['cadence', { every_ms: 2000 }, { payload: { v: 1 } }],
  ['queue', { queue: 'q2' }, { queue: 'q2' }],
  ['task', { task: 'other' }, { task: 'other' }],
  ['options', { options: { priority: 5 } }, { priority: 5 }],
  ['overlap', { overlap: 'skip' }, { payload: { v: 1 } }],
];

test.describe('a new definition', () => {
  test('drops a waiting occurrence, counted as dropped, and the next one is the new definition\'s', async ({ db }) => {
    const s = await Scheduler.open(db, T0);
    for (const [i, [what, change, after]] of CHANGES.entries()) {
      const name = `one-${what}`;
      const t = i * HOUR;
      await s.setNow(at(t));
      await s.put(name, base);
      await s.setNow(at(t + 1000));
      expect((await s.tick()).report).toMatchObject({ fired: 1 });
      await s.setNow(at(t + 2000));
      await s.tick();
      expect([what, await s.get(name)]).toMatchObject([what, { pending_fire_at: new Date(at(t + 2000)) }]);

      expect(await s.put(name, { ...base, ...change })).toMatchObject({ status: 'updated' });
      expect([what, await s.get(name)]).toMatchObject([what, { pending_fire_at: null, dropped: '1', overlapped: '0' }]);
      // The first occurrence finishes: what comes next is the new definition's own occurrence.
      const [first] = await s.occurrences(name);
      expect(await s.e.cancel(first?.task_id ?? '')).toBe('cancelled');
      await s.setNow(at(t + 4000));
      expect((await s.tick()).report).toMatchObject({ fired: 1, quarantined: 0 });
      const made = await s.e.query<{ run_at: Date; queue: string; task: string; payload: unknown; priority: number }>(
        "select run_at, queue, task, payload, priority from ripresa_test.tasks where headers ->> 'ripresa-schedule' = $1 order by run_at",
        [name],
      );
      // Never the waiting one's fire time, with either definition.
      expect([what, made.map((o) => o.run_at.toISOString()).includes(at(t + 2000))]).toEqual([what, false]);
      expect([what, made.length, made[1]]).toMatchObject([what, 2, after]);
      expect(await s.remove(name)).toBe('deleted');
    }
  });

  test('pausing drops a waiting occurrence, counted as dropped', async ({ db }) => {
    const s = await Scheduler.open(db, T0);
    await s.put('one', base);
    await s.setNow(at(1000));
    await s.tick();
    await s.setNow(at(2000));
    await s.tick();
    expect(await s.pause('one')).toBe('paused');
    expect(await s.get('one')).toMatchObject({ pending_fire_at: null, dropped: '1', overlapped: '0' });
  });
});
