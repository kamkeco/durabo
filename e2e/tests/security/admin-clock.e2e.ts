// The administrator's transitions on the fence clock (contract section 1): cancel and resume
// that waited for the task's row record the time they got its lock, not the time their
// statement started, so a task's recorded times stay in transition order.

import { expect, test } from '../../fixtures/index.ts';
import { Engine, pause, waitUntilBlocked } from '../engine/helpers.ts';

test('cancel and resume that waited for the task row take their times from when they got the lock', async ({ db }) => {
  const e = await Engine.openRealClock(db);
  const holder = await Engine.openRealClock(db);
  const pid = await e.pid();

  /** Runs `call` while the holder keeps the task row for 300 ms; returns when the holder let go. */
  const stalled = async (id: string, call: () => Promise<unknown>) => {
    const { started } = await e.one<{ started: Date }>('select clock_timestamp() as started');
    await holder.query('begin');
    // The task's row where it is: live, or (E17's history layout) its finished row, which resume locks.
    for (const place of ['ripresa.tasks', 'ripresa.finished', 'ripresa.finished_overflow']) {
      await holder.query(`select 1 from ${place} where id = $1 for update`, [id]);
    }
    const pending = call();
    await waitUntilBlocked(db, pid);
    await pause(300);
    const { at } = await holder.one<{ at: Date }>('select clock_timestamp() as at');
    await holder.query('commit');
    await pending;
    return { started: started.getTime(), released: at.getTime() };
  };

  const id = await e.enqueue('q', 'job', {});
  const cancelled = await stalled(id, () => e.cancel(id));
  const afterCancel = await e.task(id);
  expect(afterCancel.state).toBe('cancelled');
  expect(afterCancel.finished_at?.getTime()).toBeGreaterThanOrEqual(cancelled.released);
  expect(cancelled.released - cancelled.started).toBeGreaterThanOrEqual(300);

  const resumed = await stalled(id, () => e.one('select ripresa_v1.resume($1) as s', [id]));
  const afterResume = await e.task(id);
  expect(afterResume.state).toBe('ready');
  expect(afterResume.run_at.getTime()).toBeGreaterThanOrEqual(resumed.released);
});
