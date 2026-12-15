// A durable sleep is never cut short (spec guarantee T8). A task cancelled while it sleeps and then
// resumed by an administrator is claimable at once: its replay meets the sleep before the wake
// time and must sleep again until that same time, judged by the database's clock at the claim.
// Time is virtual: a worker's sessions start at the clock's instant, so moving on means a new worker.

import { expect, test } from '../../fixtures/index.ts';
import { enqueue, fxSummary, taskState, waitForEffect } from './support.ts';

const WORKER = ['--queues', 'flow', '--lease', '10', '--poll', '0.1'];
const HALFWAY = '2030-01-01T00:30:00.000Z';
const WAKE = '2030-01-01T01:00:00.000Z';

test.describe('python sdk: durable sleep', () => {
  test('a sleeping task resumed early sleeps again until its original wake time', { timeout: 120_000 }, async ({ clock, db, fx, python }) => {
    await clock.set('2030-01-01T00:00:00.000Z');
    await clock.followDatabase();
    const admin = await clock.session();
    const runAt = async () => (await db.one<{ run_at: Date }>('select run_at from durabo_v1.task($1)', [id])).run_at.toISOString();

    let worker = await python.worker(WORKER);
    const id = await enqueue(db, 'flow', 'nap', { secs: 3600 });
    await waitForEffect(fx, id, 'before');
    await expect.poll(() => taskState(db, id)).toBe('scheduled');
    expect(await runAt()).toBe(WAKE);

    await admin.query('select durabo_v1.cancel($1)', [id]);
    expect(await taskState(db, id)).toBe('cancelled');
    await admin.query('select durabo_v1.resume($1)', [id]);
    // Claimed at once, an hour early: the replay meets the sleep and sleeps again until WAKE.
    await worker.waitForLine(new RegExp(`task ${id}: sleep 'sleep' wakes at 2030-01-01 01:00:00\\+00:00, after this claim`));
    await expect.poll(() => taskState(db, id)).toBe('scheduled');
    expect(await runAt()).toBe(WAKE);
    expect(await fxSummary(fx, id)).toEqual({ 'before/done@1': 1 });

    // Only the next worker can promote and claim this scheduled task. Its completion proves
    // both happened at the half-hour mark while the original task was still asleep.
    await worker.terminate();
    const sentinel = (await admin.query<{ task_id: string }>(
      "select task_id from durabo_v1.enqueue('flow', 'stored_child_task', '{}', $1)", [{ run_at: HALFWAY }],
    )).rows[0]!.task_id;
    expect(await taskState(db, sentinel)).toBe('scheduled');
    await clock.set(HALFWAY);
    worker = await python.worker(WORKER);
    await expect.poll(() => taskState(db, sentinel), { timeout: 20_000 }).toBe('succeeded');
    const { started_at } = await db.one<{ started_at: Date }>('select started_at from durabo_test.attempts where task_id = $1', [sentinel]);
    expect(started_at.toISOString()).toBe(HALFWAY);
    expect(await taskState(db, id)).toBe('scheduled');
    expect(await runAt()).toBe(WAKE);

    // Past the wake time: the code after the sleep runs, once.
    await worker.terminate();
    await clock.advance(30 * 60_000 + 1_000);
    await python.worker(WORKER);
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    expect(await fxSummary(fx, id)).toEqual({ 'before/done@1': 1, 'after/done@3': 1 });
  });
});
