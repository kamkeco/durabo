// The user code a Python worker tracks, from the re-review: no outcome that ends an attempt
// (complete, fail, sleep) is written while work its handler started can still act; a step body its
// timeout gave up on can't keep the task renewed forever; a handler that runs on after its
// suspension ends the process a second later.

import { expect, test } from '../../fixtures/index.ts';
import { enqueue, fxSummary, taskEffects, taskRow, taskState, waitForEffect } from './support.ts';

const WORKER = ['--queues', 'work', '--lease', '2', '--concurrency', '2', '--poll', '0.1'];
const EXIT_STUCK_HANDLER = 70;

test.describe('python sdk: tracked work', () => {
  test('a short sleep waits for a task its handler started and never awaited', { timeout: 60_000 }, async ({ db, fx, python }) => {
    await python.worker(WORKER);
    const id = await enqueue(db, 'work', 'escape_sleep', {});
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    const effects = await taskEffects(fx, id);
    const late = effects.find((e) => e.effect.endsWith('/late'));
    const after = effects.find((e) => e.effect.endsWith('/after'));
    if (!late || !after) throw new Error('missing effects');
    expect(late.attempt).toBe(1);
    expect(after.attempt).toBe(2);
    // The late effect landed before the sleep was written, so before the next attempt could start.
    const sleep = await db.one<{ created_at: Date }>("select created_at from ripresa.checkpoints where task_id = $1 and kind = 'sleep'", [id]);
    expect(late.at.getTime()).toBeLessThanOrEqual(sleep.created_at.getTime());
    expect(await taskRow(db, id)).toMatchObject({ result: 2, failures: 0 });
  });

  for (const task of ['escape_complete', 'escape_empty_context']) {
    test(`a completion waits for the tasks its handler started, however they were created (${task})`, { timeout: 60_000 }, async ({ db, fx, python }) => {
      await python.worker(WORKER);
      const id = await enqueue(db, 'work', task, {});
      await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
      const late = await waitForEffect(fx, id, 'late');
      const row = await db.one<{ finished_at: Date }>('select finished_at from ripresa.tasks where id = $1', [id]);
      expect(late.at.getTime()).toBeLessThanOrEqual(row.finished_at.getTime());
      expect(await taskRow(db, id)).toMatchObject({ result: 'done', epoch: '1' });
    });
  }

  test('a step failure caught while the sleep waits for it is checkpointed before the sleep', { timeout: 60_000 }, async ({ db, fx, python }) => {
    await python.worker(WORKER);
    const id = await enqueue(db, 'work', 'failure_while_waiting', {});
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    expect(await taskRow(db, id)).toMatchObject({ result: 'caught background step failed', epoch: '2' });
    // The step ran once: epoch 2 replayed its failure.
    expect(await fxSummary(fx, id)).toEqual({ 'bg/done@1': 1 });
    const rows = await db.query<{ seq: number; name: string; value: unknown }>(
      'select seq, name, value from ripresa_v1.checkpoints($1) order by seq',
      [id],
    );
    expect(rows.map((r) => `${r.seq} ${r.name}`)).toEqual(['0 bg', '1 sleep']);
    expect(rows[0]?.value).toMatchObject({ error: { type: 'ValueError', message: 'background step failed' } });
  });

  test('a step body its timeout gave up on keeps the completion waiting, unrenewed, until the process ends at the deadline', { timeout: 90_000 }, async ({ db, fx, python }) => {
    const a = await python.worker(WORKER, { name: 'worker-a' });
    const id = await enqueue(db, 'work', 'hanging_timeout', {});
    await waitForEffect(fx, id, 'body', { phase: 'start', attempt: 1 });
    const status = await a.waitForExit({ timeoutMs: 15_000 });
    expect(status.code).toBe(EXIT_STUCK_HANDLER);
    expect(a.output()).toMatch(new RegExp(`task ${id} \\(epoch 1\\): user code of this attempt is still running at its local lease deadline`));
    // No outcome was written: the lease expired, and another worker ran the task again.
    expect((await taskRow(db, id)).state).not.toBe('succeeded');
    await python.worker(WORKER, { name: 'worker-b' });
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    expect(await taskRow(db, id)).toMatchObject({ result: 'returned at epoch 2', epoch: '2' });
  });

  test('a handler still running a second after its suspension ends the process', { timeout: 90_000 }, async ({ db, fx, python }) => {
    const a = await python.worker(WORKER, { name: 'worker-a' });
    const id = await enqueue(db, 'work', 'linger_after_sleep', {});
    const caught = await waitForEffect(fx, id, 'caught');
    const status = await a.waitForExit({ timeoutMs: 10_000 });
    expect(status.code).toBe(EXIT_STUCK_HANDLER);
    expect(a.output()).toMatch(/still running 1 s after the engine let go of its attempt \(it suspended\)/);
    await python.worker(WORKER, { name: 'worker-b' });
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    // It never got to its late effect; the process ended about a second after the suspension.
    expect(await fxSummary(fx, id)).toEqual({ 'caught/done@1': 1 });
    expect(caught.attempt).toBe(1);
  });
});
