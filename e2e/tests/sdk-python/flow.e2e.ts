// Control flow and replay in the Python SDK: suspensions that user code can't swallow (Absurd's
// e13 "swallow" probe, research/opus/bench/e13_misc.py), and step identities by sequence number.

import { expect, test } from '../../fixtures/index.ts';
import { createFx, enqueue, fxRows, fxSummary, seconds, taskRow, taskState } from './support.ts';

const WORKER = ['--queues', 'flow', '--lease', '2', '--concurrency', '2', '--poll', '0.1'];

test.describe('python sdk: control flow', () => {
  for (const task of ['swallow', 'swallow_sync']) {
    test(`except Exception around ctx.sleep can't fail the task or run the next step early (${task})`, { timeout: 60_000 }, async ({ db, python }) => {
      await createFx(db);
      await python.worker(WORKER);
      const id = await enqueue(db, 'flow', task, { secs: 2 });

      await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');

      // No "swallowed" row: the suspension went past `except Exception`. t0 ran once, before.
      expect(await fxSummary(db, id)).toEqual({ 't0/exec@1': 1, 'after/exec@2': 1 });
      const rows = await fxRows(db, id);
      const t0 = rows.find((r) => r.step === 't0');
      const after = rows.find((r) => r.step === 'after');
      if (!t0 || !after) throw new Error('missing fx rows');
      expect(seconds(t0.t, after.t)).toBeGreaterThan(1.99);
      expect(await taskRow(db, id)).toMatchObject({ failures: 0, result: 'done' });
    });
  }

  test('after a suspension, every further durable call raises without running anything', { timeout: 60_000 }, async ({ db, python }) => {
    await createFx(db);
    await python.worker(WORKER);
    const id = await enqueue(db, 'flow', 'swallow_base', { secs: 1 });

    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');

    // The handler caught BaseException around the sleep and called a step: the step didn't run
    // in attempt 1. It ran once, in attempt 2, after the sleep.
    expect(await fxSummary(db, id)).toEqual({ 't0/exec@1': 1, 'caught/exec@1': 1, 'after/exec@2': 1 });
    expect(await taskRow(db, id)).toMatchObject({ failures: 0, result: 'done' });
  });

  test('a replay that meets another step at a seq quarantines the task with the difference', { timeout: 60_000 }, async ({ db, python }) => {
    await createFx(db);
    const worker = await python.worker(WORKER);
    const id = await enqueue(db, 'flow', 'diverge', { secs: 0.2 });

    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('quarantined');

    expect((await taskRow(db, id)).error).toMatchObject({
      type: 'Nondeterminism',
      seq: 0,
      replayed: { kind: 'step', name: 'b' },
      recorded: { kind: 'step', name: 'a', value: 1 },
    });
    await worker.waitForOutput(/ERROR ripresa\.worker: task \S+ quarantined: replay diverged at seq 0/);
    const attempts = await db.query<{ outcome: string }>('select outcome from ripresa.attempts where task_id = $1 order by epoch', [id]);
    expect(attempts.map((a) => a.outcome)).toEqual(['suspended', 'quarantined']);
  });

  test('a step retries in-process by its own policy, and its timeout fails an attempt', { timeout: 60_000 }, async ({ db, python }) => {
    await createFx(db);
    const worker = await python.worker(WORKER);
    const id = await enqueue(db, 'flow', 'retrying', {}, { max_attempts: 1 });

    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');

    expect(await taskRow(db, id)).toMatchObject({ failures: 0, result: { flaky: 3, timed_out: true } });
    expect(await fxSummary(db, id)).toEqual({ 'flaky/exec@1': 3, 'hangs/start@1': 2 });
    expect(worker.output()).toMatch(/step 'flaky' failed \(attempt 1 of 3\): ConnectionError: attempt 1 failed; retrying in 0\.10 s/);
    expect(worker.output()).toMatch(/step 'hangs' failed \(attempt 1 of 2\): StepTimeout/);
  });

  test('sleep_until wakes at the absolute time on the database clock', { timeout: 60_000 }, async ({ db, python }) => {
    await createFx(db);
    await python.worker(WORKER);
    const { at } = await db.one<{ at: Date }>("select clock_timestamp() + interval '2 seconds' as at");
    const id = await enqueue(db, 'flow', 'until', { at: at.toISOString() });

    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');

    const after = (await fxRows(db, id)).find((r) => r.step === 'after');
    expect(after?.t.getTime()).toBeGreaterThanOrEqual(at.getTime());
    expect(await fxSummary(db, id)).toEqual({ 'before/exec@1': 1, 'after/exec@2': 1 });
  });

  test('a replay prefetches checkpoints in pages and runs none of them again', { timeout: 60_000 }, async ({ db, python }) => {
    await createFx(db);
    const worker = await python.worker([...WORKER, '--page', '50', '--debug']);
    const id = await enqueue(db, 'flow', 'many_steps', { n: 120 });

    await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('succeeded');

    expect(await taskRow(db, id)).toMatchObject({ result: { total: 7140, last: 1 } });
    expect(await fxSummary(db, id)).toEqual({ 's/exec@1': 120, 'last/exec@2': 1 });
    // 121 checkpoints (120 steps and the sleep) replayed in pages of 50: 50, 50, 21.
    const pages = [...worker.output().matchAll(new RegExp(`task ${id}: loaded (\\d+) checkpoints after seq (-?\\d+)`, 'g'))];
    expect(pages.map((m) => `${m[1]}@${m[2]}`)).toEqual(['0@-1', '50@-1', '50@49', '21@99']);
  });

  test('repeated step names get distinct identities, across a replay', { timeout: 60_000 }, async ({ db, python }) => {
    await createFx(db);
    await python.worker(WORKER);
    const id = await enqueue(db, 'flow', 'repeat', { secs: 0.3 });

    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');

    // Two x steps, a sleep (seq 2) that forces a replay, then a third x.
    expect((await taskRow(db, id)).result).toEqual([1, 2, 3]);
    const keys = (await fxRows(db, id)).map((r) => r.value);
    expect(keys).toEqual([`${id}:0:x`, `${id}:1:x`, `${id}:3:x`]);
    const checkpoints = await db.query<{ seq: number; kind: string; name: string }>(
      'select seq, kind, name from ripresa_v1.checkpoints($1)',
      [id],
    );
    expect(checkpoints.map((c) => `${c.seq}:${c.kind}:${c.name}`)).toEqual(['0:step:x', '1:step:x', '2:sleep:sleep', '3:step:x']);
  });
});
