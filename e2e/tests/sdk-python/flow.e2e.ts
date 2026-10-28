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
