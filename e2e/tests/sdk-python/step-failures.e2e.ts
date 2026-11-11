// Step failures. A step's checkpoint is an envelope, {"ok": value} or {"error": error}. A failure
// the handler survives is checkpointed before its next durable operation or its completion, and a
// replay raises the same exception again (same class, args and attributes) without running the
// step, so the handler takes the branch it took the first time. Before, a replay after a sleep ran
// the failed step again, got "success", and mixed that with the history of the "caught" branch.
// A failure that ends the handler isn't checkpointed: the retry runs the step again.

import type { TestDb } from '../../fixtures/index.ts';
import { expect, test } from '../../fixtures/index.ts';
import { enqueue, fxSummary, taskRow, taskState } from './support.ts';

const WORKER = ['--queues', 'flow', '--lease', '10', '--concurrency', '2', '--poll', '0.1'];

interface CheckpointRow {
  readonly seq: number;
  readonly kind: string;
  readonly name: string;
  readonly value: unknown;
}

function checkpoints(db: TestDb, id: string): Promise<CheckpointRow[]> {
  return db.query<CheckpointRow>('select seq, kind, name, value from ripresa_v1.checkpoints($1) order by seq', [id]);
}

test.describe('python sdk: step failures', () => {
  for (const task of ['caught', 'caught_sync'] as const) {
    test(`a step failure the handler survives is raised again on replay, not run again (${task})`, { timeout: 60_000 }, async ({ db, fx, python }) => {
      await python.worker(WORKER);
      const id = await enqueue(db, 'flow', task, { secs: 0.3 });
      await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');

      const x = 'caught ValueError: the first call fails';
      const r = 'rejected o-1 (out of stock): order o-1: out of stock';
      expect(await taskRow(db, id)).toMatchObject({ result: { x, r, y: x }, epoch: '2' });
      // Each step ran once, in epoch 1: epoch 2 replayed the failures after the sleep.
      expect(await fxSummary(fx, id)).toEqual({ 'flaky/done@1': 1, 'rejects/done@1': 1 });
      const rows = await checkpoints(db, id);
      expect(rows.map((c) => `${c.seq} ${c.kind} ${c.name}`)).toEqual(['0 step flaky', '1 step rejects', '2 step branch', '3 sleep sleep']);
      expect(rows[0]?.value).toMatchObject({
        error: { type: 'ValueError', module: 'builtins', message: 'the first call fails', args: ['the first call fails'] },
      });
      expect(rows[1]?.value).toMatchObject({
        error: { type: 'OrderRejected', module: 'tasks', message: r.slice(r.indexOf('order ')), attrs: [['order_id', 'o-1'], ['reason', 'out of stock']] },
      });
      expect(rows[2]?.value).toEqual({ ok: x });
    });
  }

  test('a failure the handler survives on its last line is checkpointed before the completion', { timeout: 60_000 }, async ({ db, fx, python }) => {
    await python.worker(WORKER);
    const id = await enqueue(db, 'flow', 'caught_last', {});
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    expect(await taskRow(db, id)).toMatchObject({ result: 'caught' });
    expect(await fxSummary(fx, id)).toEqual({ 'fails/done@1': 1 });
    const rows = await checkpoints(db, id);
    expect(rows).toHaveLength(1);
    expect(rows[0]).toMatchObject({ seq: 0, kind: 'step', name: 'fails', value: { error: { type: 'ValueError', message: 'always' } } });
  });

  test('failures survived at once, then operations started at once, keep program order across the replay', { timeout: 60_000 }, async ({ db, fx, python }) => {
    await python.worker(WORKER);
    const id = await enqueue(db, 'flow', 'caught_gather', { secs: 0.3 });
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    expect(await taskRow(db, id)).toMatchObject({ result: ['ValueError: f1', 'ValueError: f2', 1, 1], epoch: '2' });
    expect(await fxSummary(fx, id)).toEqual({ 'f1/done@1': 1, 'f2/done@1': 1, 'x/done@1': 1, 'y/done@1': 1 });
    const rows = await checkpoints(db, id);
    expect(rows.map((c) => `${c.seq} ${c.name}`)).toEqual(['0 f1', '1 f2', '2 x', '3 y', '4 sleep']);
    expect(rows.slice(0, 4).map((c) => c.value)).toMatchObject([{ error: { args: ['f1'] } }, { error: { args: ['f2'] } }, { ok: 1 }, { ok: 1 }]);
  });

  test('a failure that ends the handler is not checkpointed: the retry runs the step again', { timeout: 60_000 }, async ({ db, fx, python }) => {
    await python.worker(WORKER);
    const id = await enqueue(db, 'flow', 'uncaught', {});
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    expect(await taskRow(db, id)).toMatchObject({ result: 'success', failures: 1 });
    expect(await fxSummary(fx, id)).toEqual({ 'flaky/done@1': 1, 'flaky/done@2': 1 });
    expect((await checkpoints(db, id)).map((c) => c.value)).toEqual([{ ok: 'success' }]);
  });

  test('a failure whose class a replay could not import is a StepError on the first run and the replay alike', { timeout: 60_000 }, async ({ db, fx, python }) => {
    const worker = await python.worker(WORKER);
    const id = await enqueue(db, 'flow', 'caught_local', {});
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    const first = 'StepError(tasks.caught_local.<locals>.LocalError, defined inside the handler) at epoch 1';
    const replay = first.replace('epoch 1', 'epoch 2');
    expect(await taskRow(db, id)).toMatchObject({ result: `${first} / ${replay}`, epoch: '2' });
    expect(await fxSummary(fx, id)).toEqual({ 'fails/done@1': 1 });
    const rows = await checkpoints(db, id);
    expect(rows[0]?.value).toMatchObject({
      error: { type: 'StepError', module: 'ripresa._errors', args: ['tasks.caught_local.<locals>.LocalError', 'defined inside the handler'] },
    });
    await worker.waitForLine(/WARNING ripresa\.worker: task \S+: step 'fails' failed with tasks\.caught_local\.<locals>\.LocalError, which a replay couldn't raise again/);
  });

  test('a recorded failure whose class is gone since quarantines the replay as nondeterministic', { timeout: 60_000 }, async ({ db, fx, python }) => {
    await python.worker(WORKER);
    const id = await enqueue(db, 'flow', 'caught', { secs: 3 });
    await expect.poll(async () => (await checkpoints(db, id)).map((c) => c.kind).at(-1), { timeout: 15_000 }).toBe('sleep');
    // While it sleeps, the class recorded for seq 0 disappears, as a class removed or renamed would.
    await db.query(`update ripresa.checkpoints set value = jsonb_set(value, '{error,type}', '"GoneError"') where task_id = $1 and seq = 0`, [id]);
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('quarantined');
    const row = await taskRow(db, id);
    // The exact reason (core contract, "Changing workflow code (E11)"): a divergence within one kind and
    // name has equal replayed and recorded, and the class goes into the message.
    expect(row.error).toEqual({
      type: 'nondeterminism', seq: 0, replayed: { kind: 'step', name: 'flaky' }, recorded: { kind: 'step', name: 'flaky' },
      message: "replay diverged at seq 0 (step 'flaky'): it failed with builtins.GoneError, which this code can't raise again (the class can't be imported)",
    });
    expect(await fxSummary(fx, id)).toEqual({ 'flaky/done@1': 1, 'rejects/done@1': 1 });
  });
});
