// The Python worker's scheduling and lifecycle: sync and async handlers, slot refill (Absurd #137
// left free slots idle behind a blocked batch), graceful shutdown, cancellation and retries.

import { expect, test } from '../../fixtures/index.ts';
import { createFx, dbNow, enqueue, fxRows, fxSummary, seconds, taskRow, taskState, waitForFx } from './support.ts';

test.describe('python sdk: worker', () => {
  test('one worker serves several queues; sync handlers run in its thread pool', { timeout: 60_000 }, async ({ db, python }) => {
    await python.worker(['--queues', 'basic,other', '--concurrency', '2']);
    const a = await enqueue(db, 'basic', 'add_async', { a: 1, b: 2 });
    const s = await enqueue(db, 'other', 'add_sync', { a: 3, b: 4 });

    await expect.poll(() => taskState(db, a), { timeout: 15_000 }).toBe('succeeded');
    await expect.poll(() => taskState(db, s), { timeout: 15_000 }).toBe('succeeded');
    expect((await taskRow(db, a)).result).toEqual({ sum: 3, thread: 'MainThread' });
    expect((await taskRow(db, s)).result).toMatchObject({ sum: 7, thread: expect.stringMatching(/^ripresa-handler/) });
  });

  test('free slots fill with one batch claim, and a freed slot is refilled at once', { timeout: 60_000 }, async ({ db, python }) => {
    await createFx(db);
    // Claimed in priority order: A blocks for 20 s, B and C take 0.5 s each.
    const a = await enqueue(db, 'slots', 'hold', { name: 'A', secs: 20 }, { priority: 10 });
    const b = await enqueue(db, 'slots', 'hold', { name: 'B', secs: 0.5 }, { priority: 5 });
    const c = await enqueue(db, 'slots', 'hold', { name: 'C', secs: 0.5 }, { priority: 0 });
    // A 5 s poll interval: only the freed slot, not polling, can explain a fast start of C.
    await python.worker(['--queues', 'slots', '--concurrency', '2', '--poll', '5']);

    const aStart = await waitForFx(db, a, { step: 'A', what: 'start' });
    const bStart = await waitForFx(db, b, { step: 'B', what: 'start' });
    const bEnd = await waitForFx(db, b, { step: 'B', what: 'end' });
    const cStart = await waitForFx(db, c, { step: 'C', what: 'start' });
    expect(Math.abs(seconds(aStart.t, bStart.t))).toBeLessThan(0.3);
    expect(seconds(bEnd.t, cStart.t)).toBeLessThan(0.5);
    expect(await fxRows(db, a)).toHaveLength(1); // A is still running
  });

  test("a busy worker still ticks every second: a dead worker's task is reaped while every slot is taken", { timeout: 60_000 }, async ({ db, python }) => {
    await createFx(db);
    const args = ['--queues', 'slots', '--lease', '2', '--concurrency', '1', '--poll', '0.2'];
    const workers = await Promise.all([python.worker(args), python.worker(args)]);
    const x = await enqueue(db, 'slots', 'hold', { name: 'X', secs: 30 });
    const y = await enqueue(db, 'slots', 'hold', { name: 'Y', secs: 30 });
    const yStart = await waitForFx(db, y, { step: 'Y', what: 'start' });
    await waitForFx(db, x, { step: 'X', what: 'start' });

    workers.find((w) => w.pid === yStart.pid)?.kill();
    const killedAt = await dbNow(db);
    // The survivor is busy with X and never idles, so only its once-a-second tick can reap Y.
    await expect.poll(async () => (await taskRow(db, y)).failures, { timeout: 6_000 }).toBe(1);
    expect(seconds(killedAt, await dbNow(db))).toBeLessThanOrEqual(3.5);
    expect(await taskRow(db, y)).toMatchObject({ state: 'ready', failures: 1 });
    expect(await taskState(db, x)).toBe('running');
  });

  test('SIGTERM releases running tasks after the grace period without using an attempt', { timeout: 60_000 }, async ({ db, python }) => {
    await createFx(db);
    const id = await enqueue(db, 'slots', 'hold', { name: 'L', secs: 30, then_secs: 0.1 }, { max_attempts: 1 });
    const first = await python.worker(['--queues', 'slots', '--grace', '0.5']);
    await waitForFx(db, id, { step: 'L', what: 'start' });

    const exit = await first.stop(10_000);
    expect(exit).toEqual({ code: 0, signal: null });
    expect(first.output()).toMatch(/released for another worker/);
    expect(await taskRow(db, id)).toMatchObject({ state: 'ready', failures: 0 });
    const attempts = await db.query<{ outcome: string }>('select outcome from ripresa.attempts where task_id = $1', [id]);
    expect(attempts).toEqual([{ outcome: 'released' }]);

    // max_attempts is 1: had the release counted as a failure, the task couldn't run again.
    await python.worker(['--queues', 'slots']);
    await expect.poll(() => taskState(db, id), { timeout: 15_000 }).toBe('succeeded');
    expect(await taskRow(db, id)).toMatchObject({ failures: 0, epoch: '2' });
    expect(await fxSummary(db, id)).toEqual({ 'L/start@1': 1, 'L/start@2': 1, 'L/end@2': 1 });
  });

  test('cancelling a running task aborts its handler and acknowledges the cancellation', { timeout: 60_000 }, async ({ db, python }) => {
    await createFx(db);
    const worker = await python.worker(['--queues', 'slots', '--lease', '3']);
    const id = await enqueue(db, 'slots', 'hold', { name: 'K', secs: 30 });
    await waitForFx(db, id, { step: 'K', what: 'start' });

    expect(await db.one<{ status: string }>('select ripresa_v1.cancel($1) as status', [id])).toEqual({ status: 'cancel_requested' });
    // The next renewal (every lease / 3 = 1 s) sees the request.
    await expect.poll(() => taskState(db, id), { timeout: 5_000 }).toBe('cancelled');
    expect(await fxSummary(db, id)).toEqual({ 'K/start@1': 1 });
    await worker.waitForOutput(/task \S+ cancelled/);
  });

  test('a failing handler is retried, then fails; NonRetryable fails at once; both are logged', { timeout: 60_000 }, async ({ db, python }) => {
    await createFx(db);
    const worker = await python.worker(['--queues', 'basic']);
    // The task's defaults: max_attempts 2, retry fixed 0.
    const retried = await enqueue(db, 'basic', 'fails', {}, { max_attempts: 2, retry: { kind: 'fixed', delay_ms: 0 } });
    const fatal = await enqueue(db, 'basic', 'fails', { non_retryable: true }, { max_attempts: 2 });

    await expect.poll(() => taskState(db, retried), { timeout: 15_000 }).toBe('failed');
    await expect.poll(() => taskState(db, fatal), { timeout: 15_000 }).toBe('failed');
    expect(await fxSummary(db, retried)).toEqual({ 'fails/exec@1': 1, 'fails/exec@2': 1 });
    expect(await fxSummary(db, fatal)).toEqual({ 'fails/exec@1': 1 });
    expect((await taskRow(db, retried)).error).toMatchObject({ type: 'RuntimeError', message: 'boom' });
    expect((await taskRow(db, fatal)).error).toMatchObject({ type: 'NonRetryable' });
    expect(worker.output()).toMatch(/WARNING ripresa\.worker: task \S+ failed on attempt 1 \(RuntimeError: boom\); retry at/);
    expect(worker.output()).toMatch(/ERROR ripresa\.worker: task \S+ failed for good on attempt 2/);
  });
});
