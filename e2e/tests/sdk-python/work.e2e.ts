// The user code a Python worker tracks, from the re-review: no outcome that ends an attempt
// (complete, fail, sleep) is written while work its handler started can still act; a step body its
// timeout gave up on can't keep the task renewed forever; a handler that runs on after its
// suspension ends the process a second later.

import { expect, test } from '../../fixtures/index.ts';
import { waitUntil } from '../../support/wait.ts';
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

test.describe('python sdk: the lease keeper', () => {
  test('a keeper thread that dies ends the process at once with status 71', { timeout: 60_000 }, async ({ db, fx, python }) => {
    // The renewer logs its first connection; this log handler raises then, killing that thread.
    const a = await python.worker([...WORKER, '--hostile-log', 'lease renewal connected'], { name: 'worker-a' });
    const id = await enqueue(db, 'work', 'pause', { secs: 5 });
    await waitForEffect(fx, id, 'pause', { phase: 'start', attempt: 1 });
    const status = await a.waitForExit({ timeoutMs: 10_000 });
    expect(status.code).toBe(71);
    expect(a.output()).toMatch(/the lease keeper's ripresa-renewer thread failed \(RuntimeError: hostile log handler: lease renewal connected\); ending the process \(exit status 71\)/);
  });

  test('a log handler that raises on the watchdog\'s messages can\'t stop it from ending the process', { timeout: 90_000 }, async ({ db, fx, python }) => {
    const a = await python.worker(['--queues', 'stuck', '--lease', '2', '--concurrency', '1', '--poll', '0.1', '--hostile-log', 'lease not renewed'], { name: 'worker-a' });
    const id = await enqueue(db, 'stuck', 'stuck_swallow', { secs: 30 });
    await waitForEffect(fx, id, 'work', { phase: 'start', attempt: 1 });
    // Every renew blocks on the task's row: the watchdog must abort the handler, which swallows
    // every cancellation, and end the process at the local deadline, logging or not.
    const blocker = await db.session();
    await blocker.query('begin');
    await blocker.query('select 1 from ripresa.tasks where id = $1 for update', [id]);
    const { rows } = await blocker.query<{ expires_at: Date }>('select expires_at from ripresa.leases where task_id = $1', [id]);
    const status = await a.waitForExit({ timeoutMs: 10_000 });
    const exitedAt = Date.now();
    await blocker.query('rollback');
    expect(status.code).toBe(EXIT_STUCK_HANDLER);
    expect(exitedAt).toBeLessThan((rows[0]?.expires_at.getTime() ?? 0) + 1_000);
    expect(a.output()).toMatch(/still running at its local lease deadline/);
  });

  test("with stuck_handler='warn', a worker stopped while work a handler started runs on returns at the lease deadline", { timeout: 90_000 }, async ({ db, fx, python }) => {
    const a = await python.worker(['--queues', 'stuck', '--lease', '2', '--concurrency', '1', '--poll', '0.1', '--grace', '0.3', '--stuck-handler', 'warn'], { name: 'worker-a' });
    const id = await enqueue(db, 'stuck', 'escaped', { secs: 30, via: 'task' });
    await waitForEffect(fx, id, 'work', { phase: 'beat', attempt: 1 });
    const stopped = await a.terminate({ timeoutMs: 15_000 });
    expect(stopped).toMatchObject({ code: 0, forced: false });
    expect(a.output()).toMatch(/its outcome isn't reported: .*work its handler started still runs at the lease deadline/);
    expect(a.output()).toMatch(/user code of 1 attempts still runs at their local lease deadline; stopping without it \(stuck_handler='warn'\)/);
    expect(a.output()).not.toMatch(/released for another worker/);
  });
});

test.describe('python sdk: payload decoding', () => {
  test("a payload validator that blocks past the lease is the attempt's code: the process ends first", { timeout: 60_000 }, async ({ db, fx, python }) => {
    const a = await python.worker(WORKER, { name: 'worker-a' });
    const effect = `slow-validator-${Date.now()}`;
    const id = await enqueue(db, 'work', 'slow_payload', { effect, secs: 6 });
    await waitUntil(async () => (await fx.entries(effect, { phase: 'started' }))[0], 'the validator started', { timeoutMs: 10_000, intervalMs: 20 });
    // Renewals now block on the task's row, as on a partitioned network.
    const blocker = await db.session();
    await blocker.query('begin');
    await blocker.query('select 1 from ripresa.tasks where id = $1 for update', [id]);
    const status = await a.waitForExit({ timeoutMs: 15_000 });
    await blocker.query('rollback');
    expect(status.code).toBe(EXIT_STUCK_HANDLER);
    expect(a.output()).toMatch(/still running at its local lease deadline/);
    expect((await fx.entries(effect, { phase: '*' })).map((e) => e.phase)).toEqual(['started']);
  });

  for (const task of ['slow_result', 'slow_result_sync']) {
    test(`a result serializer that blocks past the lease is the attempt's code: the process ends first (${task})`, { timeout: 60_000 }, async ({ db, fx, python }) => {
      const a = await python.worker(WORKER, { name: 'worker-a' });
      const effect = `slow-serializer-${task}-${Date.now()}`;
      const id = await enqueue(db, 'work', task, { effect, secs: 6 });
      await waitUntil(async () => (await fx.entries(effect, { phase: 'started' }))[0], 'the serializer started', { timeoutMs: 10_000, intervalMs: 20 });
      // Renewals now block on the task's row, as on a partitioned network.
      const blocker = await db.session();
      await blocker.query('begin');
      await blocker.query('select 1 from ripresa.tasks where id = $1 for update', [id]);
      const status = await a.waitForExit({ timeoutMs: 15_000 });
      await blocker.query('rollback');
      expect(status.code).toBe(EXIT_STUCK_HANDLER);
      expect(a.output()).toMatch(/still running at its local lease deadline/);
      expect((await fx.entries(effect, { phase: '*' })).map((e) => e.phase)).toEqual(['started']);
    });
  }
});
