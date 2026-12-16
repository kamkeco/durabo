// The Python worker's scheduling and lifecycle: several queues, sync and async handlers, slot refill
// while another task in the batch blocks (docs/spec/research-faults.md, A17), ticking while busy,
// graceful shutdown, cancellation and retries.

import { expect, test } from '../../fixtures/index.ts';
import { waitUntil } from '../../support/wait.ts';
import { dbNow, enqueue, fxSummary, seconds, taskEffects, taskRow, taskState, waitForEffect } from './support.ts';

test.describe('python sdk: worker', () => {
  test('one worker serves several queues; sync handlers run in its thread pool', { timeout: 60_000 }, async ({ db, python }) => {
    await python.worker(['--queues', 'basic,other', '--concurrency', '2']);
    const a = await enqueue(db, 'basic', 'add_async', { a: 1, b: 2 });
    const s = await enqueue(db, 'other', 'add_sync', { a: 3, b: 4 });

    await expect.poll(() => taskState(db, a), { timeout: 15_000 }).toBe('succeeded');
    await expect.poll(() => taskState(db, s), { timeout: 15_000 }).toBe('succeeded');
    expect((await taskRow(db, a)).result).toEqual({ sum: 3, thread: 'MainThread' });
    expect((await taskRow(db, s)).result).toMatchObject({ sum: 7, thread: expect.stringMatching(/^durabo-handler/) });
  });

  // Python round 11, item 9: the batch claim is read from a log of the claims, each with the tasks it
  // took, not inferred from start times 300 ms apart, which a loaded machine exceeded (309 ms).
  test('free slots fill with one batch claim, and a freed slot is refilled at once', { timeout: 60_000 }, async ({ db, fx, python }) => {
    const sig = await db.one<{ args: string; result: string }>(
      "select pg_get_function_identity_arguments(p.oid) as args, pg_get_function_result(p.oid) as result from pg_proc p where p.oid = 'durabo_v1.claim'::regproc",
    );
    const names = sig.args.split(',').map((arg) => arg.trim().split(' ')[0]).join(', ');
    await db.query("create table public.claim_log (n bigserial primary key, took text[] not null)");
    await db.query(`alter function durabo_v1.claim(${sig.args}) rename to claim_unlogged`);
    await db.query(
      `create function durabo_v1.claim(${sig.args}) returns ${sig.result}
       language sql security definer set search_path = pg_catalog, durabo, pg_temp as $$
         with c as (select * from durabo_v1.claim_unlogged(${names})),
         logged as (insert into public.claim_log (took)
           select coalesce(array_agg(c.payload->>'name') filter (where c.task_id is not null), '{}') from c)
         select * from c $$`,
    );
    // Claimed in priority order: A blocks for 20 s, B and C take 0.5 s each.
    const a = await enqueue(db, 'slots', 'hold', { name: 'A', secs: 20 }, { priority: 10 });
    const b = await enqueue(db, 'slots', 'hold', { name: 'B', secs: 0.5 }, { priority: 5 });
    const c = await enqueue(db, 'slots', 'hold', { name: 'C', secs: 0.5 }, { priority: 0 });
    // A 5 s poll interval (4 s at the earliest, jittered): only the freed slot, not polling, can
    // explain a start of C within 3 s of B's end.
    await python.worker(['--queues', 'slots', '--concurrency', '2', '--poll', '5']);

    const bEnd = await waitForEffect(fx, b, 'B', { phase: 'end' });
    const cStart = await waitForEffect(fx, c, 'C', { phase: 'start' });
    const taking = (await db.query<{ took: string[] }>('select took from public.claim_log order by n'))
      .filter((call) => call.took.length > 0)
      .map((call) => [...call.took].sort());
    expect(taking).toEqual([['A', 'B'], ['C']]); // one claim filled both free slots; the freed one took C
    expect(seconds(bEnd.at, cStart.at)).toBeLessThan(3);
    expect(await taskEffects(fx, a)).toHaveLength(1); // A is still running
  });

  test("a busy worker still ticks every second: a dead worker's task is reaped while every slot is taken", { timeout: 60_000 }, async ({ db, fx, python }) => {
    const args = ['--queues', 'slots', '--lease', '2', '--concurrency', '1', '--poll', '0.2'];
    const workers = await Promise.all([python.worker(args), python.worker(args)]);
    const x = await enqueue(db, 'slots', 'hold', { name: 'X', secs: 30 });
    const y = await enqueue(db, 'slots', 'hold', { name: 'Y', secs: 30 });
    const yStart = await waitForEffect(fx, y, 'Y', { phase: 'start' });
    await waitForEffect(fx, x, 'X', { phase: 'start' });

    await workers.find((w) => w.pid === yStart.pid)?.kill();
    const killedAt = await dbNow(db);
    // The survivor is busy with X and never idles, so only its once-a-second tick can reap Y.
    // The lost lease is charged to the recovery budget (revised OI-14), and retried at once.
    await expect.poll(async () => (await taskRow(db, y)).losses, { timeout: 6_000 }).toBe(1);
    expect(seconds(killedAt, await dbNow(db))).toBeLessThanOrEqual(3.5);
    expect(await taskRow(db, y)).toMatchObject({ state: 'ready', failures: 0, losses: 1 });
    expect(await taskState(db, x)).toBe('running');
  });

  test('SIGTERM releases running tasks after the grace period without using an attempt', { timeout: 60_000 }, async ({ db, fx, python }) => {
    const id = await enqueue(db, 'slots', 'hold', { name: 'L', secs: 30, then_secs: 0.1 }, { max_attempts: 1 });
    const first = await python.worker(['--queues', 'slots', '--grace', '0.5']);
    await waitForEffect(fx, id, 'L', { phase: 'start' });

    expect(await first.terminate({ timeoutMs: 10_000 })).toMatchObject({ code: 0, forced: false });
    expect(first.output()).toMatch(/released for another worker/);
    expect(await taskRow(db, id)).toMatchObject({ state: 'ready', failures: 0 });
    const attempts = await db.query<{ outcome: string }>('select outcome from durabo_test.attempts where task_id = $1', [id]);
    expect(attempts).toEqual([{ outcome: 'released' }]);

    // max_attempts is 1: had the release counted as a failure, the task couldn't run again.
    await python.worker(['--queues', 'slots']);
    await expect.poll(() => taskState(db, id), { timeout: 15_000 }).toBe('succeeded');
    expect(await taskRow(db, id)).toMatchObject({ failures: 0, epoch: '2' });
    expect(await fxSummary(fx, id)).toEqual({ 'L/start@1': 1, 'L/start@2': 1, 'L/end@2': 1 });
  });

  test('cancelling a running task aborts its handler and acknowledges the cancellation', { timeout: 60_000 }, async ({ db, fx, python }) => {
    const worker = await python.worker(['--queues', 'slots', '--lease', '3']);
    const id = await enqueue(db, 'slots', 'hold', { name: 'K', secs: 30 });
    await waitForEffect(fx, id, 'K', { phase: 'start' });

    expect(await db.one<{ status: string }>('select durabo_v1.cancel($1) as status', [id])).toEqual({ status: 'cancel_requested' });
    // The next renewal (every lease / 3 = 1 s) sees the request.
    await expect.poll(() => taskState(db, id), { timeout: 5_000 }).toBe('cancelled');
    expect(await fxSummary(fx, id)).toEqual({ 'K/start@1': 1 });
    await worker.waitForLine(/task \S+ cancelled/);
  });

  test('a failing handler is retried, then fails; NonRetryable fails at once; both are logged', { timeout: 60_000 }, async ({ db, fx, python }) => {
    const worker = await python.worker(['--queues', 'basic']);
    const retried = await enqueue(db, 'basic', 'fails', {}, { max_attempts: 2, retry: { kind: 'fixed', delay_ms: 0 } });
    const fatal = await enqueue(db, 'basic', 'fails', { non_retryable: true }, { max_attempts: 2 });

    await expect.poll(() => taskState(db, retried), { timeout: 15_000 }).toBe('failed');
    await expect.poll(() => taskState(db, fatal), { timeout: 15_000 }).toBe('failed');
    expect(await fxSummary(fx, retried)).toEqual({ 'fails/done@1': 1, 'fails/done@2': 1 });
    expect(await fxSummary(fx, fatal)).toEqual({ 'fails/done@1': 1 });
    expect((await taskRow(db, retried)).error).toMatchObject({ type: 'RuntimeError', message: 'boom' });
    expect((await taskRow(db, fatal)).error).toMatchObject({ type: 'NonRetryable' });
    // The worker logs a failure after recording it, so the log can trail the task's state.
    await worker.waitForLine(/ERROR durabo\.worker: task \S+ failed for good on attempt 2/);
    const retry = /WARNING durabo\.worker: task \S+ failed on attempt 1; retry at [^\n]+:\nTraceback \(most recent call last\):\n[\s\S]*?\nRuntimeError: boom\n/;
    await waitUntil(() => (retry.test(worker.output()) ? true : undefined), 'the first failure and its traceback in the log', { timeoutMs: 10_000 });
  });

  // Astra's audit, PYA-S1: a stopped keeper's logging thread waited on its queue for good, so each
  // worker started and stopped in one process left one durabo-watchdog-log thread behind.
  test('workers started and stopped one after the other in one process leave no lease keeper thread behind', { timeout: 90_000 }, async ({ python }) => {
    const run = await python.run('restarts.py', ['3'], { timeoutMs: 80_000 });
    expect(run.code).toBe(0);
    const rounds = run.stdout.split('\n').filter((line) => line.startsWith('{')).map((line) => JSON.parse(line) as unknown);
    expect(rounds).toEqual([0, 1, 2].map((round) => ({ round, alive: {} })));
  });
});
