// The TypeScript SDK's worker loop: batch claims and slot refill, graceful shutdown, several queues,
// tasks from SQL, cancellation, failures and their reports, the busy tick, idle waits and a claim's
// give-up row.

import { expect } from '../../fixtures/index.ts';
import { fakeNowEnv, setFakeNow } from '../../support/clock.ts';
import { attempts, enqueue, fxSummary, taskRow, taskState, test, waitForEffect, wrapClaim } from './support.ts';

test.describe('typescript sdk: workers', () => {
  test('free slots are filled with one batch claim, and a freed slot is refilled at once', { timeout: 60_000 }, async ({ db, fx, typescript }) => {
    const long = await enqueue(db, 'slots', 'hold', { ms: 20_000, name: 'long' }, { priority: 2 });
    const short = await enqueue(db, 'slots', 'hold', { ms: 1_500, name: 'short' }, { priority: 1 });
    // Each claimed row has its own fence time since the hot path: count the rows of each claim call.
    await wrapClaim(db, { log: 'public.claim_calls' });
    await typescript.worker(['--queues', 'slots', '--concurrency', '2', '--poll', '5000', '--lease', '10000']);
    await waitForEffect(fx, long, 'long', { phase: 'start' });
    await waitForEffect(fx, short, 'short', { phase: 'start' });
    const calls = await db.query<{ n: number }>('select n from public.claim_calls where n > 0 order by at');
    expect(calls[0]?.n).toBe(2); // one claim statement took both

    const third = await enqueue(db, 'slots', 'hold', { ms: 100, name: 'third' }); // no free slot yet
    const freed = await waitForEffect(fx, short, 'short', { phase: 'end' });
    const refilled = await waitForEffect(fx, third, 'third', { phase: 'start' });
    // Well under the 5 s poll interval: the freed slot woke the claim loop.
    expect(refilled.at.getTime() - freed.at.getTime()).toBeLessThan(1_000);
    expect(await taskState(db, long)).toBe('running');
  });

  test('graceful shutdown releases leases without using attempts', { timeout: 60_000 }, async ({ db, fx, typescript }) => {
    const ids = [await enqueue(db, 'slots', 'hold', { ms: 60_000, thenMs: 50 }), await enqueue(db, 'slots', 'hold', { ms: 60_000, thenMs: 50 })];
    const worker = await typescript.worker(['--queues', 'slots', '--concurrency', '2', '--grace', '1000']);
    for (const id of ids) await waitForEffect(fx, id, 'hold', { phase: 'start' });

    const exit = await worker.terminate({ timeoutMs: 15_000 });
    expect(exit).toMatchObject({ forced: false, code: 0 });
    expect(worker.output()).toMatch(/stopping: no more claims; 2 running handlers get 1 s/);
    expect(worker.output().match(/released for another worker \(shutdown\)/g)).toHaveLength(2);
    for (const id of ids) {
      expect(await taskRow(db, id)).toMatchObject({ state: 'ready', failures: 0 });
      expect(await attempts(db, id)).toEqual([{ epoch: 1, outcome: 'released' }]);
    }
    expect((await db.one<{ draining: boolean }>('select draining from ripresa.workers')).draining).toBe(true);

    await typescript.worker(['--queues', 'slots', '--concurrency', '2']);
    for (const id of ids) await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    for (const id of ids) expect(await taskRow(db, id)).toMatchObject({ failures: 0, epoch: '2' });
  });

  test('a task enqueued from SQL runs on a TypeScript worker serving several queues', { timeout: 60_000 }, async ({ db, typescript }) => {
    await typescript.worker(['--queues', 'basic,slots', '--concurrency', '2']);
    const sum = (await db.one<{ task_id: string }>(`select task_id from ripresa_v1.enqueue('basic', 'add', '{"a": 2, "b": 3}')`)).task_id;
    const held = await enqueue(db, 'slots', 'hold', { ms: 50 });
    await expect.poll(() => taskState(db, sum), { timeout: 20_000 }).toBe('succeeded');
    await expect.poll(() => taskState(db, held), { timeout: 20_000 }).toBe('succeeded');
    expect((await taskRow(db, sum)).result).toEqual({ sum: 5 });
    const info = await db.one<{ queues: string[]; sdk: string; capabilities: Array<{ task: string; version: number }> }>('select queues, sdk, capabilities from ripresa.workers');
    expect(info).toMatchObject({ queues: ['basic', 'slots'], sdk: 'ripresa-typescript/0.0.1' });
    expect(info.capabilities.map((c) => `${c.task}@${c.version}`)).toContain('add@1');
  });

  test('cancelling a running task aborts its handler through the AbortSignal and acknowledges it', { timeout: 60_000 }, async ({ db, fx, typescript }) => {
    const worker = await typescript.worker(['--queues', 'basic']);
    const id = await enqueue(db, 'basic', 'cancellable', {});
    await waitForEffect(fx, id, 'wait', { phase: 'start' });
    expect((await db.one<{ status: string }>('select ripresa_v1.cancel($1) as status', [id])).status).toBe('cancel_requested');

    await expect.poll(() => taskState(db, id), { timeout: 10_000 }).toBe('cancelled');
    const aborted = await waitForEffect(fx, id, 'wait', { phase: 'cancelled' });
    expect(aborted.detail).toEqual({ reason: 'Cancelled' });
    expect(await fxSummary(fx, id)).toEqual({ 's1/done@1': 1, 'wait/start@1': 1, 'wait/cancelled@1': 1 });
    expect(await attempts(db, id)).toEqual([{ epoch: 1, outcome: 'cancelled' }]);
    await worker.waitForLine(/INFO ripresa\.worker: cancellation requested for task \S+; aborting its handler/);
    await worker.waitForLine(/INFO ripresa\.worker: task \S+ cancelled/);
  });

  test('failures: retried, non-retryable, unstorable error reports and oversized results', { timeout: 60_000 }, async ({ db, fx, typescript }) => {
    const worker = await typescript.worker(['--queues', 'basic', '--concurrency', '4']);
    const retried = await enqueue(db, 'basic', 'fails', {}, { max_attempts: 2, retry: { kind: 'fixed', delay_ms: 0 } });
    const nonRetryable = await enqueue(db, 'basic', 'fails', { nonRetryable: true }, { max_attempts: 5 });
    const badError = await enqueue(db, 'basic', 'bad_error', {}, { max_attempts: 5 });
    const huge = await enqueue(db, 'basic', 'huge_result', {}, { max_attempts: 5 });
    for (const id of [retried, nonRetryable, badError, huge]) await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('failed');

    expect(await taskRow(db, retried)).toMatchObject({ failures: 2, error: { type: 'Error', message: 'boom' } });
    expect(await fxSummary(fx, nonRetryable)).toEqual({ 'fails/done@1': 1 });
    expect(await taskRow(db, nonRetryable)).toMatchObject({ failures: 1, error: { type: 'NonRetryableError', message: 'this payload can never work' } });
    const report = (await taskRow(db, badError)).error as { type: string; message: string };
    expect(report.type).toBe('NonRetryableError');
    expect(report.message).toMatch(/^nul\uFFFDhere (😀)+…$/u);
    expect(await taskRow(db, badError)).toMatchObject({ failures: 1 });
    expect(await taskRow(db, huge)).toMatchObject({ failures: 1, error: { type: 'value_profile', message: expect.stringMatching(/^result: must be at most 1048576 bytes/) } });
    // Logged with type and message (logging.e2e.ts checks the bounds and what's never logged).
    expect(worker.output()).toMatch(/WARN ripresa\.worker: task \S+ failed on attempt 1 \(Error: boom\); retry at/);
    expect(worker.output()).toMatch(/ERROR ripresa\.worker: task \S+ failed for good on attempt 2: Error: boom \{/);
  });

  test('an error whose getters or proxy traps throw is still reported: the task fails with it, not lease_expired', { timeout: 60_000 }, async ({ db, typescript }) => {
    const worker = await typescript.worker(['--queues', 'basic', '--concurrency', '5']);
    const expected: Record<string, { type: string; message: string }> = {
      stack: { type: 'Error', message: 'hostile' },
      message: { type: 'Error', message: 'Error' },
      name: { type: 'Error', message: 'hostile' },
      cause: { type: 'Error', message: 'hostile' },
      proxy: { type: 'object', message: 'object' },
    };
    const ids: Record<string, string> = {};
    for (const property of Object.keys(expected)) ids[property] = await enqueue(db, 'basic', 'hostile', { property }, { max_attempts: 1 });
    for (const [property, id] of Object.entries(ids)) {
      await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('failed');
      const row = await taskRow(db, id);
      expect(row.error, property).toMatchObject(expected[property] as object);
      expect((await attempts(db, id))[0]?.outcome, property).toBe('failed');
    }
    expect(worker.output()).not.toMatch(/reporting it failed too|getter blew up|trap/);
    expect(worker.running).toBe(true);
  });

  test('a worker reruns engine calls aborted by 40001 or 40P01, and turns rejected input into a ValueProfileError', { timeout: 60_000 }, async ({ db, typescript }) => {
    // A trigger raises `code` on the first `times` inserts into a table, counting every insert.
    const inject = async (table: string, code: string, times: number, message = 'injected'): Promise<void> => {
      await db.query(`create sequence if not exists public.rp_${table}`);
      await db.query(`create or replace function public.rp_${table}() returns trigger language plpgsql as $$
        begin
          if nextval('public.rp_${table}') <= ${times} then raise exception '${message}' using errcode = '${code}'; end if;
          return new;
        end $$`);
      await db.query(`create or replace trigger rp_${table} before insert on ripresa.${table} for each row execute function public.rp_${table}()`);
    };
    const inserts = async (table: string): Promise<number> => Number((await db.one<{ n: string }>(`select last_value as n from public.rp_${table}`)).n);
    await inject('attempts', '40P01', 1); // the claim's
    await inject('checkpoints', '40001', 1); // the step's
    const worker = await typescript.worker(['--queues', 'basic']);
    const id = await enqueue(db, 'basic', 'add', { a: 2, b: 3 });
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    expect(await taskRow(db, id)).toMatchObject({ result: { sum: 5 }, failures: 0 });
    expect([await inserts('attempts'), await inserts('checkpoints')]).toEqual([2, 2]);
    expect(worker.output()).toMatch(/database call aborted \(SQLSTATE 40P01\); rerunning it/);
    expect(worker.output()).toMatch(/database call aborted \(SQLSTATE 40001\); rerunning it/);

    // Now every checkpoint is rejected as invalid input: a ValueProfileError, so no retry.
    await inject('checkpoints', '22023', 1_000_000, 'p_value: rejected for the test');
    const bad = await enqueue(db, 'basic', 'add', { a: 1, b: 1 }, { max_attempts: 3 });
    await expect.poll(() => taskState(db, bad), { timeout: 20_000 }).toBe('failed');
    expect(await taskRow(db, bad)).toMatchObject({ failures: 1, error: { type: 'value_profile', message: 'p_value: rejected for the test' } });
  });

  test('a worker whose slots are all busy still ticks: an expired lease is reaped', { timeout: 60_000 }, async ({ db, fx, typescript }) => {
    const busy = await enqueue(db, 'slots', 'hold', { ms: 30_000 });
    await typescript.worker(['--queues', 'slots', '--concurrency', '1']);
    await waitForEffect(fx, busy, 'hold', { phase: 'start' });
    // Another worker claims a task with a 1 s lease and vanishes.
    const orphan = await enqueue(db, 'other', 'job', {}, { max_attempts: 3, retry: { kind: 'fixed', delay_ms: 60_000 } });
    await db.query(`select * from ripresa_v1.claim(gen_random_uuid(), 'other', '[{"task": "job", "version": 1}]', 1, 1000)`);
    // Reaped as a loss of the recovery budget (revised OI-14), retried at once whatever the policy's
    // 60 s delay, and nobody serves 'other', so it stays ready.
    await expect.poll(async () => (await taskRow(db, orphan)).losses, { timeout: 10_000 }).toBe(1);
    expect(await taskRow(db, orphan)).toMatchObject({ state: 'ready', failures: 0 });
    expect(await attempts(db, orphan)).toEqual([{ epoch: 1, outcome: 'lost' }]);
    expect(await taskState(db, busy)).toBe('running');
  });

  test("idle waits come from tick's report, on the database clock", { timeout: 60_000 }, async ({ db, typescript }) => {
    // The worker's clock is frozen in 2020 (ripresa.fake_now); the next task is due a minute later.
    const at = '2020-01-01T00:00:00.000Z';
    const session = await db.session();
    await setFakeNow(session, at);
    await session.query(`select ripresa_v1.enqueue('basic', 'add', '{"a": 1, "b": 1}', '{"run_at": "2020-01-01T00:01:00Z"}')`);
    const worker = await typescript.worker(['--queues', 'basic', '--poll', '1000'], { env: { ...fakeNowEnv(at), RIPRESA_LOG_LEVEL: 'debug' } });
    await worker.waitForLine(/idle: next item due in 60000 ms \(database clock\); waiting 1000 ms/, { timeoutMs: 10_000 });
    expect(worker.output()).not.toMatch(/waiting 10 ms/);
  });

  test("a claim's give-up row runs nothing: the worker claims again after 10 ms, doubling to 1 s while it repeats", { timeout: 60_000 }, async ({ db, fx, typescript }) => {
    // A claim that took nothing and stopped at its bound of heads it couldn't take returns one row
    // whose task_id is null, with more true (STATUS, a claim reports work it couldn't take). The
    // wrapper's first nine calls return that row. Polls are a minute apart: only the backoff claims.
    const held = await enqueue(db, 'basic', 'cancellable', {});
    await wrapClaim(db, { giveUp: 9 });
    const worker = await typescript.worker(['--queues', 'basic', '--poll', '60000'], { env: { RIPRESA_LOG_LEVEL: 'debug' } });
    await waitForEffect(fx, held, 'wait', { phase: 'start' });
    const backoffs = (): number[] =>
      [...worker.output().matchAll(/a claim gave up at its bound of heads it couldn't take; claiming again in (\d+) ms/g)].map((m) => Number(m[1]));
    const repeats = [10, 20, 40, 80, 160, 320, 640, 1000, 1000];
    expect(backoffs()).toEqual(repeats);
    const calls = await db.query<{ n: number; gave_up: boolean; ms: number }>(
      'select n, gave_up, (extract(epoch from at - min(at) over ()) * 1000)::float8 as ms from public.claim_calls order by at',
    );
    expect(calls.map((c) => [c.n, c.gave_up])).toEqual([...repeats.map(() => [1, true]), [1, false]]);
    // The claim that took the task came after every backoff: a lower bound, which load can't break.
    expect(calls[9]?.ms).toBeGreaterThanOrEqual(3_270 - 50);

    // Once a claim has taken work, the backoff starts at 10 ms again.
    const next = await enqueue(db, 'basic', 'add', { a: 1, b: 2 });
    await db.query('truncate public.claim_calls'); // nine more calls give up
    await db.query('select ripresa_v1.cancel($1)', [held]); // frees the worker's only slot
    await expect.poll(() => taskState(db, next), { timeout: 30_000 }).toBe('succeeded');
    expect(backoffs()).toEqual([...repeats, ...repeats]);
    expect(await attempts(db, held)).toEqual([{ epoch: 1, outcome: 'cancelled' }]);
    expect(await attempts(db, next)).toEqual([{ epoch: 1, outcome: 'succeeded' }]);
    expect(worker.running).toBe(true);
    expect(worker.output()).not.toMatch(/claim failed|task null/);
  });

  test('a claim that fails resets the give-up backoff: the next give-up waits 10 ms again', { timeout: 60_000 }, async ({ db, fx, typescript }) => {
    // Re-review 6, N1: a claim that threw left the give-up wait as it was, so the first give-up after
    // it doubled the wait before the error (80 ms here) instead of starting at 10 ms.
    const held = await enqueue(db, 'basic', 'cancellable', {});
    await wrapClaim(db, { giveUp: 6, failAt: 4 }); // calls 1 to 3 give up, call 4 fails, calls 5 to 7 give up
    const worker = await typescript.worker(['--queues', 'basic', '--poll', '60000'], { env: { RIPRESA_LOG_LEVEL: 'debug' } });
    await waitForEffect(fx, held, 'wait', { phase: 'start' });
    const backoffs = (): number[] =>
      [...worker.output().matchAll(/a claim gave up at its bound of heads it couldn't take; claiming again in (\d+) ms/g)].map((m) => Number(m[1]));
    await expect.poll(backoffs, { timeout: 5_000 }).toEqual([10, 20, 40, 10, 20, 40]);
    expect(worker.output().match(/claim failed: [^\n]*claim failed for the test[^\n]*; retrying in 0\.1 s/g)).toHaveLength(1);
    const calls = await db.query<{ n: number; gave_up: boolean }>('select n, gave_up from public.claim_calls order by at');
    expect(calls.map((c) => [c.n, c.gave_up])).toEqual([[1, true], [1, true], [1, true], [1, true], [1, true], [1, true], [1, false]]);
  });
});
