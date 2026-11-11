// The user code a Python worker tracks, from the re-reviews: an outcome that ends an attempt
// (complete, fail, release, quarantine) aborts the work its handler started and is written once that
// work has ended (STATUS, SDK round 3), while a sleep aborts nothing: it waits for the durable calls
// before it (section 6, item 9); a step body its timeout gave up on can't keep the task renewed
// forever; a handler that runs on after its suspension ends the process a second later.

import { expect, test } from '../../fixtures/index.ts';
import type { ExitStatus, ManagedProcess } from '../../support/processes.ts';
import { waitUntil } from '../../support/wait.ts';
import { dbNow, enqueue, fxSummary, sleep, taskEffects, taskRow, taskState, waitForEffect } from './support.ts';

// STATUS, lease lengths in tests: a test about lease timing uses the shortest lease its property
// needs (SHORT_LEASE: a process that must end at its local deadline, a takeover once the lease has
// expired); every other test uses 10 s, since shorter leases are lost to connection and statement
// timeouts on a loaded machine.
const WORKER = ['--queues', 'work', '--lease', '10', '--concurrency', '2', '--poll', '0.1'];
const SHORT_LEASE = ['--queues', 'work', '--lease', '2', '--concurrency', '2', '--poll', '0.1'];
const EXIT_STUCK_HANDLER = 70;

/**
 * The process ended at or after the local lease deadline of attempt `epoch` of task `id`, which the
 * abort at 2/3 of the lease precedes: the watchdog's exit (70) at the deadline or, when it couldn't run
 * by then on a loaded machine, the faulthandler backstop's (1, with its traceback dump), half the
 * margin later. exit_now writes the watchdog's CRITICAL record best-effort and ends the process 20 ms
 * later whatever happens, so the record names the attempt when it was written, and may be missing.
 */
function endedAtDeadline(a: ManagedProcess, status: ExitStatus, id: string, epoch: number): void {
  expect(a.output()).toMatch(new RegExp(`task ${id}: lease not renewed for \\S+ s \\(2/3 of the lease\\); aborting its handler`));
  if (status.code === 1) {
    expect(a.output()).toMatch(/Timeout \(0:00:\d\d(\.\d+)?\)!/);
    return;
  }
  expect(status.code, a.output()).toBe(EXIT_STUCK_HANDLER);
  const critical = /CRITICAL ripresa\.worker: task (\S+) \(epoch (\d+)\): user code of this attempt is still running (.+?) \(/.exec(a.output());
  if (critical !== null) expect(critical.slice(1, 4)).toEqual([id, String(epoch), 'at its local lease deadline']);
}

test.describe('python sdk: tracked work', () => {
  // Section 6 item 9 (decided: suspending calls drain, they don't abort): the sleep waits for no
  // task that isn't a durable call, and aborts nothing before it is written; once it has suspended
  // the attempt, the attempt's other code is aborted, and has its second to end.
  test('a short sleep is written without aborting a task its handler started and never awaited, which is aborted once the attempt has suspended', { timeout: 60_000 }, async ({ db, fx, python }) => {
    await python.worker(WORKER);
    const id = await enqueue(db, 'work', 'escape_sleep', {});
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    // Aborted after the sleep was written, and the task never got to its late effect.
    const summary = await fxSummary(fx, id);
    expect(Object.keys(summary).sort()).toEqual(['after/done@2', expect.stringMatching(/^late\/aborted while (scheduled|ready|running)@1$/)]);
    const late = (await taskEffects(fx, id)).find((e) => e.effect === `${id}/late`);
    const sleep = await db.one<{ created_at: Date }>("select created_at from ripresa_test.checkpoints where task_id = $1 and kind = 'sleep'", [id]);
    expect(late?.at.getTime()).toBeGreaterThanOrEqual(sleep.created_at.getTime());
    expect(await taskRow(db, id)).toMatchObject({ result: 2, failures: 0 });
  });

  for (const task of ['escape_complete', 'escape_empty_context']) {
    test(`a completion aborts the tasks its handler started, however they were created, and waits for them (${task})`, { timeout: 60_000 }, async ({ db, fx, python }) => {
      await python.worker(WORKER);
      const id = await enqueue(db, 'work', task, {});
      await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
      expect(await fxSummary(fx, id)).toEqual({ 'late/aborted while running@1': 1 });
      const late = await waitForEffect(fx, id, 'late', { phase: 'aborted while running' });
      const row = await db.one<{ finished_at: Date }>('select finished_at from ripresa_test.tasks where id = $1', [id]);
      expect(late.at.getTime()).toBeLessThanOrEqual(row.finished_at.getTime());
      expect(await taskRow(db, id)).toMatchObject({ result: 'done', epoch: '1' });
    });
  }

  test('a sleep waits for a step running in a task its handler started: its failure, survived, is recorded first, and the replay raises it without running the step', { timeout: 60_000 }, async ({ db, fx, python }) => {
    await python.worker(WORKER);
    const id = await enqueue(db, 'work', 'failure_while_waiting', {});
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    expect(await taskRow(db, id)).toMatchObject({ result: 'caught background step failed', epoch: '2' });
    // Not aborted by the sleep (section 6, item 9): the step failed in epoch 1, its failure, which the
    // handler survived, was checkpointed before the sleep, and epoch 2 replayed it.
    expect(await fxSummary(fx, id)).toEqual({ 'bg/done@1': 1 });
    const rows = await db.query<{ seq: number; name: string; value: unknown }>(
      'select seq, name, value from ripresa_v1.checkpoints($1) order by seq',
      [id],
    );
    expect(rows.map((r) => `${r.seq} ${r.name}`)).toEqual(['0 bg', '1 sleep']);
    expect(rows[0]?.value).toMatchObject({ error: { type: 'ValueError', message: 'background step failed' } });
  });

  // Core contract, section 6, item 9 (parity with the TypeScript SDK): an outcome or a suspension
  // aborts only steps whose function still runs. One whose function has returned still has its
  // (fenced) checkpoint written, so its effect isn't run again on replay.
  for (const end of ['complete', 'sleep'] as const) {
    test(`a step whose function returned as the handler ${end === 'complete' ? 'completes' : 'sleeps'} keeps its checkpoint; the task's next durable call raises Abandoned`, { timeout: 60_000 }, async ({ db, fx, python }) => {
      await db.query(
        "create function public.slow_checkpoint() returns trigger language plpgsql as $$ begin if new.name = 'slow_checkpoint' then perform pg_sleep(1); end if; return new; end $$",
      );
      await db.query('create trigger slow_checkpoint before insert on ripresa.checkpoints for each row execute function public.slow_checkpoint()');
      await python.worker(WORKER);
      const id = await enqueue(db, 'work', 'step_returns_as_attempt_ends', { end });
      await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
      const rows = await db.query<{ seq: number; name: string }>('select seq, name from ripresa_v1.checkpoints($1) order by seq', [id]);
      expect(rows.map((r) => `${r.seq} ${r.name}`)).toEqual(end === 'complete' ? ['0 slow_checkpoint'] : ['0 slow_checkpoint', '1 sleep']);
      expect(await taskRow(db, id)).toMatchObject({ result: end === 'complete' ? 1 : 2 });
      // The step's effect ran once, never again on replay; the step after it never ran: aborted by
      // the completion, or, made while the sleep was in flight, held until the sleep suspended the
      // attempt, and then refused with the suspension (section 6, item 9).
      expect(await fxSummary(fx, id)).toEqual({ 'effect/done@1': 1, [end === 'complete' ? 'next/abandoned@1' : 'next/held@1']: 1 });
    });
  }

  // Review 3, R3-4: a quarantine, and a CancelledError the handler raised itself, ended the attempt
  // at once while a task the handler started went on acting.
  test('a quarantine aborts a task its handler started and is written once it has ended', { timeout: 60_000 }, async ({ db, fx, python }) => {
    await python.worker(WORKER);
    const id = await enqueue(db, 'work', 'quarantine_with_work', {});
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('quarantined');
    expect((await taskRow(db, id)).error).toMatchObject({ type: 'undecodable_checkpoint' });
    await waitForEffect(fx, id, 'late', { phase: 'aborted while running' });
    expect(await fxSummary(fx, id)).toEqual({ 'late/aborted while running@1': 1 });
  });

  // Astra's audit, PYA-B4, the other direction: the divergence is found in a task the handler started
  // and never awaits. The quarantine is decided at once, aborting the handler, and recorded only once
  // the handler, which works on for 400 ms, has settled: all that time it sees its task running.
  // Before the fix the child wrote the quarantine at once, and the handler saw it quarantined.
  test("a quarantine decided in a task the handler started is recorded only once the handler has settled", { timeout: 60_000 }, async ({ db, fx, python }) => {
    const worker = await python.worker(WORKER);
    const id = await enqueue(db, 'work', 'background_divergence', {});
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('quarantined');
    expect((await taskRow(db, id)).error).toMatchObject({ type: 'nondeterminism', seq: 0 });
    expect(await fxSummary(fx, id)).toEqual({ 'seen/running@2': 1 });
    expect(worker.output()).not.toMatch(/isn't recorded/);
  });

  test('a CancelledError the handler raises releases the task once the work it started, aborted, has ended', { timeout: 60_000 }, async ({ db, fx, python }) => {
    await python.worker(WORKER);
    const id = await enqueue(db, 'work', 'cancelled_with_work', {});
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    expect(await taskRow(db, id)).toMatchObject({ result: 2, epoch: '2', failures: 0 });
    expect(await fxSummary(fx, id)).toEqual({ 'start/done@1': 1, 'late/aborted while running@1': 1, 'start/done@2': 1 });
    const late = await waitForEffect(fx, id, 'late', { phase: 'aborted while running' });
    const second = await waitForEffect(fx, id, 'start', { attempt: 2 });
    expect(late.at.getTime()).toBeLessThanOrEqual(second.at.getTime());
  });

  test('a step body its timeout gave up on keeps the completion waiting, unrenewed, until the process ends at the deadline', { timeout: 90_000 }, async ({ db, fx, python }) => {
    const a = await python.worker(SHORT_LEASE, { name: 'worker-a' });
    const id = await enqueue(db, 'work', 'hanging_timeout', {});
    await waitForEffect(fx, id, 'body', { phase: 'start', attempt: 1 });
    const status = await a.waitForExit({ timeoutMs: 15_000 });
    expect(status.code).toBe(EXIT_STUCK_HANDLER);
    expect(a.output()).toMatch(new RegExp(`task ${id} \\(epoch 1\\): user code of this attempt is still running at its local lease deadline`));
    // No outcome was written: the lease expired, and another worker ran the task again.
    expect((await taskRow(db, id)).state).not.toBe('succeeded');
    await python.worker(SHORT_LEASE, { name: 'worker-b' });
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    expect(await taskRow(db, id)).toMatchObject({ result: 'returned at epoch 2', epoch: '2' });
  });

  // The property, whichever path the attempt's end takes: the handler catches its suspension and
  // means to run on for 3 s, then record `lingered`, which must never happen. Usually the sleep's
  // reply comes first, and the process ends a second later (status 70). When the renewer's `lost`
  // (the sleep released the lease) comes before the sleep's own reply, the handler is aborted after
  // a lost lease instead, and its abort, delivered again, ends its 3 s wait: safe too (STATUS).
  test('a handler still running a second after its suspension ends the process, or is aborted after its lost lease: its late effect never runs', { timeout: 90_000 }, async ({ db, fx, python }) => {
    const a = await python.worker(WORKER, { name: 'worker-a' });
    const id = await enqueue(db, 'work', 'linger_after_sleep', {});
    const caught = await waitForEffect(fx, id, 'caught');
    expect(caught.attempt).toBe(1);
    const aborted = new RegExp(`lost the lease of task ${id} \\(epoch 1\\); aborting its handler`);
    await waitUntil(() => (a.exitStatus !== undefined || aborted.test(a.output()) ? true : undefined), 'worker A to exit or abort the handler after its lost lease', {
      timeoutMs: 15_000,
      intervalMs: 20,
    });
    if (a.exitStatus !== undefined) {
      expect(a.exitStatus.code).toBe(EXIT_STUCK_HANDLER);
      expect(a.output()).toMatch(/still running 1 s after the engine let go of its attempt \(it suspended\)/);
    }
    console.log(`linger_after_sleep: ${a.exitStatus !== undefined ? 'the process ended (status 70)' : 'the handler was aborted after its lost lease'}`);
    // Past the moment the late effect was due (3 s after `caught`), by the ledger's clock.
    await waitUntil(async () => ((await dbNow(db)).getTime() > caught.at.getTime() + 4_000 ? true : undefined), 'the late effect to be due', { timeoutMs: 15_000 });
    await python.worker(WORKER, { name: 'worker-b' });
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    expect(await fxSummary(fx, id)).toEqual({ 'caught/done@1': 1 });
  });
});

test.describe('python sdk: the lease keeper', () => {
  test('a keeper thread that dies ends the process at once with status 71', { timeout: 60_000 }, async ({ db, python }) => {
    // The renewer connects once it has a lease to renew, right after the claim, and logs it; this
    // log handler raises then, killing that thread. Whether the handler has started by then, the
    // process ends: nothing here waits for it (the test once waited for the handler's first effect,
    // which the exit can come before).
    const a = await python.worker([...WORKER, '--hostile-log', 'lease renewal connected'], { name: 'worker-a' });
    await enqueue(db, 'work', 'pause', { secs: 30 });
    const status = await a.waitForExit({ timeoutMs: 20_000 });
    expect(status.code).toBe(71);
    expect(a.output()).toMatch(/the lease keeper's ripresa-renewer thread failed \(RuntimeError: hostile log handler: lease renewal connected\); ending the process \(exit status 71\)/);
  });

  test('C code holding the GIL past the local deadline: faulthandler ends the process with status 1 and a traceback', { timeout: 60_000 }, async ({ db, fx, python }) => {
    // STATUS, SDK round 3: the watchdog can't run while C code holds the GIL; its backstop can.
    const a = await python.worker(SHORT_LEASE, { name: 'worker-a' });
    const id = await enqueue(db, 'work', 'gil_holder', {});
    await waitForEffect(fx, id, 'gil', { phase: 'start', attempt: 1 });
    const status = await a.waitForExit({ timeoutMs: 15_000 });
    expect(status.code).toBe(1);
    expect(a.output()).toMatch(/Timeout \(0:00:\d\d(\.\d+)?\)!/);
    expect(a.output()).toMatch(/File ".*tasks_work\.py", line \d+ in gil_holder/);
    expect(a.output()).not.toContain('CRITICAL');
    // No outcome was written: the lease expires, and another worker runs the task.
    await python.worker(SHORT_LEASE, { name: 'worker-b' });
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    expect(await taskRow(db, id)).toMatchObject({ result: 2, epoch: '2' });
  });

  // Review 4, R4-1: the watchdog computed when the backstop must end the process before taking the
  // lock that arms it, so a tick that began with no user code running cancelled the timer armed for
  // user code that started meanwhile. backstop.py forces that interleaving; it only orders threads.
  test("an arming the watchdog computed before user code started can't cancel the backstop: C code holding the GIL is still ended (a bare keeper)", { timeout: 60_000 }, async ({ python }) => {
    const run = await python.run('backstop.py', ['race'], { timeoutMs: 30_000 });
    const out = run.process.output();
    expect(out).toMatch(/user code started while the watchdog's arming, from a tick that began with none running, is held/);
    expect(out).toMatch(/holding the GIL in one C call for 3 s/);
    expect(out).not.toMatch(/C CALL RETURNED/);
    expect(run.code).toBe(1);
    expect(out).toMatch(/Timeout \(0:00:\d\d(\.\d+)?\)!/);
  });

  // Review 5, F1: a piece another thread started while the first piece's re-arm was still pending
  // wasn't the first, so its start returned at once and its code ran with no backstop. backstop.py
  // holds the first starter at the arm lock until the second start has returned; it only orders
  // threads.
  test("a piece started while another thread's first start hasn't armed the backstop yet returns only once it's armed: C code holding the GIL is still ended (a bare keeper)", { timeout: 60_000 }, async ({ python }) => {
    const run = await python.run('backstop.py', ['first-start'], { timeoutMs: 30_000 });
    const out = run.process.output();
    expect(out).toMatch(/the second start returned; backstop armed: True/);
    expect(out).toMatch(/holding the GIL in one C call for 3 s/);
    expect(out).not.toMatch(/C CALL RETURNED/);
    expect(run.code).toBe(1);
    expect(out).toMatch(/Timeout \(0:00:\d\d(\.\d+)?\)!/);
  });

  // Review 5, F2: a piece a callback of a suspended attempt started after the suspension grace armed
  // the backstop for a moment already past, so faulthandler's status 1 beat the watchdog's 70. The
  // piece then holds the GIL, so only what its start did counts.
  test('user code an attempt starts after its suspension grace ends the process at once with status 70, not 1 (a bare keeper)', { timeout: 60_000 }, async ({ python }) => {
    const run = await python.run('backstop.py', ['late'], { timeoutMs: 30_000 });
    const out = run.process.output();
    expect(out).toMatch(/handler ended; watched: False; backstop armed: False/);
    expect(out).not.toMatch(/STILL ALIVE/);
    expect(out).not.toMatch(/Timeout \(/);
    expect(run.code).toBe(EXIT_STUCK_HANDLER);
    expect(out).toMatch(/CRITICAL ripresa\.worker: task \S+ \(epoch 1\): user code of this attempt is still running 1 s after the engine let go of its attempt \(it suspended\)/);
  });

  test("an arming the watchdog computed before the handler started can't cancel the backstop: the process ends before the lease expires, and nothing of it acts after another worker's takeover", { timeout: 90_000 }, async ({ db, fx, python }) => {
    const a = await python.spawn('backstop.py', ['worker', '4'], { name: 'worker-a', ready: /ripresa\.worker: worker \S+ started/ });
    const exit = a.exited.then((status) => ({ status, at: Date.now() }));
    const id = await enqueue(db, 'work', 'gil_takeover', { hold: 7 });
    await waitForEffect(fx, id, 'gil', { phase: 'start', attempt: 1 });
    // A genuine takeover: another worker claims the task once epoch 1's lease has expired.
    await python.worker(WORKER, { name: 'worker-b' });
    // Epoch 1's lease as the engine last granted it, until worker-a ends (or, had it not, until
    // well after its C call and late effect would be over).
    let expiresAt = 0;
    const until = Date.now() + 12_000;
    while (a.running && Date.now() < until) {
      const rows = await db.query<{ expires_at: Date; epoch: string }>(
        'select l.expires_at, t.epoch from ripresa.leases l join ripresa.tasks t on t.id = l.task_id where l.task_id = $1',
        [id],
      );
      const row = rows[0];
      if (row !== undefined && Number(row.epoch) === 1) expiresAt = Math.max(expiresAt, row.expires_at.getTime());
      await sleep(20);
    }
    await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('succeeded');
    expect(await taskRow(db, id)).toMatchObject({ result: 2, epoch: '2' });
    const takeover = await waitForEffect(fx, id, 'gil', { phase: 'start', attempt: 2 });
    // Epoch 1's code never acted after the takeover (its late effect, sent while it held the GIL,
    // never came), and its process ended before its lease expired.
    expect((await taskEffects(fx, id)).filter((e) => e.attempt === 1 && e.at.getTime() >= takeover.at.getTime())).toEqual([]);
    expect(await fxSummary(fx, id)).toEqual({ 'gil/start@1': 1, 'gil/start@2': 1 });
    expect(a.running).toBe(false);
    const { status, at: exitedAt } = await exit;
    expect(expiresAt).toBeGreaterThan(0);
    expect(exitedAt).toBeLessThan(expiresAt);
    expect(status.code).toBe(1);
    expect(a.output()).toMatch(/Timeout \(0:00:\d\d(\.\d+)?\)!/);
    expect(a.output()).toMatch(/File ".*tasks_work\.py", line \d+ in gil_takeover/);
    expect(a.output()).not.toContain('CRITICAL');
  });

  test('a log handler that raises on the watchdog\'s messages can\'t stop it from ending the process', { timeout: 90_000 }, async ({ db, fx, python }) => {
    const a = await python.worker(['--queues', 'stuck', '--lease', '2', '--concurrency', '1', '--poll', '0.1', '--hostile-log', 'lease not renewed'], { name: 'worker-a' });
    const id = await enqueue(db, 'stuck', 'stuck_swallow', { secs: 30 });
    await waitForEffect(fx, id, 'work', { phase: 'start', attempt: 1 });
    // Another transaction holds the task's row, so every renew answers busy and none renews: the
    // watchdog must abort the handler, which swallows every cancellation, and end the process at
    // the local deadline, logging or not.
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
    // A thread, which nothing can abort (a task would be aborted, and the release written), and
    // which ends by itself a few seconds later: the interpreter waits for it before exiting.
    const id = await enqueue(db, 'stuck', 'escaped', { secs: 6, via: 'thread' });
    await waitForEffect(fx, id, 'work', { phase: 'beat', attempt: 1 });
    const stopped = await a.terminate({ timeoutMs: 15_000 });
    expect(stopped).toMatchObject({ code: 0, forced: false });
    expect(a.output()).toMatch(/its outcome isn't reported: .*work its handler started still runs at the lease deadline/);
    expect(a.output()).toMatch(/user code of 1 attempts still runs at their local lease deadline; stopping without it \(stuck_handler='warn'\)/);
    expect(a.output()).not.toMatch(/released for another worker/);
  });
});

test.describe('python sdk: user callbacks', () => {
  // STATUS, user callbacks are user code: the application's log handlers run whenever the worker
  // logs a task's event, and while one runs for an attempt the worker holds, it counts as running
  // work for the lease-deadline exit rule. Here a handler blocks on the quarantine record a replay
  // that returned early logs once its handler has settled: nothing else of the attempt runs, and
  // its lease isn't renewed any more. Before, the worker sat in the log handler while the lease
  // expired and another worker could take the task over. Renewals stop when the handler settles, a
  // third of a lease at most after the last one, so the local deadline comes within a lease of the
  // block, and the backstop half the margin later: the wait allows three leases, well inside the
  // handler's 30 s. Once under load the watchdog's CRITICAL record was lost (endedAtDeadline), and
  // the test, which required it, failed though the process had ended (70) and nothing late ran.
  test("a log handler that blocks on a task's event after its handler settled ends the process at the local lease deadline (70); the outcome isn't written", { timeout: 90_000 }, async ({ db, python }) => {
    const LEASE_S = 6;
    const args = ['--queues', 'flow', '--lease', String(LEASE_S), '--concurrency', '1', '--poll', '0.1'];
    const a = await python.worker([...args, '--slow-log', 'quarantined: replay diverged'], { name: 'worker-a' });
    const id = await enqueue(db, 'flow', 'shrink', { secs: 0.2 });
    await a.waitForLine(/slow log handler: blocking 30 s on a record of quarantine/, { timeoutMs: 30_000 });
    endedAtDeadline(a, await a.waitForExit({ timeoutMs: 3 * LEASE_S * 1000 }), id, 2);
    expect(a.output()).not.toMatch(/slow log handler: returned/);
    // The quarantine wasn't written by worker-a: another worker replays the task and writes it.
    expect(await taskRow(db, id)).toMatchObject({ state: 'running', epoch: '2' });
    await python.worker(args, { name: 'worker-b' });
    await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('quarantined');
    expect(await taskRow(db, id)).toMatchObject({ epoch: '3' });
  });

  // Review 6, R6-2: the record of a lease-owned call the worker retries ("database call failed;
  // reconnecting") is the attempt's event too. Here the completion of a settled handler waits on the
  // task's row, which the test locks, until its statement timeout, and the worker logs the retry;
  // the application's handler blocks on that record. Before, it was logged untracked, so the worker
  // sat in the log handler past the local deadline with no exit.
  test("a log handler that blocks on the retry record of a settled handler's completion ends the process at the local lease deadline (70); the outcome isn't written", { timeout: 90_000 }, async ({ db, fx, python }) => {
    await db.query('create table public.work_signal (task_id uuid primary key)');
    const args = ['--queues', 'work', '--lease', '6', '--concurrency', '1', '--poll', '0.1'];
    const a = await python.worker([...args, '--slow-log', 'database call failed'], { name: 'worker-a' });
    const id = await enqueue(db, 'work', 'outcome_held', {});
    await waitForEffect(fx, id, 'outcome', { phase: 'waiting' });
    const blocker = await db.session();
    try {
      await blocker.query('begin');
      // Not FOR UPDATE: renewals, which take a key-share lock on the row, go on while the handler runs.
      await blocker.query('select 1 from ripresa.tasks where id = $1 for no key update', [id]);
      await db.query('insert into public.work_signal values ($1)', [id]);
      await a.waitForLine(new RegExp(`slow log handler: blocking 30 s on a record of _fetch_timed`), { timeoutMs: 30_000 });
      endedAtDeadline(a, await a.waitForExit({ timeoutMs: 20_000 }), id, 1);
    } finally {
      await blocker.query('rollback');
    }
    expect(a.output()).toMatch(new RegExp(`task ${id}: database call failed \\(.*\\); reconnecting, retry 1 of 3`));
    expect(a.output()).not.toMatch(/slow log handler: returned/);
    // worker-a wrote no outcome: another worker runs the task again and completes it.
    expect(await taskRow(db, id)).toMatchObject({ state: 'running', epoch: '1' });
    await python.worker(args, { name: 'worker-b' });
    await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('succeeded');
    expect(await taskRow(db, id)).toMatchObject({ result: 2, epoch: '2' });
  });

  // The renewer's own records (its connection, its failures and reconnections) are events of the
  // attempts it renews, logged through Lease.log like R6-2's retries. Here the application's handler
  // blocks on the renewer's first record, "lease renewal connected", so the renewer hangs in it and
  // no lease is renewed. Before, the record was logged untracked: the watchdog aborted the handler at
  // 2/3 of the lease, the handler ended, nothing of the attempt seemed to run, and the process went
  // on with a renewer that wouldn't come back for 30 s.
  test('a log handler that blocks on a renewer record ends the process at the local lease deadline (70)', { timeout: 90_000 }, async ({ db, python }) => {
    const args = ['--queues', 'work', '--lease', '6', '--concurrency', '1', '--poll', '0.1'];
    const a = await python.worker([...args, '--slow-log', 'lease renewal connected'], { name: 'worker-a' });
    const id = await enqueue(db, 'work', 'pause', { secs: 30 });
    await a.waitForLine(/slow log handler: blocking 30 s on a record of _connection/, { timeoutMs: 30_000 });
    endedAtDeadline(a, await a.waitForExit({ timeoutMs: 20_000 }), id, 1);
    expect(a.output()).not.toMatch(/slow log handler: returned/);
  });
});

test.describe('python sdk: payload decoding', () => {
  test("a payload validator that blocks past the lease is the attempt's code: the process ends first", { timeout: 60_000 }, async ({ db, fx, python }) => {
    const a = await python.worker(SHORT_LEASE, { name: 'worker-a' });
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
      const a = await python.worker(SHORT_LEASE, { name: 'worker-a' });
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
