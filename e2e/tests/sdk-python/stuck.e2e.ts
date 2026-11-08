// Handlers that don't stop when their lease is lost, behind a real partition. Worker A reaches
// PostgreSQL through a proxy that goes silent (a blackhole: no bytes, no errors); worker B is
// direct and takes the task over once A's lease expires. The handlers' effects aren't guarded by
// ensure_lease: they land in the ledger on a direct connection, the way an external system sees
// them, and none of A's may land after B's first. A sync handler, an async handler that blocks the
// event loop and one that swallows every CancelledError can't be stopped, so A must end itself
// (exit status 70) before its lease expires; one that swallows only the first cancellation is
// stopped by the next, and A lives on; that one also shows a renew that hangs on the silent network
// (not on a row lock) being cut, and the handler aborted before the lease expires.

import type { FxEntry, TestDb } from '../../fixtures/index.ts';
import { expect, test } from '../../fixtures/index.ts';
import { waitUntil } from '../../support/wait.ts';
import { enqueue, taskEffects, taskRow, taskState, waitForEffect } from './support.ts';

const EXIT_STUCK_HANDLER = 70;
const ARGS = ['--queues', 'stuck', '--lease', '4', '--concurrency', '1', '--poll', '0.1'];

/**
 * The most the database's clock can be ahead of this process's, in ms: each sample brackets one
 * clock_timestamp() between two local readings, and the tightest bound wins. Comparing on one
 * clock this way stays right when a loaded database runs a query late.
 */
async function dbClockAheadAtMost(db: TestDb): Promise<number> {
  let bound = Number.POSITIVE_INFINITY;
  for (let i = 0; i < 8; i++) {
    const before = Date.now();
    const { now } = await db.one<{ now: Date }>('select clock_timestamp() as now');
    bound = Math.min(bound, now.getTime() - before);
  }
  return bound;
}

/** Every effect of epoch 1 landed before the first effect of epoch 2, and epoch 1 never ended. */
async function expectFenced(fx: Parameters<typeof taskEffects>[0], id: string, bPid: number): Promise<FxEntry[]> {
  const effects = await taskEffects(fx, id);
  const old = effects.filter((e) => e.attempt === 1);
  const next = effects.filter((e) => e.attempt === 2);
  expect(old.map((e) => e.phase)).toContain('start');
  expect(next.map((e) => `${e.phase}@${e.pid}`)).toEqual([`start@${bPid}`, `end@${bPid}`]);
  const takeover = Math.min(...next.map((e) => e.at.getTime()));
  expect(old.filter((e) => e.at.getTime() >= takeover)).toEqual([]);
  expect(old.filter((e) => e.phase === 'end')).toEqual([]);
  return old;
}

test.describe('python sdk: handlers that outlive their lease', () => {
  for (const task of ['stuck_sync', 'stuck_blocking', 'stuck_swallow'] as const) {
    test(`a partitioned worker whose handler doesn't stop (${task}) ends itself before its lease expires`, { timeout: 90_000 }, async ({ db, fx, network, python }) => {
      const proxy = await network.proxy({ name: 'worker-a' });
      const a = await python.worker(ARGS, { name: 'worker-a', env: { RIPRESA_DSN: proxy.url } });
      const id = await enqueue(db, 'stuck', task, { secs: 15 });
      await waitForEffect(fx, id, 'work', { phase: 'start', attempt: 1 });

      proxy.blackhole();
      // The lease epoch 1 holds: no renew gets through any more (one already sent could only make
      // it later, which makes the check below stricter, not weaker).
      const lease = await db.one<{ expires_at: Date; epoch: string }>(
        'select l.expires_at, t.epoch from ripresa.tasks t join ripresa.leases l on l.task_id = t.id where t.id = $1',
        [id],
      );
      expect(Number(lease.epoch)).toBe(1);
      const ahead = await dbClockAheadAtMost(db);
      const b = await python.worker(ARGS, { name: 'worker-b' });

      const exit = await a.waitForExit({ timeoutMs: 10_000 });
      const exitedBy = Date.now();
      expect(exit.code).toBe(EXIT_STUCK_HANDLER);
      // On the database's clock, A had ended before its lease could expire.
      expect(exitedBy + ahead).toBeLessThan(lease.expires_at.getTime());
      expect(a.output()).toContain(`CRITICAL ripresa.worker: task ${id} (epoch 1): user code of this attempt is still running at its local lease deadline`);

      await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
      expect(await taskRow(db, id)).toMatchObject({ result: 2, failures: 0, losses: 1 });
      const old = await expectFenced(fx, id, b.pid);
      if (task === 'stuck_swallow') expect(old.map((e) => e.phase)).toContain('cancelled');
    });
  }

  for (const via of ['task', 'thread'] as const) {
    test(`work a handler started and never awaited (a ${via}) ends its process at the lease's local deadline`, { timeout: 90_000 }, async ({ db, fx, network, python }) => {
      const proxy = await network.proxy({ name: 'worker-a' });
      const a = await python.worker(ARGS, { name: 'worker-a', env: { RIPRESA_DSN: proxy.url } });
      const id = await enqueue(db, 'stuck', 'escaped', { secs: 15, via });
      await waitForEffect(fx, id, 'work', { phase: 'beat', attempt: 1 });

      proxy.blackhole();
      const lease = await db.one<{ expires_at: Date }>('select expires_at from ripresa.leases where task_id = $1', [id]);
      const ahead = await dbClockAheadAtMost(db);
      const b = await python.worker(ARGS, { name: 'worker-b' });

      // The handler itself stops when cancelled; what it started doesn't, so the process ends.
      const exit = await a.waitForExit({ timeoutMs: 10_000 });
      const exitedBy = Date.now();
      expect(exit.code).toBe(EXIT_STUCK_HANDLER);
      expect(exitedBy + ahead).toBeLessThan(lease.expires_at.getTime());
      expect(a.output()).toContain(`task ${id}: attempt 1 abandoned after losing its lease`);
      expect(a.output()).toContain(`CRITICAL ripresa.worker: task ${id} (epoch 1): user code of this attempt is still running at its local lease deadline`);

      await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
      const old = await expectFenced(fx, id, b.pid);
      expect(old.map((e) => e.phase)).toContain('beat');
    });
  }

  test('a worker stopped while a task a handler started still runs aborts it, then releases the task', { timeout: 90_000 }, async ({ db, fx, python }) => {
    const a = await python.worker([...ARGS, '--grace', '0.5'], { name: 'worker-a' });
    const id = await enqueue(db, 'stuck', 'escaped', { secs: 15, via: 'task' });
    await waitForEffect(fx, id, 'work', { phase: 'beat', attempt: 1 });

    // SIGTERM: the handler stops when cancelled after the grace period; the release aborts the task
    // it started (STATUS, SDK round 3) and is written once that task has ended.
    const stopped = await a.terminate({ timeoutMs: 15_000 });
    expect(stopped).toMatchObject({ code: 0, forced: false });
    expect(a.output()).toContain(`task ${id}: aborting work of the attempt before it ends (its handler has settled)`);
    expect(a.output()).toContain(`task ${id} released for another worker (shutdown)`);

    // Released, not expired: B runs it at once, and no failure is charged.
    const b = await python.worker(ARGS, { name: 'worker-b' });
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    expect(await taskRow(db, id)).toMatchObject({ failures: 0, result: 2 });
    await expectFenced(fx, id, b.pid);
  });

  test('a worker stopped while a thread a handler started still runs keeps the lease and ends at its local deadline', { timeout: 90_000 }, async ({ db, fx, python }) => {
    const a = await python.worker([...ARGS, '--grace', '0.5'], { name: 'worker-a' });
    const id = await enqueue(db, 'stuck', 'escaped', { secs: 15, via: 'thread' });
    await waitForEffect(fx, id, 'work', { phase: 'beat', attempt: 1 });

    // SIGTERM: the handler stops when cancelled after the grace period, the thread it started can't.
    const stopped = await a.terminate({ timeoutMs: 15_000 });
    const exitedBy = Date.now();
    expect(stopped).toMatchObject({ code: EXIT_STUCK_HANDLER, forced: false });
    // The release waits for that work, unrenewed: the process ends at the lease's local deadline.
    expect(a.output()).toContain(`task ${id}: aborting work of the attempt before it ends (its handler has settled)`);
    expect(a.output()).toMatch(new RegExp(`task ${id} \\(epoch 1\\): user code of this attempt is still running at its local lease deadline`));
    expect(a.output()).not.toMatch(/released for another worker/);
    const lease = await db.one<{ expires_at: Date; epoch: string }>(
      'select l.expires_at, t.epoch from ripresa.tasks t join ripresa.leases l on l.task_id = t.id where t.id = $1',
      [id],
    );
    expect(Number(lease.epoch)).toBe(1);
    expect(exitedBy + (await dbClockAheadAtMost(db))).toBeLessThan(lease.expires_at.getTime());

    // Never released: B gets the task once the lease has expired, which counts as a loss (the
    // recovery budget, revised OI-14), not a failure.
    const b = await python.worker(ARGS, { name: 'worker-b' });
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    expect(await taskRow(db, id)).toMatchObject({ failures: 0, losses: 1, result: 2 });
    await expectFenced(fx, id, b.pid);
  });

  test('an async handler that swallows the first cancellation is stopped by the next one', { timeout: 90_000 }, async ({ db, fx, network, python }) => {
    const proxy = await network.proxy({ name: 'worker-a' });
    const url = new URL(proxy.url);
    url.searchParams.set('application_name', 'worker-a');
    const a = await python.worker(ARGS, { name: 'worker-a', env: { RIPRESA_DSN: url.toString() } });
    const id = await enqueue(db, 'stuck', 'swallow_once', { secs: 15 });
    await waitForEffect(fx, id, 'work', { phase: 'start', attempt: 1 });
    // Once A's renewal connection is up and has renewed, the next renew hangs mid-call.
    await waitUntil(
      async () =>
        (await db.query("select 1 from pg_stat_activity where application_name = 'worker-a' and query like '%ripresa_v1.renew(%' and state = 'idle'"))[0],
      "worker A's first renew",
      { timeoutMs: 10_000, intervalMs: 20 },
    );

    proxy.blackhole();
    const lease = await db.one<{ expires_at: Date }>('select expires_at from ripresa.leases where task_id = $1', [id]);
    // A renew that hangs on a silent network, not on a lock: the watchdog cuts it, and aborts the
    // handler at 2/3 of the lease, before the lease expires.
    const cancelled = await waitForEffect(fx, id, 'work', { phase: 'cancelled', attempt: 1, timeoutMs: 10_000 });
    expect(cancelled.at.getTime()).toBeLessThan(lease.expires_at.getTime());
    await a.waitForLine(/lease renewal hung for \S+ s; closed its connection/, { timeoutMs: 5_000 });
    await a.waitForLine(new RegExp(`task ${id}: attempt 1 abandoned after losing its lease`), { timeoutMs: 5_000 });
    const b = await python.worker(ARGS, { name: 'worker-b' });

    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    expect(await taskRow(db, id)).toMatchObject({ result: 2, failures: 0, losses: 1 });
    const old = await expectFenced(fx, id, b.pid);
    expect(old.map((e) => e.phase)).toEqual(['start', 'cancelled']);
    // The handler ended, so nothing had to end the process.
    expect(a.running).toBe(true);
    expect(a.output()).not.toContain('CRITICAL');
  });
});
