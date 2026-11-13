// Leases and fencing in the Python SDK, mirroring research/pgtask/p3_fencing.py: a slow step under a
// short lease, a crashed worker, a paused one, dropped connections and a hanging renew. Every side
// effect lands in the e2e ledger on its own connection, so exactly-once is counted, not inferred.
// The tests named "p3_fencing <case>" are that script's cases (E12, "Done when"; Python round 12,
// item 12): long, self, blocking and busy here, blackhole below; crash and sigstop are the SIGKILL
// and SIGSTOP tests, and reset is "dropped connections".

import { expect, test } from '../../fixtures/index.ts';
import { waitUntil } from '../../support/wait.ts';
import { dbNow, enqueue, fxSummary, seconds, sleep, taskEffects, taskRow, taskState, waitForEffect } from './support.ts';

const WORKER = ['--queues', 'fencing', '--lease', '2', '--concurrency', '1', '--poll', '0.2'];
const RESUMED = { 's1/done@1': 1, 's2/start@1': 1, 's2/start@2': 1, 's2/end@2': 1, 's3/done@2': 1 };

test.describe('python sdk: leases', () => {
  for (const [name, task, body] of [
    ['long', 'slow', 'async'],
    ['blocking', 'slow', 'blocking'],
    ['busy', 'slow', 'busy'],
    ['blocking', 'slow_sync', 'blocking'],
    ['busy', 'slow_sync', 'busy'],
  ] as const) {
    test(`p3_fencing ${name}: a 5 s step under a 2 s lease runs once (${task}, ${body})`, { timeout: 90_000 }, async ({ db, fx, python }) => {
      const workers = await Promise.all([python.worker(WORKER), python.worker(WORKER)]);
      const id = await enqueue(db, 'fencing', task, { step_secs: 5, body });

      await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('succeeded');

      expect(await fxSummary(fx, id)).toEqual({ 's1/done@1': 1, 's2/start@1': 1, 's2/end@1': 1, 's3/done@1': 1 });
      const row = await taskRow(db, id);
      expect(row).toMatchObject({ failures: 0, result: { ok: true, epoch: 1 } });
      expect(Number(row.epoch)).toBe(1);
      for (const worker of workers) expect(worker.output()).not.toMatch(/lost the lease|lease not renewed/);
    });
  }

  test('p3_fencing self: a 5 s step under a 2 s lease runs once on one worker with two slots, which never claims its own task again', { timeout: 90_000 }, async ({ db, fx, python }) => {
    const worker = await python.worker(['--queues', 'fencing', '--lease', '2', '--concurrency', '2', '--poll', '0.2']);
    const id = await enqueue(db, 'fencing', 'slow', { step_secs: 5, body: 'async' });
    await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('succeeded');
    expect(await fxSummary(fx, id)).toEqual({ 's1/done@1': 1, 's2/start@1': 1, 's2/end@1': 1, 's3/done@1': 1 });
    expect(await taskRow(db, id)).toMatchObject({ failures: 0, epoch: '1', result: { ok: true, epoch: 1 } });
    expect(worker.output()).not.toMatch(/lost the lease|lease not renewed/);
  });

  test('p3_fencing blackhole: a worker cut off 1 s into a 10 s step cancels its handler before its lease expires, and the other worker runs the step again after it', { timeout: 120_000 }, async ({ db, fx, network, python }) => {
    const args = ['--queues', 'fencing', '--lease', '3', '--concurrency', '1', '--poll', '0.2'];
    const proxy = await network.proxy({ name: 'worker-a' });
    const a = await python.worker(args, { name: 'worker-a', env: { RIPRESA_DSN: proxy.url } });
    const id = await enqueue(db, 'fencing', 'slow', { step_secs: 10, body: 'async', record_cancel: true });
    await waitForEffect(fx, id, 's2', { phase: 'start', attempt: 1 });
    await sleep(1_000);
    proxy.blackhole();
    // A renewal already in flight could only make the lease later, which makes the check stricter.
    const lease = await db.one<{ expires_at: Date }>('select expires_at from ripresa.leases where task_id = $1', [id]);
    await python.worker(args, { name: 'worker-b' });
    await expect.poll(() => taskState(db, id), { timeout: 60_000 }).toBe('succeeded');
    expect(await fxSummary(fx, id)).toEqual({ ...RESUMED, 's2/cancelled@1': 1 });
    const effects = await taskEffects(fx, id);
    const cancelled = effects.find((e) => e.effect.endsWith('/s2') && e.phase === 'cancelled')!;
    const again = effects.find((e) => e.effect.endsWith('/s2') && e.phase === 'start' && e.attempt === 2)!;
    expect(cancelled.at.getTime()).toBeLessThan(lease.expires_at.getTime());
    expect(cancelled.at.getTime()).toBeLessThan(again.at.getTime());
    expect(a.output()).toMatch(/lease renewal failed/);
  });

  test('SIGKILL mid-step: another worker resumes from the checkpoint within the lease plus 1.5 s', { timeout: 90_000 }, async ({ db, fx, python }) => {
    const workers = await Promise.all([python.worker(WORKER), python.worker(WORKER)]);
    const id = await enqueue(db, 'fencing', 'slow', { step_secs: 3, body: 'async' });

    const first = await waitForEffect(fx, id, 's2', { phase: 'start', attempt: 1 });
    const victim = workers.find((w) => w.pid === first.pid);
    if (!victim) throw new Error('no worker owns the first attempt');
    await sleep(500);
    await victim.kill();
    const killedAt = await dbNow(db);

    const resumed = await waitForEffect(fx, id, 's2', { phase: 'start', attempt: 2, timeoutMs: 10_000 });
    expect(seconds(killedAt, resumed.at)).toBeLessThanOrEqual(3.5);
    expect(resumed.pid).not.toBe(first.pid);
    await expect.poll(() => taskState(db, id), { timeout: 15_000 }).toBe('succeeded');

    // s1 completed before the crash: its checkpoint is replayed, never re-run.
    expect(await fxSummary(fx, id)).toEqual(RESUMED);
    expect(await taskRow(db, id)).toMatchObject({ failures: 0, losses: 1, result: { ok: true, epoch: 2 } });
  });

  // Not a test of lease timing: its property is that the worker reconnects and keeps its lease, so
  // its lease is the 10 s of every such test (STATUS, lease lengths in tests), and its step lasts one
  // and a half leases, so the attempt outlives the lease granted before the kill: it can finish only
  // if the renewer reconnected and renewed (every third of a lease) while it ran. With the 2 s lease
  // it had, a renewal round trip over 1.3 s on a loaded machine aborted the attempt though the renewer
  // had reconnected; its record write, in flight on the recovering pool, ran past the local deadline,
  // and the process ended (70) with the task running, which the 20 s poll waited out.
  test('dropped connections: the worker reconnects, keeps its lease and runs every step once', { timeout: 120_000 }, async ({ db, fx, python }) => {
    const LEASE_S = 10;
    const STEP_S = 1.5 * LEASE_S;
    const worker = await python.worker(['--queues', 'fencing', '--lease', String(LEASE_S), '--concurrency', '1', '--poll', '0.2']);
    const id = await enqueue(db, 'fencing', 'slow', { step_secs: STEP_S, body: 'async' });
    await waitForEffect(fx, id, 's2', { phase: 'start', attempt: 1 });

    // The renewer opens its connection at the first renewal and reports it with its backend pid.
    // Once it has, every connection of the worker (its pool and the renewer's) dies at once.
    const connected = await worker.waitForLine(/lease renewal connected \(backend pid (\d+)\)/);
    const renewer = Number(connected.match[1]);
    const killed = await db.query<{ pid: number; ok: boolean }>(
      "select pid, pg_terminate_backend(pid) as ok from pg_stat_activity where datname = current_database() and application_name = 'ripresa-worker'",
    );
    expect(killed.filter((k) => k.ok).map((k) => k.pid)).toContain(renewer);
    expect(killed.length).toBeGreaterThanOrEqual(2);
    const expiry = async (): Promise<number> =>
      (await db.query<{ expires_at: Date }>('select expires_at from ripresa.leases where task_id = $1', [id]))[0]?.expires_at.getTime() ?? 0;
    const atKill = await expiry();

    // Until the task is final or the worker is gone: kept, the lease lets the attempt finish its step;
    // lost, it expires within a lease of the kill and the worker ends (70) or runs the task again.
    let renewed = atKill;
    await waitUntil(
      async () => {
        renewed = Math.max(renewed, await expiry());
        return !worker.running || ['succeeded', 'failed', 'cancelled', 'quarantined'].includes(await taskState(db, id)) ? true : undefined;
      },
      'the task is final, or the worker has ended',
      { timeoutMs: (STEP_S + 2 * LEASE_S) * 1000, intervalMs: 100 },
    );
    expect(worker.running, worker.output()).toBe(true);
    // The lease was kept: a renewal after the kill extended it (renew refuses a lease once it has
    // expired), and the attempt that held it, epoch 1, finished, every fenced call of it accepted.
    expect(renewed).toBeGreaterThan(atKill);
    expect(await taskRow(db, id)).toMatchObject({ state: 'succeeded', epoch: '1', failures: 0, result: { ok: true, epoch: 1 } });
    expect(await fxSummary(fx, id)).toEqual({ 's1/done@1': 1, 's2/start@1': 1, 's2/end@1': 1, 's3/done@1': 1 });
    expect(worker.output()).not.toMatch(/lease not renewed|lost the lease|lease is lost/);
    // Never silent: the failure and the recovery are both logged.
    expect(worker.output()).toMatch(/WARNING ripresa\.worker: lease renewal failed/);
    expect(worker.output()).toMatch(/WARNING ripresa\.worker: renewal connection re-established/);
  });

  test('a hanging renew: the local deadline aborts the handler before the lease expires', { timeout: 90_000 }, async ({ db, fx, python }) => {
    const worker = await python.worker(WORKER);
    const id = await enqueue(db, 'fencing', 'slow', { step_secs: 4, body: 'async', record_cancel: true });
    await waitForEffect(fx, id, 's2', { phase: 'start', attempt: 1 });

    // Hold the lease row: every renew blocks on it (and times out), the way it would hang on a
    // partitioned network. (A held task row no longer would: renew answers busy for it, below.)
    // Reads aren't blocked, so the last lease the engine granted is visible.
    const blocker = await db.session();
    await blocker.query('begin');
    await blocker.query('select 1 from ripresa.leases where task_id = $1 for update', [id]);
    const { rows } = await blocker.query<{ expires_at: Date }>('select expires_at from ripresa.leases where task_id = $1', [id]);
    const expiresAt = rows[0]?.expires_at;
    if (!expiresAt) throw new Error('no lease row');

    const cancelled = await waitForEffect(fx, id, 's2', { phase: 'cancelled', attempt: 1, timeoutMs: 5_000 });
    expect(cancelled.at.getTime()).toBeLessThan(expiresAt.getTime());
    await worker.waitForLine(/lease not renewed for \S+ s \(2\/3 of the lease\); aborting its handler/);
    await worker.waitForLine(/lease renewal failed/);
    await blocker.query('rollback');

    // The engine reaps the expired lease and the same worker runs the task again from s1's checkpoint.
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    expect(await fxSummary(fx, id)).toEqual({ ...RESUMED, 's2/cancelled@1': 1 });
    expect(await taskRow(db, id)).toMatchObject({ failures: 0, losses: 1, result: { ok: true, epoch: 2 } });
  });

  test('a task row another transaction holds: renew answers busy, the worker keeps its lease, asks again and the step runs on (E03)', { timeout: 90_000 }, async ({ db, fx, python }) => {
    // A 6 s lease: renewals every 2 s, the local deadline 4 s after the last successful one, and
    // a busy lease asked for again within 0.5 s.
    const worker = await python.worker(['--queues', 'fencing', '--lease', '6', '--concurrency', '1', '--poll', '0.2']);
    const id = await enqueue(db, 'fencing', 'slow', { step_secs: 6, body: 'async', record_cancel: true });
    await waitForEffect(fx, id, 's2', { phase: 'start', attempt: 1 });

    // Hold the task row (as a child's final transition or a send does) until a renewal meets it.
    const blocker = await db.session();
    await blocker.query('begin');
    await blocker.query('select 1 from ripresa.tasks where id = $1 for no key update', [id]);
    await worker.waitForLine(new RegExp(`the lease of task ${id} is busy`), { timeoutMs: 10_000 });
    await blocker.query('rollback');

    await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('succeeded');
    expect(await fxSummary(fx, id)).toEqual({ 's1/done@1': 1, 's2/start@1': 1, 's2/end@1': 1, 's3/done@1': 1 });
    expect(await taskRow(db, id)).toMatchObject({ failures: 0, losses: 0, result: { ok: true, epoch: 1 } });
    expect(worker.output()).not.toMatch(/lost the lease|lease not renewed|lease renewal failed/);
  });

  test('SIGSTOP past the lease, then SIGCONT: the paused worker writes nothing after the takeover', { timeout: 90_000 }, async ({ db, fx, python }) => {
    const workers = await Promise.all([python.worker(WORKER), python.worker(WORKER)]);
    const id = await enqueue(db, 'fencing', 'slow', { step_secs: 3, body: 'async' });

    const first = await waitForEffect(fx, id, 's2', { phase: 'start', attempt: 1 });
    const paused = workers.find((w) => w.pid === first.pid);
    if (!paused) throw new Error('no worker owns the first attempt');
    await sleep(500);
    paused.pause();

    const takeover = await waitForEffect(fx, id, 's2', { phase: 'start', attempt: 2, timeoutMs: 10_000 });
    await sleep(2_000);
    paused.resume();
    await expect.poll(() => taskState(db, id), { timeout: 15_000 }).toBe('succeeded');
    // Never silent: the resumed worker says why it stopped. Its handler was still running past
    // the local lease deadline, so the watchdog may get there first and end the process at once;
    // so may the faulthandler backstop, whose thread needs no GIL and wakes with the watchdog's.
    await paused.waitForLine(/lease not renewed|lost the lease|lease is lost|still running at its local lease deadline|Timeout \(0:00:/, { timeoutMs: 5_000 });
    // ...and gets the time its step would have needed to "finish", if it weren't fenced.
    await sleep(3_000);

    const late = (await taskEffects(fx, id)).filter((e) => e.pid === paused.pid && e.at > takeover.at);
    expect(late).toEqual([]);
    expect(await fxSummary(fx, id)).toEqual(RESUMED);
    expect(await taskRow(db, id)).toMatchObject({ result: { ok: true, epoch: 2 } });
    if (paused.running) return;
    if (paused.exitStatus?.code === 1) {
      expect(paused.output()).toMatch(/Timeout \(0:00:\d\d(\.\d+)?\)!/);
      return;
    }
    expect(paused.exitStatus?.code).toBe(70);
    expect(paused.output()).toMatch(/CRITICAL ripresa\.worker: .* still running at its local lease deadline/);
  });
});
