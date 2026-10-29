// Leases and fencing in the Python SDK, mirroring research/pgtask/p3_fencing.py: a slow step under a
// short lease, a crashed worker, a paused one, dropped connections and a hanging renew. Every side
// effect lands in the e2e ledger on its own connection, so exactly-once is counted, not inferred.

import { expect, test } from '../../fixtures/index.ts';
import { dbNow, enqueue, fxSummary, seconds, sleep, taskEffects, taskRow, taskState, waitForEffect } from './support.ts';

const WORKER = ['--queues', 'fencing', '--lease', '2', '--concurrency', '1', '--poll', '0.2'];
const RESUMED = { 's1/done@1': 1, 's2/start@1': 1, 's2/start@2': 1, 's2/end@2': 1, 's3/done@2': 1 };

test.describe('python sdk: leases', () => {
  for (const [task, body] of [
    ['slow', 'async'],
    ['slow', 'blocking'],
    ['slow', 'busy'],
    ['slow_sync', 'blocking'],
    ['slow_sync', 'busy'],
  ] as const) {
    test(`a 5 s step under a 2 s lease runs once (${task}, ${body})`, { timeout: 90_000 }, async ({ db, fx, python }) => {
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
    expect(await taskRow(db, id)).toMatchObject({ failures: 1, result: { ok: true, epoch: 2 } });
  });

  test('dropped connections: the worker reconnects, keeps its lease and runs every step once', { timeout: 90_000 }, async ({ db, fx, python }) => {
    const worker = await python.worker(WORKER);
    const id = await enqueue(db, 'fencing', 'slow', { step_secs: 3, body: 'async' });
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

    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    expect(await fxSummary(fx, id)).toEqual({ 's1/done@1': 1, 's2/start@1': 1, 's2/end@1': 1, 's3/done@1': 1 });
    expect(await taskRow(db, id)).toMatchObject({ failures: 0, result: { ok: true, epoch: 1 } });
    // Never silent: the failure and the recovery are both logged.
    expect(worker.output()).toMatch(/WARNING ripresa\.worker: lease renewal failed/);
    expect(worker.output()).toMatch(/WARNING ripresa\.worker: renewal connection re-established/);
  });

  test('a hanging renew: the local deadline aborts the handler before the lease expires', { timeout: 90_000 }, async ({ db, fx, python }) => {
    const worker = await python.worker(WORKER);
    const id = await enqueue(db, 'fencing', 'slow', { step_secs: 4, body: 'async', record_cancel: true });
    await waitForEffect(fx, id, 's2', { phase: 'start', attempt: 1 });

    // Hold the task row: every renew blocks on it (and times out), the way it would hang on a
    // partitioned network. Reads aren't blocked, so the last lease the engine granted is visible.
    const blocker = await db.session();
    await blocker.query('begin');
    await blocker.query('select 1 from ripresa.tasks where id = $1 for update', [id]);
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
    expect(await taskRow(db, id)).toMatchObject({ failures: 1, result: { ok: true, epoch: 2 } });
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
