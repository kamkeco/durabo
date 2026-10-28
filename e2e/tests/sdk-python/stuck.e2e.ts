// Handlers that don't stop when their lease is lost, behind a real partition. Worker A reaches
// PostgreSQL through a proxy that goes silent (a blackhole: no bytes, no errors); worker B is
// direct and takes the task over once A's lease expires. The handlers' effects aren't guarded by
// ensure_lease: they land in the ledger on a direct connection, the way an external system sees
// them, and none of A's may land after B's first. A sync handler, an async handler that blocks the
// event loop and one that swallows every CancelledError can't be stopped, so A must end itself
// (exit status 70) before its lease expires; one that swallows only the first cancellation is
// stopped by the next, and A lives on.

import type { FxEntry } from '../../fixtures/index.ts';
import { expect, test } from '../../fixtures/index.ts';
import { enqueue, taskEffects, taskRow, taskState, waitForEffect } from './support.ts';

const EXIT_STUCK_HANDLER = 70;
const ARGS = ['--queues', 'stuck', '--lease', '4', '--concurrency', '1', '--poll', '0.1'];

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
      const b = await python.worker(ARGS, { name: 'worker-b' });

      const exit = await a.waitForExit({ timeoutMs: 10_000 });
      // At once, on the database's clock: epoch 1 still holds the lease, and it hasn't expired.
      const seen = await db.one<{ now: Date; expires_at: Date; epoch: string }>(
        `select clock_timestamp() as now, l.expires_at, t.epoch
           from ripresa.tasks t join ripresa.leases l on l.task_id = t.id where t.id = $1`,
        [id],
      );
      expect(exit.code).toBe(EXIT_STUCK_HANDLER);
      expect(Number(seen.epoch)).toBe(1);
      expect(seen.now.getTime()).toBeLessThan(seen.expires_at.getTime());
      expect(a.output()).toContain(`CRITICAL ripresa.worker: task ${id} (epoch 1): user code of this attempt is still running at its local lease deadline`);

      await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
      expect(await taskRow(db, id)).toMatchObject({ result: 2, failures: 1 });
      const old = await expectFenced(fx, id, b.pid);
      if (task === 'stuck_swallow') expect(old.map((e) => e.phase)).toContain('cancelled');
    });
  }

  test('an async handler that swallows the first cancellation is stopped by the next one', { timeout: 90_000 }, async ({ db, fx, network, python }) => {
    const proxy = await network.proxy({ name: 'worker-a' });
    const a = await python.worker(ARGS, { name: 'worker-a', env: { RIPRESA_DSN: proxy.url } });
    const id = await enqueue(db, 'stuck', 'swallow_once', { secs: 15 });
    await waitForEffect(fx, id, 'work', { phase: 'start', attempt: 1 });

    proxy.blackhole();
    await waitForEffect(fx, id, 'work', { phase: 'cancelled', attempt: 1, timeoutMs: 10_000 });
    await a.waitForLine(new RegExp(`task ${id}: attempt 1 abandoned after losing its lease`), { timeoutMs: 5_000 });
    const b = await python.worker(ARGS, { name: 'worker-b' });

    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    expect(await taskRow(db, id)).toMatchObject({ result: 2, failures: 1 });
    const old = await expectFenced(fx, id, b.pid);
    expect(old.map((e) => e.phase)).toEqual(['start', 'cancelled']);
    // The handler ended, so nothing had to end the process.
    expect(a.running).toBe(true);
    expect(a.output()).not.toContain('CRITICAL');
  });
});
