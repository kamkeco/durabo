// A virtual clock's leases are real time (Python round 18; e2e/workers/python/virtual_clock_leases.py).
// The coordinator's decision after PY17-B1 and PY17-B2: the SDK's lease timers (renewal cadence,
// local lease deadline, watchdog) always run on real monotonic time, and a VirtualClock moves only the
// engine's time (ripresa.fake_now), never while an attempt holds a lease.

import { expect, test } from '../../fixtures/index.ts';

type Row = [string, number, boolean];

test.describe('python sdk: a virtual clock moves only the engine, and leases run on real time', () => {
  // PY17-B1, Astra's rv_py17_probe.py `running`: a worker already running, and both producer pools,
  // kept across a normal reinstall of the database as production, the clock never moved. Before the
  // fix (80e35c0c) the worker's renewal and watchdog ran on the frozen virtual clock while the
  // production engine expired the lease in real time: 7 s later tick reaped it (scheduled, epoch 1)
  // and the released handler's effect landed after the reap, in both cases below. Now the worker
  // renews in real time: through a connection that asks (it refuses, and the watchdog aborts the
  // handler before the lease ends), or through one synced before (it renews, and the lease holds).
  type Out = {
    sync_enqueue: string; async_enqueue: string; after_7s: Row; aborted_before_release: number[]; results?: number[];
    effects: [string, number, Row | null][]; aborted: number[]; worker_end: string | null; warm?: number; claimed: boolean;
  };
  const parse = (stdout: string) => JSON.parse(stdout.trim().split('\n').at(-1) ?? '{}') as Out;

  test('a running worker kept across a production reinstall: its first real-time renewal refuses the install, the handler is aborted before the reap, and no effect lands after it', { timeout: 120_000 }, async ({ python }) => {
    const run = await python.run('virtual_clock_leases.py', ['running'], { timeoutMs: 100_000 });
    expect(run.code, run.process.output()).toBe(0);
    const out = parse(run.stdout);
    // The kept producer connections synced before the reinstall and the clock never moved, so they
    // don't ask again; the guard is the worker's: its renewal, in real time, opens a connection.
    expect([out.sync_enqueue, out.async_enqueue]).toEqual(['accepted', 'accepted']);
    expect(out.worker_end).toBe('NotATestInstall');
    if (out.claimed) {
      // The usual path: the first renewal's connection refuses the production install.
      expect(run.process.output()).toContain("the installation isn't a test install");
      expect(out.aborted_before_release, 'aborted at 2/3 of the lease, before the engine expired it').toEqual([1]);
      expect(out.after_7s.slice(1)).toEqual([1, false]);
      expect(out.after_7s[0]).not.toBe('running'); // the production engine reaped it, in real time
    } else {
      // The listener reconnected while the database had no installation: refused before any claim.
      expect(out.aborted).toEqual([]);
    }
    expect(out.effects, 'no effect after the reap').toEqual([]);
  });

  test('a worker whose renewal connection synced before a production reinstall renews against the production engine in real time, and every effect runs under a live lease', { timeout: 120_000 }, async ({ python }) => {
    const run = await python.run('virtual_clock_leases.py', ['warm'], { timeoutMs: 100_000 });
    expect(run.code, run.process.output()).toBe(0);
    const out = parse(run.stdout);
    expect(out.warm).toBe(1);
    expect(out.after_7s, 'still running in epoch 1 after 7 s of real time and a tick').toEqual(['running', 1, false]);
    expect(out.aborted_before_release).toEqual([]);
    expect(out.results).toEqual([1, 1]);
    expect(out.aborted).toEqual([]);
    expect(out.effects).toHaveLength(2);
    for (const [, epoch, state] of out.effects) {
      expect(state, 'each effect ran while its own lease was live').toEqual(['running', epoch, false]);
    }
  });
});
