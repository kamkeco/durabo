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

  // Item 1's survey of where the SDK reads a time the engine returns: tick's due_in was next_due_at
  // less statement_timestamp(), real time, while next_due_at is on the engine's clock. With the clock
  // stopped and real time past a task's run_at, due_in went negative and the idle worker ticked and
  // claimed as fast as it could (70 ticks in 2 s on 80e35c0c). Now it counts from the engine's now.
  test('an idle worker under a stopped clock keeps its poll interval once real time passes a task\'s run_at', { timeout: 60_000 }, async ({ python }) => {
    const run = await python.run('virtual_clock_leases.py', ['frozen'], { timeoutMs: 50_000 });
    expect(run.code, run.process.output()).toBe(0);
    const out = JSON.parse(run.stdout.trim().split('\n').at(-1) ?? '{}') as { ticks_in_2s: number };
    expect(out.ticks_in_2s).toBeLessThan(30); // a 0.5 s poll and the 1 s tick loop: about 6
  });
});

test.describe('python sdk: a virtual clock never moves while an attempt runs', () => {
  type Effects = { effects: [string, number, Row | null][]; aborted: number[] };
  const last = <T>(stdout: string) => JSON.parse(stdout.trim().split('\n').at(-1) ?? '{}') as T;
  const live = (out: Effects) => {
    for (const [, epoch, state] of out.effects) {
      expect(state, 'each effect ran while its own lease was live').toEqual(['running', epoch, true]);
    }
  };

  // PY17-B2, Astra's rv_py17_probe.py `jump`: one advance(20) past a 6 s lease while the handler ran
  // moved the engine's time at once, the SDK's watchdog acted in real time, and a tick reaped the
  // lease before the handler was cancelled: on 80e35c0c the effect landed after the reap in 4 of 5
  // trials. Now advance() raises testing.AttemptRunning naming the task, moves nothing, and the
  // handler ends in epoch 1 under its live lease, 5 of 5.
  test('advance() past a lease while the handler runs raises AttemptRunning naming the task, and no effect lands after a reap, 5 of 5', { timeout: 180_000 }, async ({ python }) => {
    const run = await python.run('virtual_clock_leases.py', ['jump'], { timeoutMs: 160_000 });
    expect(run.code, run.process.output()).toBe(0);
    const out = last<Effects & { trials: { task: string; raised: string | null; reap: Row; result: number }[] }>(run.stdout);
    expect(out.trials).toHaveLength(5);
    for (const trial of out.trials) {
      expect(trial.raised).toEqual(expect.stringContaining('AttemptRunning'));
      expect(trial.raised).toContain(trial.task);
      expect(trial.reap, 'the tick after the refused move reaps nothing').toEqual(['running', 1, true]);
      expect(trial.result).toBe(1);
    }
    expect(out.aborted).toEqual([]);
    expect(out.effects).toHaveLength(5);
    live(out);
  });

  test('a claim in flight during advance() runs before the move, never across it: the move waits for it, then refuses', { timeout: 120_000 }, async ({ python }) => {
    const run = await python.run('virtual_clock_leases.py', ['inflight'], { timeoutMs: 100_000 });
    expect(run.code, run.process.output()).toBe(0);
    const out = last<Effects & { task: string; waited: boolean; raised: string | null; moved: number; reap: Row; result: number }>(run.stdout);
    expect(out.waited, 'advance() waits while the claim is in flight').toBe(true);
    expect(out.raised).toEqual(expect.stringContaining('AttemptRunning'));
    expect(out.raised).toContain(out.task);
    expect(out.moved).toBe(0);
    expect(out.reap).toEqual(['running', 1, true]);
    expect(out.result).toBe(1);
    expect(out.aborted).toEqual([]);
    expect(out.effects).toHaveLength(1);
    live(out);
  });

  test('an idle worker polling while the test advances never makes advance() fail, and every claim runs at the clock\'s current time', { timeout: 120_000 }, async ({ python }) => {
    const run = await python.run('virtual_clock_leases.py', ['idle'], { timeoutMs: 100_000 });
    expect(run.code, run.process.output()).toBe(0);
    const out = last<{ refused: string[]; moved: number; probes: boolean[]; probe_values: unknown }>(run.stdout);
    expect(out.refused).toEqual([]);
    expect(out.moved).toBe(6_000);
    expect(out.probes, JSON.stringify(out.probe_values)).toEqual([true, true, true, true, true]);
  });

  test('drain(auto_advance=True) still drains an hour\'s receive timeout, a day\'s sleep and a total deadline in seconds of wall time', { timeout: 120_000 }, async ({ python }) => {
    const run = await python.run('virtual_clock_leases.py', ['drain'], { timeoutMs: 100_000 });
    expect(run.code, run.process.output()).toBe(0);
    const out = last<{ flow: string; missed: string; moved_s: number; wall: number }>(run.stdout);
    expect(out.flow).toBe('woke after TimedOut');
    expect(out.missed).toBe('failed');
    expect(out.moved_s).toBeGreaterThan(86_400 + 3_600);
    // Well under a second on an idle machine (the report's numbers); loose here, as the default suite
    // never asserts tight wall-clock timing, while real time would take a day.
    expect(out.wall).toBeLessThan(5);
    console.log(`drain: ${out.wall.toFixed(3)} s of wall time for ${out.moved_s} s of the engine's`);
  });
});
