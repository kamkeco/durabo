// A virtual clock's monotonic time follows the engine's time, never ahead of it (PY15-B2, Python
// round 16; e2e/workers/python/virtual_clock_jump.py). Astra's rv_py15_jump_probe.py set the clock
// 100 s back and then to where it was: before the fix monotonic time counted the return as 100 s
// elapsed, and the worker cancelled the handler and abandoned a lease the engine still held with all
// 6 s left. Now monotonic time moves only past the wall clock's high-water mark: a round trip through
// set or advance moves nothing local, the handler keeps running, the engine's lease stays, and past
// the mark the renewal comes as on a clock that never went back. A forward jump still expires what it
// should: virtual-time.e2e.ts's lease_expiry.

import { expect, test } from '../../fixtures/index.ts';

type Engine = [string, number, boolean, number];

test.describe('python sdk: a virtual clock moved back and forth', () => {
  test('a round trip of the wall clock keeps the lease and the handler running; past the high-water mark the lease renews', { timeout: 120_000 }, async ({ python }) => {
    const run = await python.run('virtual_clock_jump.py', [], { timeoutMs: 100_000 });
    expect(run.code, run.process.output()).toBe(0);
    const out = JSON.parse(run.stdout.trim().split('\n').at(-1) ?? '{}') as Record<string, { mono_delta: number; aborted: number[]; engine: Engine }> & { result: string; aborted: number[] };
    for (const step of ['set_round_trip', 'advance_round_trip'] as const) {
      expect(out[step]!.mono_delta, `${step}: no monotonic time`).toBe(0);
      expect(out[step]!.aborted, `${step}: the handler still runs`).toEqual([]);
      const [state, epoch, held, left] = out[step]!.engine;
      expect({ state, epoch, held }).toEqual({ state: 'running', epoch: 1, held: true });
      expect(left).toBeCloseTo(6, 3); // the engine's clock is where it was: all of the lease left
    }
    expect(out.renewed!.mono_delta).toBeCloseTo(2.1, 6);
    expect(out.renewed!.engine[3]).toBeCloseTo(6, 3); // renewed at the clock's new instant
    expect(out.result).toBe('epoch 1');
    expect(out.aborted).toEqual([]);
  });
});
