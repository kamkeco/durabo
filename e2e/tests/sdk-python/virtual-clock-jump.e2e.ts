// A virtual clock never moves backward (PY16-B1, Python round 17; e2e/workers/python/virtual_clock_jump.py).
// Astra's rv_py16_probe.py `reverse` scenario set a used clock 100 s back, then claimed a task with a
// 6 s lease and advanced eight seconds: tick reaped the lease while its handler still ran, and the
// handler's effect ran in epochs 1 and 2. Now a backward set() raises ValueError before, during and
// after use and moves nothing. Since round 18 the clock moves only the engine's time and never while
// an attempt runs: a forward move while the lease is held raises testing.AttemptRunning
// (virtual-clock-leases.e2e.ts has Astra's `jump`), and between attempts each move lands as asked.

import { expect, test } from '../../fixtures/index.ts';

type Back = { raised: string | null; moved: boolean[] };

test.describe('python sdk: a virtual clock never moves backward', () => {
  test('a backward set() raises ValueError before, during and after use and moves nothing; a forward move while a lease is held raises AttemptRunning; between attempts advance and a forward set move the engine\'s instant as asked', { timeout: 120_000 }, async ({ python }) => {
    const run = await python.run('virtual_clock_jump.py', [], { timeoutMs: 100_000 });
    expect(run.code, run.process.output()).toBe(0);
    const out = JSON.parse(run.stdout.trim().split('\n').at(-1) ?? '{}') as {
      before_use: Back; while_held: Back; after_use: Back; forward_set: number; forward_while_held: string | null;
      forward_moved: boolean[]; held: { aborted: number[]; engine: [string, number, boolean, number] };
      moves: number[]; generations: number; result: string; aborted: number[];
    };
    for (const step of ['before_use', 'while_held', 'after_use'] as const) {
      expect(out[step].raised, `${step}: set() back raises`).toEqual(expect.stringContaining('never moves backward'));
      expect(out[step].moved, `${step}: wall and generation stay`).toEqual([false, false]);
    }
    expect(out.forward_set).toBe(10);
    expect(out.forward_while_held).toEqual(expect.stringContaining("doesn't move while an attempt runs"));
    expect(out.forward_moved).toEqual([false, false]);
    expect(out.held.aborted).toEqual([]);
    expect(out.held.engine.slice(0, 3)).toEqual(['running', 1, true]);
    expect(out.result).toBe('epoch 1');
    expect(out.aborted).toEqual([]);
    const expected = [2.1, 4.2, 6.3, 8.4, 8.9];
    expect(out.moves).toHaveLength(expected.length);
    out.moves.forEach((wall, i) => expect(wall).toBeCloseTo(expected[i]!, 6));
    expect(out.generations).toBe(5);
  });
});
