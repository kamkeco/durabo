// A virtual clock never moves backward (PY16-B1, Python round 17; e2e/workers/python/virtual_clock_jump.py).
// Astra's rv_py16_probe.py `reverse` scenario set a used clock 100 s back, then claimed a task with a
// 6 s lease and advanced eight seconds: before the fix the engine's time moved while monotonic time
// waited for the round-16 high-water mark, tick reaped the lease while its handler still ran, and the
// handler's effect ran in epochs 1 and 2. Now a backward set() raises ValueError before any use and
// while a lease is held, and moves nothing; advance() and a forward set() move wall and monotonic
// time by the same amount, so the lease renews all the way and the task ends in epoch 1. A forward
// jump still expires what it should: virtual-time.e2e.ts's lease_expiry.

import { expect, test } from '../../fixtures/index.ts';

type Back = { raised: string | null; moved: boolean[] };

test.describe('python sdk: a virtual clock never moves backward', () => {
  test('a backward set() raises ValueError before and after use and moves nothing; advance and a forward set move wall and monotonic time alike, and the held lease renews', { timeout: 120_000 }, async ({ python }) => {
    const run = await python.run('virtual_clock_jump.py', [], { timeoutMs: 100_000 });
    expect(run.code, run.process.output()).toBe(0);
    const out = JSON.parse(run.stdout.trim().split('\n').at(-1) ?? '{}') as {
      before_use: Back; while_held: Back; forward_set: number; held: { aborted: number[]; engine: [string, number, boolean, number] };
      moves: [number, number][]; renewed: [string, number, boolean, number]; result: string; aborted: number[];
    };
    for (const step of ['before_use', 'while_held'] as const) {
      expect(out[step].raised, `${step}: set() back raises`).toEqual(expect.stringContaining('never moves backward'));
      expect(out[step].moved, `${step}: wall, monotonic time and generation stay`).toEqual([false, false, false]);
    }
    expect(out.forward_set).toBe(10);
    expect(out.held.aborted).toEqual([]);
    expect(out.held.engine.slice(0, 3)).toEqual(['running', 1, true]);
    const expected = [2.1, 4.2, 6.3, 8.4, 8.9];
    expect(out.moves).toHaveLength(expected.length);
    out.moves.forEach(([wall, mono], i) => {
      expect(wall).toBeCloseTo(expected[i]!, 6);
      expect(mono, `move ${i}: monotonic time moved as far as the wall`).toBeCloseTo(wall, 6);
    });
    expect(out.renewed.slice(0, 3)).toEqual(['running', 1, true]);
    expect(out.result).toBe('epoch 1');
    expect(out.aborted).toEqual([]);
  });
});
