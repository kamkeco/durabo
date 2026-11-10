// The maintenance loop honours a tick report's due-now (Python round 18, item 4; STATUS, the queue's
// "the Python SDK's maintenance loop discards _tick()'s due time"; e2e/workers/python/tick_due_now.py).
// A worker whose only slot is busy ticks from its maintenance loop alone. While tick's report says
// something is due now (due_in 0: promote stopped at its bound behind 30,000 tasks that came due at
// once), the loop ticks again at once, after a 10 ms floor that lets claims and handlers in. Before,
// it waited about a second between ticks whatever the report said.

import { expect, test } from '../../fixtures/index.ts';

test.describe('python sdk: the maintenance loop and tick\'s due-now', () => {
  test('a busy worker ticks again at once, after its floor, while tick reports something due now', { timeout: 180_000 }, async ({ python }) => {
    const run = await python.run('tick_due_now.py', [], { timeoutMs: 160_000 });
    expect(run.code, run.process.output()).toBe(0);
    const out = JSON.parse(run.stdout.trim().split('\n').at(-1) ?? '{}') as { left: number; ticks: [number, number, number | null][] };
    expect(out.left, 'the backlog was promoted').toBe(0);
    const gaps: number[] = [];
    out.ticks.forEach(([, end, dueIn], i) => {
      const next = out.ticks[i + 1];
      if (dueIn !== null && dueIn <= 0 && next) gaps.push(next[0] - end);
    });
    console.log(`ticks: ${out.ticks.length}; gaps after due-now: ${gaps.map((g) => g.toFixed(3)).join(', ')}`);
    expect(gaps.length, 'the backlog took more than one tick').toBeGreaterThanOrEqual(1);
    // Generous against load: a loop that ignores due-now waits about a second (0.86 to 0.90 s measured
    // on 80e35c0c's SDK; 11 to 14 ms with the fix).
    const sorted = [...gaps].sort((a, b) => a - b);
    expect(sorted[Math.floor(sorted.length / 2)]!, 'the median pause after a due-now report').toBeLessThan(0.5);
    expect(sorted[0]!, 'the floor between ticks').toBeGreaterThanOrEqual(0.005);
  });
});
