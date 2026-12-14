// The in-process testing worker (E12's testing kit; Python round 15, item 2):
// ripresa.testing.worker runs the production Worker on the test's own event loop with a virtual
// clock (e2e/workers/python/inproc.py). drain(auto_advance=True) claims and ticks until nothing is
// due or running, then moves the clock to the next due moment: a workflow with a step, a week's
// sleep, a child and a message comes to its result without waiting for any of that time. A sync
// handler still running past its local lease deadline raises testing.StuckHandler in the test,
// where a production worker ends the process with 70: since round 18 on real time, with a short
// lease whose renewals' answers a fault point drops (the clock can't move while the attempt runs).

import { expect, test } from '../../fixtures/index.ts';

async function scenario(python: Parameters<Parameters<typeof test>[2]>[0]['python'], name: string): Promise<Record<string, unknown>> {
  const run = await python.run('inproc.py', [name], { timeoutMs: 90_000 });
  expect(run.code, run.process.output()).toBe(0);
  return JSON.parse(run.stdout.trim().split('\n').at(-1) ?? '{}') as Record<string, unknown>;
}

test.describe('python sdk: the in-process testing worker', () => {
  test('drain(auto_advance=True) takes a workflow with a step, a week\'s sleep, a child and a message to its result in under a second', { timeout: 120_000 }, async ({ python }) => {
    const out = await scenario(python, 'flow');
    expect(out.result).toEqual({ one: 1, child: 42, message: { from: 'child' } });
    console.log(`workflow: ${out.moved_s} virtual seconds in ${out.wall} real seconds`);
    expect(out.moved_s as number).toBeGreaterThanOrEqual(604_800);
    expect(out.moved_s as number).toBeLessThan(604_801);
    expect(out.wall as number).toBeLessThan(1);
  });

  test('a sync handler still running past its local lease deadline raises StuckHandler in the test, and the process does not end with 70', { timeout: 120_000 }, async ({ python }) => {
    const out = await scenario(python, 'stuck');
    expect(out.stuck).toBe(true);
    expect(out.message as string).toMatch(/user code of this attempt is still running at its local lease deadline/);
  });
});
