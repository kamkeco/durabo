// A renewal that races its task's complete (S5c, E12 line 6: no failure is silent, and none is
// reported that didn't happen). The renewer renewed a fresh lease at first sight, so a short task's
// renew often reached the server after its complete had committed and was answered lost; applied
// before the worker recorded the completion, it logged "lost the lease of task ... aborting its
// handler" for a task that succeeded (48 times in S5b's warmed runs). Now a lease's first renewal
// is due lease / 3 after its claim, and once the call that ends the attempt is sent, its own answer
// decides: a renewal's lost or busy for that lease is neither logged nor acted on.
// e2e/workers/python/lease_race.py forces the order through the keeper's and the worker's own
// methods (an in-process worker each). A real lost lease still aborts and says so: fencing.e2e.ts
// (SIGSTOP past the lease), work.e2e.ts (a handler still running after its suspension) and
// transactions.e2e.ts (a lost lease commits nothing; a serialization failure after the loss).

import { expect, test } from '../../fixtures/index.ts';
import type { PythonScripts } from '../../fixtures/python.ts';

type Out = Record<string, unknown>;

async function race(python: PythonScripts, args: string[]): Promise<Out> {
  const run = await python.run('lease_race.py', args, { timeoutMs: 90_000 });
  expect(run.code, run.process.output()).toBe(0);
  return JSON.parse(run.stdout.trim().split('\n').at(-1) ?? '{}') as Out;
}

test.describe('python sdk: a renewal that races its complete', () => {
  test("a renew answered lost after the task's complete committed, applied before the worker records the completion: nothing is logged, and the task succeeds", { timeout: 120_000 }, async ({ python }) => {
    const out = await race(python, ['race']);
    // The race happened: the renew reached the server after the commit, and its answer was applied.
    expect(out).toMatchObject({ result: 1, statuses: ['lost'], applied: true });
    expect(out.lost_logged).toEqual([]);
  });

  // The trial merge of S5b (2026-11-16, conformance python waits/values-stay-out-of-logs behind
  // PgBouncer): a child's renewer renewed at first sight, its sleep committed, and the renew's lost,
  // applied before the engine's let-go was recorded, abandoned an attempt that had suspended.
  for (const [kind, what] of [['sleep', 'a sleep'], ['wait', 'a receive that waits']] as const) {
    test(`a renew answered lost after ${what} committed, applied before the worker records the suspension: the run is suspended, not abandoned, and resumes`, { timeout: 120_000 }, async ({ python }) => {
      const out = await race(python, [`race-${kind}`]);
      expect(out).toMatchObject({ result: 2, statuses: ['lost'], applied: true });
      expect(out.lost_logged).toEqual([]);
    });
  }

  test('a fresh worker running ten 0.3 s tasks under a 30 s lease makes no renew call: a lease is first renewed lease / 3 after its claim', { timeout: 120_000 }, async ({ python }) => {
    const out = await race(python, ['count', '10']);
    expect(out).toMatchObject({ tasks: 10, renews: 0, lost_logged: [] });
  });
});
