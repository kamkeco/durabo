// The worker's transaction pools (review 6, R6-1): the connections ctx.transaction runs on when the
// step has none of its own belong to the worker, not to the attempt that happens to use them first.
// Before the fix the async pool was opened inside the first handler that needed it, so its own
// tasks, which add connections and replace lost and expired ones, were pieces of that attempt,
// cancelled when it ended: afterwards a lost or expired connection was never replaced, every step
// timed out waiting for one, and stop() raised CancelledError. e2e/workers/python/txpool.py runs a
// worker in its own process and reports what it saw; tasks there fail for good on a first failure.

import { expect, test } from '../../fixtures/index.ts';

interface Round {
  readonly round: number;
  readonly states: string[];
  readonly results: ({ epoch: number; pid: number } | null)[];
  readonly errors: (string | null)[];
}

function report(stdout: string): Record<string, unknown>[] {
  return stdout.split('\n').filter((line) => line.startsWith('{')).map((line) => JSON.parse(line) as Record<string, unknown>);
}

function rounds(lines: Record<string, unknown>[]): Round[] {
  return lines.filter((line) => typeof line.round === 'number') as unknown as Round[];
}

function expectFirstTry(round: Round | undefined): void {
  expect(round, 'the round ran').toBeDefined();
  expect({ round: round?.round, states: round?.states, errors: round?.errors }).toEqual({
    round: round?.round,
    states: ['succeeded', 'succeeded', 'succeeded'],
    errors: [null, null, null],
  });
  expect(round?.results.map((r) => r?.epoch)).toEqual([1, 1, 1]);
}

test.describe('python sdk: the transaction pools', () => {
  for (const kind of ['async', 'sync'] as const) {
    test(`the pool's own work outlives the attempts that used it: a connection whose server process ended is replaced and the next steps succeed in their first attempt; run() returns after stop() (${kind} handlers)`, { timeout: 120_000 }, async ({ python }) => {
      const run = await python.run('txpool.py', [kind, 'dies'], { timeoutMs: 100_000 });
      const lines = report(run.stdout);
      const [before, after] = rounds(lines);
      expectFirstTry(before);
      const pool = lines.find((line) => 'pool_tasks' in line);
      expect(pool?.pool_tasks).toBeGreaterThan(0);
      expect(pool?.still_running).toBe(pool?.pool_tasks);
      const terminated = lines.find((line) => 'terminated' in line)?.terminated as number[];
      expect(terminated.length).toBeGreaterThan(0);
      expectFirstTry(after);
      for (const result of after?.results ?? []) expect(terminated).not.toContain(result?.pid);
      expect(lines.find((line) => 'stop' in line)?.stop).toBe('returned');
      expect(run.code).toBe(0);
    });

    test(`connections past the pool's lifetime are replaced, round after round, and every step succeeds in its first attempt (${kind} handlers)`, { timeout: 120_000 }, async ({ python }) => {
      const run = await python.run('txpool.py', [kind, 'lifetime'], { timeoutMs: 100_000 });
      const lines = report(run.stdout);
      const all = rounds(lines);
      expect(all.map((round) => round.round)).toEqual([0, 1, 2, 3, 4]);
      for (const round of all) expectFirstTry(round);
      // Each round after the first finds every connection expired (lifetime 1 s, rounds 1.3 s
      // apart): what it used is closed when returned, and the pool connects again.
      const stats = lines.find((line) => 'stats' in line)?.stats as { connections_num: number };
      expect(stats.connections_num).toBeGreaterThanOrEqual(4);
      expect(lines.find((line) => 'stop' in line)?.stop).toBe('returned');
      expect(run.code).toBe(0);
    });

    // Astra's audit, PYA-B3: the attempt is checked right before the step's function, after the
    // connection is acquired, BEGIN has run and the transaction's id is read. The pool hook marks the
    // lease lost as the keeper would, and lets the step go on; the function must not start in that
    // attempt, but in the next one, after the lease ran out. Before the fix it started at epoch 1.
    for (const where of ['acquire', 'xact'] as const) {
      test(`a lease lost while a transactional step's connection is acquired or its transaction begins: the function never starts in that attempt (${kind} handlers, ${where})`, { timeout: 90_000 }, async ({ python }) => {
        const run = await python.run('txloss.py', [kind, where], { timeoutMs: 80_000 });
        expect(run.code).toBe(0);
        expect(report(run.stdout).at(-1)).toEqual({ lost: [1], started: [2], state: 'succeeded', epoch: 2, result: 2 });
      });
    }
  }
});
