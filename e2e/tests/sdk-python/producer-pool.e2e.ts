// Long-lived objects a handler starts (review 7, F1): the app's async producer pool, and an
// application's own. Before the fix the producer pool was opened inside the first handler that
// enqueued through `app`, so its own tasks, which add connections and replace lost and expired ones,
// were pieces of that attempt, cancelled when it ended: afterwards a lost connection was never
// replaced, every enqueue waited 30 s for PoolTimeout, and app.close() raised CancelledError.
// `ripresa.untracked()` gives an application's own objects the same way out. The scenarios run in
// e2e/workers/python/apppool.py, a worker in its own process; tasks there fail for good on a first
// failure.

import { expect, test } from '../../fixtures/index.ts';

interface Round {
  readonly round: number;
  readonly states: string[];
  readonly results: ({ tries: number | null; errors: string[] } | null)[];
  readonly errors: (string | null)[];
}

function report(stdout: string): Record<string, unknown>[] {
  return stdout.split('\n').filter((line) => line.startsWith('{')).map((line) => JSON.parse(line) as Record<string, unknown>);
}

test.describe('python sdk: long-lived objects a handler starts', () => {
  test("the app's producer pool outlives the attempt that opened it: its own tasks run on, a connection whose server process ended is replaced, and app.close() returns", { timeout: 120_000 }, async ({ python }) => {
    const run = await python.run('apppool.py', ['pool'], { timeoutMs: 100_000 });
    const lines = report(run.stdout);
    const rounds = lines.filter((line) => typeof line.round === 'number') as unknown as Round[];
    expect(rounds.map((r) => r.round)).toEqual([0, 1]);
    const [before, after] = rounds;
    expect(before).toMatchObject({ states: ['succeeded', 'succeeded'], errors: [null, null] });
    expect(before?.results.map((r) => r?.tries)).toEqual([1, 1]);
    const pool = lines.find((line) => 'pool_tasks' in line);
    expect(pool?.pool_tasks).toBeGreaterThan(0);
    expect(pool?.still_running).toBe(pool?.pool_tasks);
    expect((lines.find((line) => 'terminated' in line)?.terminated as number[]).length).toBeGreaterThan(0);
    // psycopg_pool hands out what it holds, dead or not. A connection the server ended while it was
    // idle is found so before the call is sent, without a round trip, and the call goes to another
    // (the stale-connection decision, round 8): each handler's first enqueue succeeds. Before, the
    // first call on each dead connection failed with AdminShutdown and the handler had to try again.
    expect(after).toMatchObject({ states: ['succeeded', 'succeeded'], errors: [null, null] });
    expect(after?.results.map((r) => [r?.tries, r?.errors])).toEqual([[1, []], [1, []]]);
    expect(lines.find((line) => 'stop' in line)?.stop).toBe('returned');
    expect(lines.find((line) => 'close' in line)?.close).toBe('returned');
    expect(run.code).toBe(0);
  });

  test("an application object a handler starts inside ripresa.untracked() isn't the attempt's: the outcome doesn't wait for its executor job, its background task runs on and serves later handlers", { timeout: 120_000 }, async ({ python }) => {
    const run = await python.run('apppool.py', ['untracked'], { timeoutMs: 100_000 });
    const lines = report(run.stdout);
    const byKind = (kind: string) => lines.find((line) => line.kind === kind);
    // The control: started without it, the object's job holds the outcome back until it ends, and
    // the completion cancels its background task.
    expect(byKind('tracked')).toMatchObject({ settled_before_release: 'running', state: 'succeeded', ticker_then: 'cancelled' });
    expect(byKind('untracked')).toMatchObject({ settled_before_release: 'succeeded', state: 'succeeded', ticker_then: 'running' });
    const reads = lines.find((line) => 'reads' in line)?.reads as { ticks: number; ticker: string }[];
    expect(reads.map((r) => r.ticker)).toEqual(['running', 'running']);
    expect(reads[1]?.ticks).toBeGreaterThan(reads[0]?.ticks ?? Number.MAX_SAFE_INTEGER);
    expect(lines.find((line) => 'stop' in line)?.stop).toBe('returned');
    expect(lines.find((line) => 'ticker_after_stop' in line)?.ticker_after_stop).toBe('running');
    expect(run.code).toBe(0);
  });
});
