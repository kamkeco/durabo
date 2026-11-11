// A producer script that exits without closing its App exits at once (Python round 16, item 4, found
// by the docs round; e2e/workers/python/exit_unclosed.py). Before the fix, a script that enqueued
// through task.sync.enqueue and returned without closing app.sync waited 20 s at interpreter exit:
// psycopg_pool's __del__ joined each of the pool's four threads for 5 s once they could no longer
// run, with a "couldn't stop thread" warning for each. Now the SDK closes open sync pools at exit,
// while their threads still run. The bound is loose for a loaded machine; the warnings are the sharp
// signal. The async producer's pool, opened in asyncio.run, is shown to exit cleanly too.

import { expect, test } from '../../fixtures/index.ts';

test.describe('python sdk: a producer script that never closes its App', () => {
  for (const mode of ['sync', 'async'] as const) {
    test(`enqueues through the ${mode} API and exits within 2 s, without psycopg_pool's "couldn't stop thread" warnings`, { timeout: 60_000 }, async ({ db, python }) => {
      const run = await python.run('exit_unclosed.py', [mode], { timeoutMs: 45_000 });
      const exitedAt = Date.now() / 1000;
      expect(run.code, run.process.output()).toBe(0);
      const out = JSON.parse(run.stdout.trim().split('\n').at(-1) ?? '{}') as { task_id: string; done_at: number };
      expect(run.process.output()).not.toContain("couldn't stop");
      expect(exitedAt - out.done_at, 'seconds from the last line to the exit').toBeLessThan(2);
      expect(await db.one('select state from ripresa.tasks where id = $1', [out.task_id])).toEqual({ state: 'ready' });
    });
  }
});
