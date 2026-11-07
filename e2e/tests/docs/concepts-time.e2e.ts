// Concepts, "Time" (site/docs/concepts/time.md): its sample runs as the page has it (concepts.ts
// says how), on the virtual clock. A process keeps the instant its connections started with, so
// each worker starts after the clock moved, as a worker restarted at that time would.

import { rmSync } from 'node:fs';

import { expect, test } from '../../fixtures/index.ts';
import { waitUntil } from '../../support/wait.ts';
import { lines, python, script } from './concepts.ts';
import { docPage } from './support.ts';

test.describe('docs: concepts, time', () => {
  test("the reminder runs an hour after the enqueue and wakes a day later, by the database's clock across worker restarts", { timeout: 240_000 }, async ({ clock, db, procs }) => {
    const at = script(docPage('concepts/time.md').sample('remind'), db.url);
    const T0 = Date.parse('2030-01-01T00:00:00.000Z');
    const iso = (ms: number): string => new Date(ms).toISOString();
    const task = async () => (await db.query<{ state: string; run_at: Date }>("select state, run_at from ripresa.tasks where task = 'remind'"))[0];
    try {
      await clock.set(iso(T0));
      await clock.followDatabase();
      let worker = await python(procs, 'concepts-worker-1', at, ['worker']);
      const main = await python(procs, 'concepts-main', at);
      // Enqueued to run in an hour: nothing runs before.
      const enqueued = await waitUntil(task, 'the remind task', { timeoutMs: 90_000 });
      expect(enqueued.state).toBe('scheduled');
      expect(enqueued.run_at.toISOString()).toBe(iso(T0 + 3_600_000));
      await worker.kill();
      expect(lines(worker, 'reminder for ')).toEqual([]);

      // An hour later it runs, and sleeps a day from then.
      await clock.advance(3_601_000);
      worker = await python(procs, 'concepts-worker-2', at, ['worker']);
      await worker.waitForLine(/^reminder for ada set$/, { timeoutMs: 90_000 });
      await expect.poll(async () => (await task())?.state, { timeout: 60_000 }).toBe('scheduled');
      expect((await task())?.run_at.toISOString()).toBe(iso(T0 + 3_601_000 + 86_400_000));
      await worker.kill();
      expect(lines(worker, 'reminded ')).toEqual([]);

      // A day later another worker wakes it; the step before the sleep doesn't run again.
      await clock.advance(86_400_000);
      worker = await python(procs, 'concepts-worker-3', at, ['worker']);
      await worker.waitForLine(/^reminded ada$/, { timeoutMs: 90_000 });
      const exit = await main.waitForExit({ timeoutMs: 120_000 });
      expect(exit.code, main.output()).toBe(0);
      expect(main.output('out').trim().split('\n').at(-1)).toBe('reminded ada');
      expect(lines(worker, 'reminder for ')).toEqual([]);
      await worker.kill();
    } finally {
      rmSync(at.dir, { recursive: true, force: true });
    }
  });
});
