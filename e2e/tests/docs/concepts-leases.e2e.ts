// Concepts, "Leases and fencing" (site/docs/concepts/leases.md): its sample runs as the page has
// it (concepts.ts says how).

import { rmSync } from 'node:fs';

import { expect, test } from '../../fixtures/index.ts';
import { lines, runBeside, script } from './concepts.ts';
import { docPage } from './support.ts';

test.describe('docs: concepts, leases and fencing', () => {
  test("the charge carries the task's idempotency key and its epoch-1 fencing token", { timeout: 180_000 }, async ({ db, procs }) => {
    const at = script(docPage('concepts/leases.md').sample('charge'), db.url);
    try {
      const { worker, printed } = await runBeside(procs, at);
      expect(printed.at(-1)).toBe('ch-o-1');
      const { id } = await db.one<{ id: string }>("select id from ripresa.tasks where task = 'charge'");
      expect(lines(worker, 'charging ')).toEqual([expect.stringMatching(new RegExp(`^charging o-1 with key ${id}:\\d+:charge, token ${id}:1$`))]);
      await worker.kill();
    } finally {
      rmSync(at.dir, { recursive: true, force: true });
    }
  });
});
