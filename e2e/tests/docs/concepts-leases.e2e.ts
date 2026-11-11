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
      const { id } = await db.one<{ id: string }>("select id from ripresa_test.tasks where task = 'charge'");
      expect(lines(worker, 'charging ')).toEqual([expect.stringMatching(new RegExp(`^charging o-1 with key ${id}:\\d+:charge, token ${id}:1$`))]);
      await worker.kill();
    } finally {
      rmSync(at.dir, { recursive: true, force: true });
    }
  });

  // Review S2 (slice 4): the late-reply guarantee linked only the engine's lease-minting test, which
  // starts no worker. Its proof is the SDK's delayed-reply regression; the engine's test stays beside
  // it, for when the lease starts. (failure-model.e2e.ts checks that both titles exist.)
  test("the late-reply guarantee links the SDK's delayed-reply regression, and the engine's lease-minting test beside it", () => {
    const md = docPage('concepts/leases.md').markdown;
    const paragraph = md.split('\n\n').find((p) => p.startsWith('A claim whose reply came late runs nothing')) ?? '';
    const links = [...paragraph.matchAll(/\]\((\.\.\/[^)]+\.e2e\.ts)\)/g)].map((m) => m[1]);
    expect(links, paragraph).toEqual(['../../../e2e/tests/sdk-python/late-claim.e2e.ts', '../../../e2e/tests/claims/late.e2e.ts']);
  });

  // Review S3 (slice 4): the fence's answer had no exceptions, and the key had only its first run's
  // format. The page now gives renew's `lost`, the exact repeat's original answer (OI-15; still no
  // write), and the key after continue_as_new, each linked to the test that shows it.
  test("the fence's answers and the idempotency key's formats are the reference's, each linked to its test", () => {
    const md = docPage('concepts/leases.md').markdown;
    const fence = md.split('\n\n').find((p) => p.startsWith('Every write a worker makes for a task')) ?? '';
    expect(fence).toContain('writes nothing and gets `lease_lost`\n(`renew` answers `lost`)');
    expect(fence).toMatch(/an exact repeat of the call\s+that ended the attempt/);
    expect(fence).toMatch(/grants no authority\s+\(\[each call that ends an attempt answers a repeat with its original response, and changes nothing\]\(\.\.\/\.\.\/\.\.\/e2e\/tests\/engine\/replies\.e2e\.ts\)\)/);
    const key = md.split('\n- ').find((p) => p.startsWith('`ctx.idempotency_key(step)`')) ?? '';
    expect(key).toMatch(/`\{task_id\}:\{seq\}:\{step\}` in the task's first run, and\s+`\{task_id\}:r\{run\}:\{seq\}:\{step\}` in each run after a `continue_as_new`/);
    expect(key).toContain('(../../../e2e/tests/sdk-python/keys.e2e.ts)');
  });
});
