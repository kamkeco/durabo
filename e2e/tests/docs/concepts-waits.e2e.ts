// Concepts, "Waits and child workflows" (site/docs/concepts/waits.md): its sample runs as the page
// has it (concepts.ts says how).

import { rmSync } from 'node:fs';

import { expect, test } from '../../fixtures/index.ts';
import { lines, runBeside, script } from './concepts.ts';
import { docPage } from './support.ts';

test.describe('docs: concepts, waits and child workflows', () => {
  test('both thumbnails once, and the approval sent before the receive taken from the mailbox', { timeout: 180_000 }, async ({ db, procs }) => {
    const at = script(docPage('concepts/waits.md').sample('publish'), db.url);
    try {
      const { worker, printed } = await runBeside(procs, at);
      expect(printed.at(-1)).toBe("['cat-128.png', 'cat-512.png']");
      expect(lines(worker, 'resized to ').sort()).toEqual(['resized to 128', 'resized to 512']);
      const parent = await db.one<{ id: string; state: string }>("select id, state from ripresa_test.tasks where task = 'publish'");
      expect(parent.state).toBe('succeeded');
      expect((await db.one<{ n: number }>('select count(*)::int as n from ripresa_test.tasks where parent_id = $1', [parent.id])).n).toBe(2);
      await worker.kill();
    } finally {
      rmSync(at.dir, { recursive: true, force: true });
    }
  });
});
