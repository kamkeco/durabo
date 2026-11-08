// Concepts, "Workflows and steps" (site/docs/concepts/workflows.md): its sample runs as the page
// has it (concepts.ts says how).

import { rmSync } from 'node:fs';

import { expect, test } from '../../fixtures/index.ts';
import { lines, runBeside, script } from './concepts.ts';
import { docPage } from './support.ts';

test.describe('docs: concepts, workflows and steps', () => {
  test('the order is reserved and shipped, each step once, and the result printed', { timeout: 180_000 }, async ({ db, procs }) => {
    const at = script(docPage('concepts/workflows.md').sample('fulfil'), db.url);
    try {
      const { worker, printed } = await runBeside(procs, at);
      expect(printed.at(-1)).toBe('parcel-r-o-1');
      expect(lines(worker, 'reserved ')).toEqual(['reserved o-1']);
      expect(lines(worker, 'shipped ')).toEqual(['shipped r-o-1']);
      await worker.kill();
    } finally {
      rmSync(at.dir, { recursive: true, force: true });
    }
  });
});
