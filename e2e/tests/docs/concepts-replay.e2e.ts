// Concepts, "Replay and determinism" (site/docs/concepts/replay.md): its sample runs as the page
// has it (concepts.ts says how). Its one-second durable sleep passes on the database's own clock.

import { rmSync } from 'node:fs';

import { expect, test } from '../../fixtures/index.ts';
import { lines, runBeside, script } from './concepts.ts';
import { docPage } from './support.ts';

test.describe('docs: concepts, replay and determinism', () => {
  test('the handler runs again after the sleep, a recorded step does not', { timeout: 180_000 }, async ({ db, procs }) => {
    const at = script(docPage('concepts/replay.md').sample('greet'), db.url);
    try {
      const { worker, printed } = await runBeside(procs, at);
      expect(printed.at(-1)).toBe('Hello, Ada!');
      const out = worker.output('out').split('\n');
      // Every attempt runs the handler's own code: before the sleep and after it.
      expect(lines(worker, 'handler starts').length).toBeGreaterThanOrEqual(2);
      expect(lines(worker, 'composed for ')).toEqual(['composed for Ada']);
      expect(lines(worker, 'delivered ')).toEqual(['delivered Hello, Ada!']);
      // The attempt that delivered began after the composing, and didn't compose again.
      expect(out.lastIndexOf('handler starts')).toBeGreaterThan(out.indexOf('composed for Ada'));
      expect(out.lastIndexOf('handler starts')).toBeLessThan(out.indexOf('delivered Hello, Ada!'));
      await worker.kill();
    } finally {
      rmSync(at.dir, { recursive: true, force: true });
    }
  });
});
