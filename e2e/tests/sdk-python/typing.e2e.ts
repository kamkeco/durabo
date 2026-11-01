// Static checking catches a wrong payload (E12: "mypy --strict and pyright pass on user code and
// catch a wrong payload type"; Python round 12, item 13). typecheck.py writes an application file
// that enqueues a str where an async task's dataclass payload goes, and a dataclass where a sync
// task's str goes, then runs mypy --strict and pyright (strict) on it, as the application's CI
// would: each fails, naming both lines. The same file with the right payloads passes both.

import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { expect, test } from '../../fixtures/index.ts';

interface Checked {
  code: number;
  output: string;
}

interface Result {
  lines: [number, number];
  wrong: { mypy: Checked; pyright: Checked };
  right: { mypy: Checked; pyright: Checked };
}

test.describe('python sdk: static type checking', () => {
  test('mypy --strict and pyright each fail on a wrong payload type, naming its line, and pass on the right one', { timeout: 300_000 }, async ({ python }) => {
    const dir = mkdtempSync(join(tmpdir(), 'ripresa-typing-'));
    try {
      const run = await python.run('typecheck.py', [dir], { timeoutMs: 280_000 });
      expect(run.code, run.process.output()).toBe(0);
      const result = JSON.parse(run.stdout.trim().split('\n').at(-1)!) as Result;
      const [first, second] = result.lines;
      const { mypy, pyright } = result.wrong;
      expect(mypy.code, mypy.output).toBe(1);
      expect(mypy.output).toMatch(new RegExp(`wrong\\.py:${first}: error: Argument 1 to "enqueue" .*incompatible type "str"; expected "Charge" +\\[arg-type\\]`));
      expect(mypy.output).toMatch(new RegExp(`wrong\\.py:${second}: error: Argument 1 to "enqueue" .*incompatible type "Charge"; expected "str" +\\[arg-type\\]`));
      expect(mypy.output).toMatch(/Found 2 errors in 1 file/);
      expect(pyright.code, pyright.output).toBe(1);
      expect(pyright.output).toMatch(new RegExp(`wrong\\.py:${first}:\\d+ - error: Argument of type "Literal\\['not a charge'\\]"`));
      expect(pyright.output).toMatch(new RegExp(`wrong\\.py:${second}:\\d+ - error: Argument of type "Charge"`));
      expect(pyright.output).toMatch(/2 errors, 0 warnings/);
      expect(result.right.mypy, result.right.mypy.output).toMatchObject({ code: 0 });
      expect(result.right.pyright, result.right.pyright.output).toMatchObject({ code: 0 });
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
