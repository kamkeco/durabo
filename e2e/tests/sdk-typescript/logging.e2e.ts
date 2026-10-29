// What the TypeScript SDK logs about a failed handler: its error's type, bounded message and stack by
// default, never the payload, the result, or a database error's DETAIL, HINT, CONTEXT or statement
// unless debugValues is on. The task's stored error keeps the message.

import { expect } from '../../fixtures/index.ts';
import { enqueue, taskRow, taskState, test } from './support.ts';

const WORKER = ['--queues', 'basic', '--lease', '10000', '--poll', '100'];
const ONCE = { max_attempts: 1 };

test.describe('typescript sdk: logging', () => {
  test("a handler's error is logged with its type, bounded message and stack, never the payload or result", { timeout: 60_000 }, async ({ db, typescript }) => {
    const worker = await typescript.worker(WORKER);
    const failed = await enqueue(db, 'basic', 'loud', { secret: 'RV_PAYLOAD_SECRET_1' }, ONCE);
    const succeeded = await enqueue(db, 'basic', 'loud', { secret: 'RV_RESULT_SECRET_2', succeed: true }, ONCE);
    await expect.poll(() => taskState(db, failed), { timeout: 20_000 }).toBe('failed');
    await expect.poll(() => taskState(db, succeeded), { timeout: 20_000 }).toBe('succeeded');

    const out = worker.output();
    const line = out.split('\n').find((l) => l.includes(`task ${failed} failed for good on attempt 1: RangeError: loud failure xxx`));
    expect(line).toBeDefined();
    // About 2,000 bytes of the 5,000-character message, cut with an ellipsis; the end isn't logged.
    expect(line?.length).toBeGreaterThan(2_000);
    expect(line?.length).toBeLessThan(2_300);
    expect(line).toMatch(/x…/);
    expect(out).not.toContain('x end');
    // The stack's frames follow, naming the function that threw.
    expect(out).toMatch(new RegExp(`failed for good on attempt 1: RangeError: [^\\n]*\\n +at throwLoudly \\([^)]*tasks\\.ts:\\d+:\\d+\\)`));
    expect(out).not.toContain('RV_PAYLOAD_SECRET_1'); // not even through the cause, which isn't logged
    expect(out).not.toContain('RV_RESULT_SECRET_2');
    // The stored error keeps the whole message.
    const error = (await taskRow(db, failed)).error;
    expect(error?.type).toBe('RangeError');
    expect(error?.message).toBe(`loud failure ${'x'.repeat(5_000)} end`);
  });

  test("a database error's DETAIL, HINT, CONTEXT and statement are logged only with debugValues", { timeout: 60_000 }, async ({ db, typescript }) => {
    const plain = await typescript.worker(WORKER, { name: 'ts-plain' });
    const quiet = await enqueue(db, 'basic', 'loud', { secret: 'RV_DB_SECRET_3', db: true }, ONCE);
    await expect.poll(() => taskState(db, quiet), { timeout: 20_000 }).toBe('failed');
    // The worker logs once the failure is reported: the state can be read first.
    await expect.poll(() => plain.output(), { timeout: 10_000 }).toMatch(new RegExp(`task ${quiet} failed for good on attempt 1: error: loud database failure [^\\n]*\\n +at `));
    expect(plain.output()).not.toContain('RV_DB_SECRET_3');
    await plain.terminate();

    const debug = await typescript.worker([...WORKER, '--debug-values'], { name: 'ts-debug' });
    const loudId = await enqueue(db, 'basic', 'loud', { secret: 'RV_DB_SECRET_4', db: true }, ONCE);
    await expect.poll(() => taskState(db, loudId), { timeout: 20_000 }).toBe('failed');
    await expect.poll(() => debug.output(), { timeout: 10_000 }).toContain(`task ${loudId} failed for good on attempt 1: error: loud database failure; detail: detail RV_DB_SECRET_4; hint: hint RV_DB_SECRET_4; where: PL/pgSQL`);
  });
});
