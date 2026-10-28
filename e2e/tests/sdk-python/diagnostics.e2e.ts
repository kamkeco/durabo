// Diagnostics in the Python SDK, from the re-review: a handler error is logged with its type, a
// bounded message and its traceback; a database error only with its primary message and SQLSTATE,
// never its DETAIL, HINT, CONTEXT or statement, in the logs and in what the task stores; a
// validator's message, which can quote the payload, only with the worker's debug_values option.

import type { TestDb } from '../../fixtures/index.ts';
import { expect, test } from '../../fixtures/index.ts';
import { enqueue, taskRow, taskState } from './support.ts';

const WORKER = ['--queues', 'diag', '--lease', '5', '--concurrency', '4', '--poll', '0.1'];
const ONCE = { max_attempts: 1 };

async function settle(db: TestDb, id: string, state: string): Promise<void> {
  await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe(state);
}

test.describe('python sdk: diagnostics', () => {
  test("database errors show their primary message and SQLSTATE only; handler errors their type, bounded message and traceback", { timeout: 60_000 }, async ({ db, python }) => {
    const worker = await python.worker(WORKER);
    const ids = {
      db: await enqueue(db, 'diag', 'db_error', {}, ONCE),
      chained: await enqueue(db, 'diag', 'chained_db_error', {}, ONCE),
      long: await enqueue(db, 'diag', 'long_message', {}, ONCE),
      step: await enqueue(db, 'diag', 'step_db_error', {}, ONCE),
      validator: await enqueue(db, 'diag', 'validator_quotes', { secret: 'RV_SECRET_PAYLOAD' }, ONCE),
    };
    for (const id of [ids.db, ids.chained, ids.long]) await settle(db, id, 'failed');
    await settle(db, ids.step, 'succeeded');
    await settle(db, ids.validator, 'quarantined');

    const stored = JSON.stringify(await Promise.all(Object.values(ids).map((id) => taskRow(db, id))));
    const checkpoints = JSON.stringify(await db.query('select value from ripresa.checkpoints'));
    const logs = worker.output();
    for (const text of [stored, checkpoints, logs]) expect(text).not.toMatch(/RV_SECRET/);

    expect((await taskRow(db, ids.db)).error).toMatchObject({ type: 'RaiseException', message: 'safe message (SQLSTATE P0001)' });
    expect(logs).toMatch(/task \S+ failed for good on attempt 1:\nTraceback \(most recent call last\):\n[\s\S]*RaiseException: safe message \(SQLSTATE P0001\)/);
    expect(logs).toMatch(/RaiseException: safe message \(SQLSTATE P0001\)\n\nThe above exception was the direct cause of the following exception:\n\nTraceback \(most recent call last\):\n[\s\S]*RuntimeError: wrapped/);
    // The log bounds a message at 2,000 characters; the stored error keeps it whole.
    expect(logs).toMatch(new RegExp(`ValueError: ${'x'.repeat(2000)}…\\n`));
    expect(logs).not.toMatch(/xTAIL/);
    expect((await taskRow(db, ids.long)).error?.message).toBe(`${'x'.repeat(5000)}TAIL`);
    expect((await taskRow(db, ids.step)).result).toBe('StepError: psycopg.errors.RaiseException: safe message (SQLSTATE P0001)');
    expect((await taskRow(db, ids.validator)).error?.message).toContain('secret: value_error');
  });

  test('with debug_values, the logs show what a database error and a validator say', { timeout: 60_000 }, async ({ db, python }) => {
    const worker = await python.worker([...WORKER, '--debug-values']);
    const failed = await enqueue(db, 'diag', 'db_error', {}, ONCE);
    const quarantined = await enqueue(db, 'diag', 'validator_quotes', { secret: 'RV_SECRET_PAYLOAD' }, ONCE);
    await settle(db, failed, 'failed');
    await settle(db, quarantined, 'quarantined');
    expect(worker.output()).toMatch(/RV_SECRET_DETAIL/);
    expect((await taskRow(db, quarantined)).error?.message).toContain('refusing RV_SECRET_PAYLOAD');
  });
});
