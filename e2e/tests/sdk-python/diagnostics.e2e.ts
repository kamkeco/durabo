// Diagnostics in the Python SDK, from the re-review: a handler error is logged with its type, a
// bounded message and its traceback; a database error only with its primary message and SQLSTATE,
// never its DETAIL, HINT, CONTEXT or statement, in the logs and in what the task stores; a
// validator's message, which can quote the payload, only with the worker's debug_values option.

import type { TestDb } from '../../fixtures/index.ts';
import { expect, test } from '../../fixtures/index.ts';
import { waitUntil } from '../../support/wait.ts';
import { enqueue, taskRow, taskState } from './support.ts';

const WORKER = ['--queues', 'diag', '--lease', '10', '--concurrency', '4', '--poll', '0.1'];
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
      inline: await enqueue(db, 'diag', 'inline_db_error', {}, ONCE),
      line: await enqueue(db, 'diag', 'caught_secret_line', {}, ONCE),
      keyedPayload: await enqueue(db, 'diag', 'keyed_payload', { fine: 1, RV_SECRET_KEY: 'bad' }, ONCE),
      keyedResult: await enqueue(db, 'diag', 'keyed_result', {}, ONCE),
      keyedModel: await enqueue(db, 'diag', 'keyed_model', { lines: { fine: 1, RV_SECRET_KEY: 'x' } }, ONCE),
      decoding: await enqueue(db, 'diag', 'decoding_db_error', {}, ONCE),
    };
    for (const id of [ids.db, ids.chained, ids.long, ids.inline, ids.keyedResult, ids.decoding]) await settle(db, id, 'failed');
    for (const id of [ids.step, ids.line]) await settle(db, id, 'succeeded');
    for (const id of [ids.validator, ids.keyedPayload, ids.keyedModel]) await settle(db, id, 'quarantined');

    // The decoding case's own SQL quotes its own value in its own error: a result, which its stored
    // error keeps (below); every other value stays out of what is stored, and all of them out of logs.
    const stored = JSON.stringify(await Promise.all(Object.values(ids).filter((id) => id !== ids.decoding).map((id) => taskRow(db, id))));
    const checkpoints = JSON.stringify(await db.query('select value from ripresa_test.checkpoints'));
    const logs = worker.output();
    for (const text of [stored, checkpoints, logs]) expect(text).not.toMatch(/RV_SECRET/);

    // A database error is stored as {type: DatabaseError, message, sqlstate} (section 6, item 17).
    expect((await taskRow(db, ids.db)).error).toMatchObject({ type: 'DatabaseError', message: 'safe message', sqlstate: 'P0001' });
    expect(logs).toMatch(/task \S+ failed for good on attempt 1:\nTraceback \(most recent call last\):\n[\s\S]*RaiseException: safe message \(SQLSTATE P0001\)/);
    // A wrapped cause that is a database error is a DatabaseError (section 6, item 17), in the logs and
    // in the stored traceback.
    expect(logs).toMatch(/DatabaseError: safe message \(SQLSTATE P0001\)\n\nThe above exception was the direct cause of the following exception:\n\nTraceback \(most recent call last\):\n[\s\S]*RuntimeError: wrapped/);
    expect((await taskRow(db, ids.chained)).error).toMatchObject({ type: 'RuntimeError', message: 'wrapped', traceback: expect.stringMatching(/DatabaseError: safe message \(SQLSTATE P0001\)\n/) });
    // The log bounds a message at 2,000 characters; the stored error keeps it whole.
    expect(logs).toMatch(new RegExp(`ValueError: ${'x'.repeat(2000)}…\\n`));
    expect(logs).not.toMatch(/xTAIL/);
    expect((await taskRow(db, ids.long)).error?.message).toBe(`${'x'.repeat(5000)}TAIL`);
    expect((await taskRow(db, ids.step)).result).toBe('StepError: DatabaseError: safe message (SQLSTATE P0001)');
    expect((await taskRow(db, ids.validator)).error?.message).toContain('secret: value_error');
    // A traceback names each frame's file, line and function; the line's source, which can quote
    // values, only with debug_values.
    const inline = (await taskRow(db, ids.inline)).error as { traceback?: string } | null;
    expect(inline?.traceback).toMatch(/File "[^"]*tasks_diag\.py", line \d+, in _inline_db_error\n/);
    expect(inline?.traceback).not.toMatch(/conn\.execute/);
    // An object's keys are data: an error names a member by its position, or by its field name.
    expect((await taskRow(db, ids.keyedPayload)).error).toMatchObject({ type: 'undecodable_checkpoint', message: "can't decode the payload: payload.<key 1>: expected int, got str" });
    expect((await taskRow(db, ids.keyedResult)).error).toMatchObject({ type: 'value_profile', message: 'result.<key 1>: sets have no stable order; pass a sorted list' });
    expect((await taskRow(db, ids.keyedModel)).error?.message).toBe("can't decode the payload: payload: lines.<key>: int_parsing");
    // PostgreSQL's input-decoding errors quote the value: in the logs, the SDK's own words and the
    // SQLSTATE; the task's error is the handler's own SQL's, its primary message as is (decided).
    expect((await taskRow(db, ids.decoding)).error).toEqual({ type: 'DatabaseError', message: 'invalid input syntax for type uuid: "RV_SECRET_UUID"', sqlstate: '22P02' });
    expect(logs).toMatch(/InvalidTextRepresentation: a value is not valid input for its type \(SQLSTATE 22P02\)/);
  });

  test('with debug_values, the logs show what a database error and a validator say', { timeout: 60_000 }, async ({ db, python }) => {
    const worker = await python.worker([...WORKER, '--debug-values']);
    const failed = await enqueue(db, 'diag', 'db_error', {}, ONCE);
    const quarantined = await enqueue(db, 'diag', 'validator_quotes', { secret: 'RV_SECRET_PAYLOAD' }, ONCE);
    await settle(db, failed, 'failed');
    await settle(db, quarantined, 'quarantined');
    const keyed = await enqueue(db, 'diag', 'keyed_payload', { RV_SECRET_KEY: 'bad' }, ONCE);
    const inline = await enqueue(db, 'diag', 'inline_db_error', {}, ONCE);
    const decoding = await enqueue(db, 'diag', 'decoding_db_error', {}, ONCE);
    await settle(db, inline, 'failed');
    await settle(db, keyed, 'quarantined');
    await settle(db, decoding, 'failed');
    // A worker logs a task's failure after recording it, so the lines can follow the state change.
    await worker.waitForLine(/RV_SECRET_DETAIL/);
    await worker.waitForLine(/invalid input syntax for type uuid: "RV_SECRET_UUID"/);
    const traceback = /in _inline_db_error\n\s+conn\.execute\([^]{0,300}?detail = 'RV_SECRET_INLINE'/;
    await waitUntil(() => (traceback.test(worker.output()) ? true : undefined), 'the inline error traceback in the log', { timeoutMs: 10_000 });
    expect((await taskRow(db, keyed)).error?.message).toContain('payload.RV_SECRET_KEY: expected int, got str');
    expect((await taskRow(db, quarantined)).error?.message).toContain('refusing RV_SECRET_PAYLOAD');
  });
});
