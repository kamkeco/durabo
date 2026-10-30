// psycopg's errors are stored as {"type": "DatabaseError", "message", "sqlstate"} (core contract,
// section 6, item 17; decided for both SDKs), on every path that stores one: a step's failure and a
// transactional step's, survived and so checkpointed, and a task's error. The handler gets a
// StepError of type DatabaseError carrying the SQLSTATE on the first run, and its replay rebuilds
// the same (e2e/workers/python/tasks_tx.py, `tx_unique`).

import { expect, test } from '../../fixtures/index.ts';
import { enqueue, taskEffects, taskRow, taskState } from './support.ts';

const WORKER = ['--queues', 'tx', '--lease', '10', '--concurrency', '2', '--poll', '0.1'];
const MESSAGE = 'duplicate key value violates unique constraint "tx_unique_pkey"';
const STORED = { type: 'DatabaseError', message: MESSAGE, sqlstate: '23505' };
const SEEN = { step_error: true, class: 'StepError', type_name: 'DatabaseError', sqlstate: '23505', message: MESSAGE };

test.describe('python sdk: database errors are stored as DatabaseError (section 6, item 17)', () => {
  test("a step's and a transactional step's 23505 are stored as {type: DatabaseError, message, sqlstate}; the handler gets a StepError carrying the code, its replay rebuilds the same, and a task that fails with one stores the same", { timeout: 60_000 }, async ({ db, fx, python }) => {
    await db.query('create table public.tx_unique (id int primary key)');
    await db.query('insert into public.tx_unique values (1)');
    const worker = await python.worker(WORKER);
    const id = await enqueue(db, 'tx', 'tx_unique', { raise: true }, { max_attempts: 1 });
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toMatch(/^(succeeded|failed|cancelled|quarantined)$/);
    expect(await db.query('select seq, kind, name, value from ripresa.checkpoints where task_id = $1 order by seq', [id])).toEqual([
      { seq: 0, kind: 'step', name: 'step', value: { error: STORED } },
      { seq: 1, kind: 'transaction', name: 'transaction', value: { error: STORED } },
      { seq: 2, kind: 'sleep', name: 'sleep', value: expect.anything() },
    ]);
    // Attempt 1 ran both steps; attempt 2, after the sleep, replayed both.
    expect((await taskEffects(fx, id)).map((e) => [e.attempt, e.detail])).toEqual([[1, { step: SEEN, transaction: SEEN }], [2, { step: SEEN, transaction: SEEN }]]);
    const row = await taskRow(db, id);
    expect(row).toMatchObject({ state: 'failed', epoch: '2', error: STORED });
    // Beside it, only the SDK's own traceback: frames without their source.
    expect(Object.keys(row.error ?? {}).sort()).toEqual(['message', 'sqlstate', 'traceback', 'type']);
    expect(worker.output()).not.toMatch(/which a replay couldn't raise again exactly/);
  });
});
