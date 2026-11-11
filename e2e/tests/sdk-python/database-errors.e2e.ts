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
// The step's own SQL's 22P02: its primary message as is (a result, not a diagnostic), never str()'s
// LINE context, and the same with the worker's debug_values.
const DECODE = 'invalid input syntax for type integer: "abc"';
const DECODED = { type: 'DatabaseError', message: DECODE, sqlstate: '22P02' };
const SEEN_DECODE = { step_error: true, class: 'StepError', type_name: 'DatabaseError', sqlstate: '22P02', message: DECODE };

test.describe('python sdk: database errors are stored as DatabaseError (section 6, item 17)', () => {
  for (const debug of [false, true]) {
    test(`a step's and a transactional step's 23505 are stored as {type: DatabaseError, message, sqlstate}, the primary message alone; the handler gets a StepError carrying the code, its replay rebuilds the same, and a task that fails with one stores the same; a 22P02 of the step's own SQL keeps its message${debug ? ' (debug_values, which changes none of it)' : ''}`, { timeout: 60_000 }, async ({ db, fx, python }) => {
      await db.query('create table public.tx_unique (id int primary key)');
      await db.query('insert into public.tx_unique values (1)');
      const worker = await python.worker(debug ? [...WORKER, '--debug-values'] : WORKER);
      const id = await enqueue(db, 'tx', 'tx_unique', { raise: true }, { max_attempts: 1 });
      await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toMatch(/^(succeeded|failed|cancelled|quarantined)$/);
      expect(await db.query('select seq, kind, name, value from ripresa_test.checkpoints where task_id = $1 order by seq', [id])).toEqual([
        { seq: 0, kind: 'step', name: 'step', value: { error: STORED } },
        { seq: 1, kind: 'transaction', name: 'transaction', value: { error: STORED } },
        { seq: 2, kind: 'step', name: 'decode', value: { error: DECODED } },
        { seq: 3, kind: 'sleep', name: 'sleep', value: expect.anything() },
      ]);
      // Attempt 1 ran the steps; attempt 2, after the sleep, replayed them.
      const seen = { step: SEEN, transaction: SEEN, decode: SEEN_DECODE };
      expect((await taskEffects(fx, id)).map((e) => [e.attempt, e.detail])).toEqual([[1, seen], [2, seen]]);
      const row = await taskRow(db, id);
      expect(row).toMatchObject({ state: 'failed', epoch: '2' });
      expect(row.error).toEqual(STORED); // nothing more of it
      expect(worker.output()).not.toMatch(/which a replay couldn't raise again exactly/);
      if (!debug) expect(worker.output()).not.toMatch(/already exists/); // the DETAIL: in no log but a debug one
    });
  }
});
