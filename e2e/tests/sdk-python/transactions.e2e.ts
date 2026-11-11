// Transactional steps in the Python SDK (E08; core contract, "Transactional steps (E08)"):
// ctx.transaction commits a step's SQL with its checkpoint or neither, a replay returns the stored
// result without running the step, and a lost lease commits nothing. Then idempotency keys, and
// started markers with their reconcile functions. Rows land in public.tx_ledger, which counts a
// transactional step's executions; external effects land in the e2e ledger.

import { createTestDb, urlFor } from '../../fixtures/db.ts';
import type { TestDb } from '../../fixtures/index.ts';
import { expect, test } from '../../fixtures/index.ts';
import { waitUntil } from '../../support/wait.ts';
import { commitGate, enqueue, fxSummary, taskEffects, taskRow, taskState, waitForEffect } from './support.ts';

const WORKER = ['--queues', 'tx', '--lease', '10', '--concurrency', '2', '--poll', '0.1'];

async function ledgerTable(db: TestDb): Promise<void> {
  await db.query('create table public.tx_ledger (task_id uuid not null, epoch bigint not null, n int not null)');
}

function rows(db: TestDb, id: string): Promise<{ epoch: string; n: number }[]> {
  return db.query<{ epoch: string; n: number }>('select epoch, n from public.tx_ledger where task_id = $1 order by epoch, n', [id]);
}

function checkpoints(db: TestDb, id: string): Promise<{ seq: number; kind: string; name: string; value: unknown }[]> {
  return db.query('select seq, kind, name, value from ripresa_v1.checkpoints($1) order by seq', [id]);
}

/**
 * Runs the task's lease out in the database. The task row is locked first, as every writer of a
 * lease row does: a renewal that read the lease before this update can't then write it back over it.
 */
async function expireLease(db: TestDb, id: string): Promise<void> {
  const expire = await db.session();
  await expire.query('begin');
  await expire.query('select 1 from ripresa.tasks where id = $1 for no key update', [id]);
  await expire.query("update ripresa.leases set expires_at = clock_timestamp() - interval '1 second' where task_id = $1", [id]);
  await expire.query('commit');
}

test.describe('python sdk: transactional steps', () => {
  for (const task of ['tx_basic', 'tx_basic_sync']) {
    for (const conflict of [false, true]) {
      test(`a transaction's rows commit with its checkpoint, once; the replay returns the stored result${conflict ? '; a serialization failure runs it again' : ''} (${task})`, { timeout: 60_000 }, async ({ db, fx, python }) => {
        await ledgerTable(db);
        await python.worker(WORKER);
        const id = await enqueue(db, 'tx', task, { conflict });
        await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
        const key = `${id}:0:debit`;
        // The sleep after it ended attempt 1: attempt 2 replayed the step without running it.
        expect(await taskRow(db, id)).toMatchObject({ result: { first: { rows: 1, key }, epoch: 2 }, epoch: '2' });
        expect(await rows(db, id)).toEqual([{ epoch: '1', n: 1 }]);
        expect(await checkpoints(db, id)).toEqual([
          { seq: 0, kind: 'transaction', name: 'debit', value: { ok: { key, rows: 1 } } },
          { seq: 1, kind: 'sleep', name: 'sleep', value: expect.anything() },
        ]);
        // Tries of the function: one, or two when the first met the serialization failure.
        expect(await fxSummary(fx, id)).toEqual({ 'debit/try@1': conflict ? 2 : 1 });
      });
    }
  }

  test('a function that raises rolls its transaction back; the failure the handler survived is checkpointed and raised again on replay', { timeout: 60_000 }, async ({ db, fx, python }) => {
    await ledgerTable(db);
    await python.worker(WORKER);
    const id = await enqueue(db, 'tx', 'tx_fails', {});
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    expect(await taskRow(db, id)).toMatchObject({ result: 'caught insufficient funds', epoch: '2' });
    expect(await rows(db, id)).toEqual([]);
    const [first] = await checkpoints(db, id);
    expect(first).toMatchObject({ seq: 0, kind: 'transaction', name: 'debit', value: { error: { type: 'ValueError', message: 'insufficient funds' } } });
    expect(await fxSummary(fx, id)).toEqual({ 'debit/try@1': 1 });
  });

  test('a lost lease commits nothing: the rows of the attempt that lost it roll back, and the next attempt writes them once', { timeout: 90_000 }, async ({ db, fx, python }) => {
    await ledgerTable(db);
    await db.query('create table public.tx_signal (task_id uuid primary key)');
    const worker = await python.worker(WORKER);
    const id = await enqueue(db, 'tx', 'tx_lease', {});
    await waitForEffect(fx, id, 'debit', { phase: 'inside', attempt: 1 });
    // The lease runs out in the database while the step's function is inside its transaction.
    await expireLease(db, id);
    await db.query('insert into public.tx_signal values ($1)', [id]);
    await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('succeeded');
    expect(await taskRow(db, id)).toMatchObject({ result: 2, epoch: '2' });
    expect(await rows(db, id)).toEqual([{ epoch: '2', n: 1 }]);
    expect(worker.output()).toMatch(new RegExp(`task ${id}: (transaction_checkpoint found the lease lost|.*lost the lease)|lost the lease of task ${id}`));
  });

  // Review 6, R6-5: 40001 and 40P01 run the step's transaction again, its function included, but
  // only while the attempt may still act. A sync handler can't be interrupted, so for one whose
  // lease the renewer found lost while its function ran (the test expired it), a check is all that
  // stops the rerun. Before, the function ran a second time, and only the check before the
  // checkpoint call stopped the attempt; now the check before the rerun does.
  test("a serialization failure or a deadlock after the attempt lost its lease doesn't run the step's function again (sync)", { timeout: 90_000 }, async ({ db, fx, python }) => {
    await ledgerTable(db);
    await db.query('create table public.tx_signal (task_id uuid primary key)');
    const worker = await python.worker(WORKER);
    const ids = [await enqueue(db, 'tx', 'tx_rerun_sync', { code: '40001' }), await enqueue(db, 'tx', 'tx_rerun_sync', { code: '40P01' })];
    for (const id of ids) {
      await waitForEffect(fx, id, 'debit', { phase: 'inside', attempt: 1 });
      await expireLease(db, id);
    }
    for (const id of ids) {
      await waitUntil(() => (worker.output().includes(`lost the lease of task ${id}`) ? true : undefined), `the renewer finds the lease of ${id} lost`, { timeoutMs: 20_000, intervalMs: 50 });
      await db.query('insert into public.tx_signal values ($1)', [id]);
    }
    for (const id of ids) {
      await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('succeeded');
      expect(await taskRow(db, id)).toMatchObject({ result: 2, epoch: '2' });
      expect(await rows(db, id)).toEqual([{ epoch: '2', n: 1 }]);
      // One try in epoch 1, the one the failure ended, and one in epoch 2.
      expect(await fxSummary(fx, id)).toEqual({ 'debit/try@1': 1, 'debit/inside@1': 1, 'debit/try@2': 1 });
    }
  });

  test("the application's own connection: to the engine's database it commits; to another database the step raises WrongDatabase before running", { timeout: 60_000 }, async ({ db, python }) => {
    await ledgerTable(db);
    const other = await createTestDb();
    try {
      await python.worker(WORKER);
      const id = await enqueue(db, 'tx', 'tx_connections', { other: other.directUrl, plain: urlFor('postgres') });
      await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
      const result = (await taskRow(db, id)).result as Record<string, { ok?: string; error?: string }>;
      expect(result.engine).toEqual({ ok: db.name });
      expect(result.other?.error).toMatch(new RegExp(`^ctx\\.transaction: the connection is to database '${other.name}', not the engine's database '${db.name}'`));
      expect(result.plain?.error).toMatch(new RegExp(`^ctx\\.transaction: the connection's database 'postgres' has no Ripresa engine its role can use .*SQLSTATE 3F000`));
      expect(await rows(db, id)).toEqual([{ epoch: '1', n: 1 }]);
      expect(await other.query('select count(*)::int as n from ripresa.checkpoints')).toEqual([{ n: 0 }]);
    } finally {
      await other.drop();
    }
  });

  // Review 6, R6-3: a step whose code ends the step's transaction itself. Before, a raw COMMIT or
  // ROLLBACK in it left the checkpoint call to run in a transaction of its own, which stored the
  // step as done: after a COMMIT, with its SQL committed apart from it; after a ROLLBACK, with its
  // SQL lost. Now the step fails with TransactionEnded (not retried, no checkpoint): psycopg's
  // transaction status tells a connection out of any transaction, and transaction_checkpoint, given
  // the id the transaction's first statement read, answers transaction_ended in any other one
  // (commit_begin). psycopg refuses conn.commit() and conn.rollback() in the block itself: those
  // steps fail with its error, committing nothing, and the task retries as for any error.
  const ENDS = [
    { how: 'commit', rows: 1, type: 'transaction_ended' },
    { how: 'rollback', rows: 0, type: 'transaction_ended' },
    { how: 'commit_begin', rows: 1, type: 'transaction_ended' },
    { how: 'conn_commit', rows: 0, type: 'ProgrammingError' },
    { how: 'conn_rollback', rows: 0, type: 'ProgrammingError' },
  ] as const;
  for (const { how, rows: committed, type } of ENDS) {
    test(`a step whose code ends its own transaction (${how}) fails and writes no checkpoint${type === 'transaction_ended' ? ': TransactionEnded, not retried' : ", with psycopg's refusal"}`, { timeout: 60_000 }, async ({ db, python }) => {
      await ledgerTable(db);
      await python.worker(WORKER);
      const options = { max_attempts: 2, retry: { kind: 'fixed', delay_ms: 0 } };
      const ids = [await enqueue(db, 'tx', 'tx_ends', { how }, options), await enqueue(db, 'tx', 'tx_ends_sync', { how }, options)];
      for (const id of ids) {
        await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('failed');
        const row = await taskRow(db, id);
        expect({ type: row.error?.type, epoch: row.epoch }).toEqual({ type, epoch: type === 'transaction_ended' ? '1' : '2' });
        if (type === 'transaction_ended') {
          expect(row.error?.message).toMatch(/^ctx\.transaction 'debit': the step's code ended its transaction itself \(it ran COMMIT or ROLLBACK\)/);
          expect(row.error?.message).toMatch(/No checkpoint is written and the step doesn't run again; if the handler retries the task, the SQL it committed may run again$/);
        }
        expect((await rows(db, id)).length).toBe(committed);
        expect(await checkpoints(db, id)).toEqual([]);
      }
    });
  }

  // Review 7, F4: an error of the checkpoint call other than the value profile's is the step's
  // failure, as raised. A step whose code caught an error of its own SQL without a savepoint left its
  // transaction aborted, so the checkpoint call fails with 25P02: the handler gets that error (not the
  // value-profile error, which isn't retryable and would say the result is invalid), the step's rows
  // roll back, and the failure the handler survived is recorded, as a database error is (section 6,
  // item 17): {type: DatabaseError, message, sqlstate}, which the handler gets as a StepError
  // carrying the SQLSTATE, on the first run already.
  test("a step whose code leaves its transaction aborted fails with the checkpoint call's 25P02, as raised", { timeout: 60_000 }, async ({ db, python }) => {
  await ledgerTable(db);
  await python.worker(WORKER);
  const id = await enqueue(db, 'tx', 'tx_aborted', {});
  await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
  const { result } = await taskRow(db, id);
  expect(result).toMatchObject({ caught: 'StepError', type_name: 'DatabaseError' });
  expect((result as { message: string }).message).toMatch(/^DatabaseError: current transaction is aborted.* \(SQLSTATE 25P02\)$/);
  expect(await rows(db, id)).toEqual([]);
  expect(await checkpoints(db, id)).toEqual([
    {
      seq: 0,
      kind: 'transaction',
      name: 'debit',
      value: { error: { type: 'DatabaseError', message: expect.stringMatching(/^current transaction is aborted/), sqlstate: '25P02' } },
    },
  ]);
  });

  // Review 6, R6-4: a COMMIT whose answer is lost while the server is still committing. Before, the
  // SDK read the checkpoint back from a snapshot, found nothing yet, and failed the step; the
  // handler survived that, and its failure, written later, found the step committed (exists) and
  // was ignored: the run acted on a failure its history doesn't hold. Now the same checkpoint call,
  // in a new transaction rolled back, waits on the task's row lock for that COMMIT and answers
  // exists. The proxy forwards the COMMIT; a deferred trigger holds it in flight at the test's gate
  // (commitGate), where the test cuts the connection, then opens the gate once the probe waits on it.
  test("a COMMIT whose answer is lost while it is still in flight is settled under the task's row lock: the step committed, and the handler gets its result", { timeout: 60_000 }, async ({ db, network, python }) => {
    await ledgerTable(db);
    const gate = await commitGate(db);
    const proxy = await network.proxy();
    const worker = await python.worker(WORKER);
    const id = await enqueue(db, 'tx', 'tx_in_doubt', { url: proxy.url });
    const commit = await gate.inFlight();
    proxy.reset(); // at the step's COMMIT itself, sent and unanswered
    proxy.pass();
    await gate.waitedOnBy(commit, id); // the probe waits on the task's row lock that COMMIT holds
    await gate.open();
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    expect(await taskRow(db, id)).toMatchObject({ result: { step: { ok: { debited: 1 } }, epoch: 1 }, epoch: '1' });
    expect(await rows(db, id)).toEqual([{ epoch: '1', n: 1 }]);
    expect(await checkpoints(db, id)).toEqual([{ seq: 0, kind: 'transaction', name: 'debit', value: { ok: { debited: 1 } } }]);
    expect(worker.output()).toMatch(new RegExp(`task ${id}: the COMMIT of transactional step 'debit' failed with no answer`));
    expect(worker.output()).toMatch(new RegExp(`task ${id}: transactional step 'debit' committed`));
  });

  // PY14-S2 (Python round 15): the gate opened once any backend waited on the COMMIT, and a renewal
  // takes the task's row FOR NO KEY UPDATE too, so it could open before the probe had taken its
  // snapshot. The negative control: a COMMIT held at the gate with the task's row locked, and a
  // renewal-like waiter of the worker's application_name on that row; the gate stays closed.
  test('the COMMIT gate stays closed while a waiter that is not the in-doubt probe waits on the task\'s row', { timeout: 60_000 }, async ({ db }) => {
    await ledgerTable(db);
    const gate = await commitGate(db);
    const id = await enqueue(db, 'tx', 'tx_in_doubt', {});
    const step = await db.session();
    await step.query("set application_name = 'tx-in-doubt'");
    await step.query('begin');
    await step.query('select 1 from ripresa.tasks where id = $1 for no key update', [id]);
    await step.query('insert into public.tx_ledger values ($1, 1, 1)', [id]);
    const committing = step.query('COMMIT');
    const commit = await gate.inFlight();
    const renewal = await db.session();
    await renewal.query("set application_name = 'ripresa-worker'");
    const waiting = renewal.query('select 1 from ripresa.tasks where id = $1 for no key update', [id]);
    await waitUntil(
      async () => ((await db.query('select 1 from pg_stat_activity where $1::int = any(pg_blocking_pids(pid))', [commit])).length > 0 ? true : undefined),
      'the renewal-like waiter blocked by the COMMIT',
      { timeoutMs: 20_000, intervalMs: 20 },
    );
    const opened = await gate.waitedOnBy(commit, id, { timeoutMs: 1_500 }).then(() => true, () => false);
    expect(opened, 'the gate took a waiter that is not the probe').toBe(false);
    await gate.open();
    await committing;
    await waiting;
    expect(await rows(db, id)).toEqual([{ epoch: '1', n: 1 }]);
  });

  // Review 7, F3: the probe begins at READ COMMITTED, whatever the session's default. Here the
  // database's default is REPEATABLE READ (review 7's rv_probe_rr.py cases, through the SDK). At that
  // level the probe's snapshot, taken by its first statement before it waits on the task's row lock,
  // can't see the row the COMMIT in flight writes: before, when that COMMIT committed, the probe's
  // call failed with 40001 and the attempt was abandoned until its lease expired. A COMMIT that fails
  // instead (the deferred trigger raises) leaves the probe's own write in place: stored, the step
  // didn't commit, and the handler gets the try's failure.
  for (const outcome of ['commits', 'fails'] as const) {
    test(`with the session's default at REPEATABLE READ, the probe settles a COMMIT that ${outcome} while its answer is lost`, { timeout: 60_000 }, async ({ db, network, python }) => {
      await ledgerTable(db);
      await db.query(`alter database "${db.name}" set default_transaction_isolation = 'repeatable read'`);
      const end = outcome === 'commits' ? 'return null;' : "raise exception 'the deferred check fails';";
      const gate = await commitGate(db, end);
      const proxy = await network.proxy();
      const worker = await python.worker(WORKER);
      const id = await enqueue(db, 'tx', 'tx_in_doubt', { url: proxy.url });
      const commit = await gate.inFlight();
      proxy.reset(); // at the step's COMMIT itself, sent and unanswered
      proxy.pass();
      await gate.waitedOnBy(commit, id); // the probe's snapshot is taken: it waits on the task's row lock
      await gate.open();
      await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
      const defaults = await db.query<{ setconfig: string[] }>(
        'select setconfig from pg_db_role_setting where setrole = 0 and setdatabase = (select oid from pg_database where datname = current_database())',
      );
      expect(defaults[0]?.setconfig).toContain('default_transaction_isolation=repeatable read');
      expect(worker.output()).toMatch(new RegExp(`task ${id}: the COMMIT of transactional step 'debit' failed with no answer`));
      // The worker's own engine calls run at the session's level too and may retry a 40001; the
      // probe never fails.
      expect(worker.output()).not.toMatch(/so did the call that asks whether it committed/);
      if (outcome === 'commits') {
        expect(await taskRow(db, id)).toMatchObject({ result: { step: { ok: { debited: 1 } }, epoch: 1 }, epoch: '1' });
        expect(await rows(db, id)).toEqual([{ epoch: '1', n: 1 }]);
        expect(worker.output()).toMatch(new RegExp(`task ${id}: transactional step 'debit' committed`));
      } else {
        expect(await taskRow(db, id)).toMatchObject({ result: { step: { caught: expect.any(String) }, epoch: 1 }, epoch: '1' });
        expect(await rows(db, id)).toEqual([]);
        expect(worker.output()).toMatch(new RegExp(`task ${id}: transactional step 'debit' did not commit`));
      }
    });
  }

  // Review 6, R6-4: whenever writing a step's record answers exists with another value than the
  // one the run acts on, the run doesn't carry on with its own. Here the handler survived the step's
  // failure, and the test stores another outcome for the step before that failure is written (as a
  // COMMIT taken for failed would have). Before, the write's exists was ignored: the attempt went
  // on from the failure, and the next one replayed the stored result.
  test("a survived failure whose record finds another outcome stored quarantines the task as nondeterministic", { timeout: 60_000 }, async ({ db, fx, python }) => {
    await ledgerTable(db);
    await db.query('create table public.tx_signal (task_id uuid primary key)');
    await python.worker(WORKER);
    const id = await enqueue(db, 'tx', 'tx_survived', {});
    await waitForEffect(fx, id, 'debit', { phase: 'survived', attempt: 1 });
    await db.query(
      `insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at) values ($1, 0, 'transaction', 'debit', '{"ok": 1}', 1, clock_timestamp())`,
      [id],
    );
    await db.query('insert into public.tx_signal values ($1)', [id]);
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('quarantined');
    // The exact reason (contract, "Changing workflow code (E11)"): one kind and name, equal on both sides.
    expect(await taskRow(db, id)).toMatchObject({ epoch: '1', error: {
      type: 'nondeterminism', seq: 0, replayed: { kind: 'transaction', name: 'debit' }, recorded: { kind: 'transaction', name: 'debit' },
      message: "replay diverged at seq 0 (transaction 'debit'): the step's record holds another outcome than the failure this run acted on",
    } });
    expect(await rows(db, id)).toEqual([]);
  });

  // The isolation option (STATUS: a transactional step's isolation level): the step's BEGIN states
  // the level, read committed unless the option says repeatable read or serializable, whatever the
  // session's default (serializable here). At serializable a real concurrent update makes the step's
  // own update fail with 40001, and the SDK runs the transaction again (rule 6), in a new snapshot.
  test("a transactional step runs at its isolation option's level, read committed by default whatever the session's default; a serializable step that meets a concurrent update runs again", { timeout: 60_000 }, async ({ db, fx, python }) => {
    await db.query('create table public.tx_counter (id int primary key, v int not null)');
    await db.query('insert into public.tx_counter values (1, 0)');
    await db.query('create table public.tx_signal (task_id uuid primary key)');
    await db.query(`alter database "${db.name}" set default_transaction_isolation = 'serializable'`);
    await python.worker(WORKER);
    const id = await enqueue(db, 'tx', 'tx_isolation', {});
    const sync = await enqueue(db, 'tx', 'tx_isolation_sync', {});
    await waitForEffect(fx, id, 'bump', { phase: 'read', attempt: 1 });
    await db.query('update public.tx_counter set v = 100 where id = 1');
    await db.query('insert into public.tx_signal values ($1)', [id]);
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    await expect.poll(() => taskState(db, sync), { timeout: 20_000 }).toBe('succeeded');
    const levels = { default: 'read committed', 'read committed': 'read committed', 'repeatable read': 'repeatable read', serializable: 'serializable' };
    expect(await taskRow(db, id)).toMatchObject({ result: { levels, bump: { seen: 100, tries: 2 } }, epoch: '1' });
    expect(await taskRow(db, sync)).toMatchObject({ result: levels, epoch: '1' });
    expect(await db.query('select v from public.tx_counter where id = 1')).toEqual([{ v: 101 }]);
    expect(await fxSummary(fx, id)).toEqual({ 'bump/try@1': 2, 'bump/read@1': 1 });
  });

  test('an isolation option other than the three levels is refused before the step takes a number', { timeout: 60_000 }, async ({ db, python }) => {
    await python.worker(WORKER);
    const id = await enqueue(db, 'tx', 'tx_isolation_refused', {});
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    expect(await taskRow(db, id)).toMatchObject({
      result: { refused: "ValueProfileError: isolation: must be 'read committed' (the default), 'repeatable read' or 'serializable'", next: 0 },
    });
  });

  test('durable calls inside the function are refused, and so is a connection already in a transaction', { timeout: 60_000 }, async ({ db, python }) => {
    await python.worker(WORKER);
    const id = await enqueue(db, 'tx', 'tx_refused', {});
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    expect(await taskRow(db, id)).toMatchObject({
      result: {
        nested: "RipresaError: ctx.step can't be called inside the function of step 'outer': durable calls belong to the handler, and a replay returns the step's checkpoint without running its function",
        busy: 'RipresaError: ctx.transaction: the connection is in a transaction; the step begins and ends its own',
      },
    });
  });
});

test.describe('python sdk: idempotency keys and started markers', () => {
  test("ctx.idempotency_key is the same in every attempt, outside the step and in its function, and differs for a later step of the same name", { timeout: 60_000 }, async ({ db, fx, python }) => {
    await python.worker(WORKER);
    const id = await enqueue(db, 'tx', 'keys', {});
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    const key = `${id}:0:charge`;
    expect(await taskRow(db, id)).toMatchObject({ result: { outside: key, inside: key, again: `${id}:1:charge` }, epoch: '2' });
    const effects = await taskEffects(fx, id);
    expect(effects.map((e) => [e.phase, e.detail])).toEqual([
      ['attempt 1', key],
      ['attempt 2', key],
    ]);
  });

  for (const how of ['raise', 'retry', 'exit'] as const) {
    test(`a step that started and recorded no result runs its reconcile function instead (${how})`, { timeout: 90_000 }, async ({ db, fx, python }) => {
      const args = how === 'exit' ? ['--queues', 'tx', '--lease', '4', '--concurrency', '1', '--poll', '0.1'] : WORKER;
      const a = await python.worker(args, { name: 'worker-a' });
      const id = await enqueue(db, 'tx', 'reconciled', { how });
      if (how === 'exit') {
        expect((await a.waitForExit({ timeoutMs: 20_000 })).code).toBe(9);
        await python.worker(args, { name: 'worker-b' });
      }
      await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('succeeded');
      const key = `${id}:0:charge`;
      const epoch = how === 'retry' ? 1 : 2;
      expect(await taskRow(db, id)).toMatchObject({ result: { result: `found ${key}`, after: 1, epoch }, epoch: String(epoch) });
      // The effect ran once, in attempt 1; then only the reconcile function, with the same key.
      expect(await fxSummary(fx, id)).toEqual({ 'charge/effect@1': 1, [`charge/reconcile@${epoch}`]: 1, [`after/done@${epoch}`]: 1 });
      expect((await taskEffects(fx, id)).filter((e) => e.effect.endsWith('/charge')).map((e) => e.detail)).toEqual([key, key]);
      expect(await checkpoints(db, id)).toEqual([
        { seq: 0, kind: 'step', name: 'charge', value: { ok: `found ${key}` } },
        { seq: 1, kind: 'step', name: 'ripresa:started', value: { ok: { step: 'charge', epoch: 1 } } },
        { seq: 2, kind: 'step', name: 'after', value: { ok: 1 } },
      ]);
    });
  }

  test('a step with a reconcile function that recorded its result replays both checkpoints and runs neither function', { timeout: 60_000 }, async ({ db, fx, python }) => {
    await python.worker(WORKER);
    const id = await enqueue(db, 'tx', 'reconciled', { how: 'none' });
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    const key = `${id}:0:charge`;
    expect(await taskRow(db, id)).toMatchObject({ result: { result: `charged ${key}`, after: 1, epoch: 2 }, epoch: '2' });
    expect(await fxSummary(fx, id)).toEqual({ 'charge/effect@1': 1, 'after/done@1': 1 });
  });

  // Review 6, R6-6 (core contract, "Started markers and reconcile functions"): the marker's epoch is
  // a JSON number, and readers check only its step. The SDK writes a number; a marker that another
  // SDK wrote with a string epoch (node-postgres returns bigint as text) is still the step's marker,
  // so the reconcile function runs instead of the step's function.
  test("a started marker's epoch is a JSON number, and readers check only its step: a marker with a string epoch still runs the reconcile function", { timeout: 60_000 }, async ({ db, fx, python, invariants }) => {
    invariants.optOut('inserts the string-epoch marker directly, as another SDK\'s attempt at epoch 1 would have written it', ['I2']);
    // Another SDK's attempt at epoch 1 claims the task, leaves the marker with a string epoch and
    // gives the task back, so the Python worker's attempt, at epoch 2, loads it. (An attempt at epoch
    // 1 loads no history: none can exist before a task's first attempt, section 6 item 10.)
    const foreign = await enqueue(db, 'tx', 'reconciled', { how: 'none' });
    const lease = await db.one<{ task_id: string; epoch: string; lease_token: string }>(
      `select task_id, epoch, lease_token from ripresa_v1.claim(gen_random_uuid(), 'tx', '[{"task": "reconciled", "version": 1}]', 1, 30000)`,
    );
    expect(lease).toMatchObject({ task_id: foreign, epoch: '1' });
    await db.query(
      `insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at) values ($1, 1, 'step', 'ripresa:started', '{"ok": {"step": "charge", "epoch": "1"}}', 1, clock_timestamp())`,
      [foreign],
    );
    expect((await db.one<{ status: string }>('select ripresa_v1.release($1, $2, $3) as status', [foreign, lease.epoch, lease.lease_token])).status).toBe('ok');
    const written = await enqueue(db, 'tx', 'reconciled', { how: 'none' });
    await python.worker(WORKER);
    for (const id of [written, foreign]) await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    const epochType = async (id: string) => (await db.one<{ type: string }>("select jsonb_typeof(value #> '{ok,epoch}') as type from ripresa_test.checkpoints where task_id = $1 and seq = 1", [id])).type;
    expect(await epochType(written)).toBe('number');
    expect(await epochType(foreign)).toBe('string');
    const key = `${foreign}:0:charge`;
    expect(await taskRow(db, foreign)).toMatchObject({ result: { result: `found ${key}`, after: 1, epoch: 3 }, epoch: '3' });
    expect(await fxSummary(fx, foreign)).toEqual({ 'charge/reconcile@2': 1, 'after/done@2': 1 });
  });

  test('a sync handler reconciles the same way', { timeout: 60_000 }, async ({ db, fx, python }) => {
    await python.worker(WORKER);
    const id = await enqueue(db, 'tx', 'reconciled_sync', {});
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    const key = `${id}:0:charge`;
    expect(await taskRow(db, id)).toMatchObject({ result: { result: `found ${key}`, epoch: 2 } });
    expect(await fxSummary(fx, id)).toEqual({ 'charge/effect@1': 1, 'charge/reconcile@2': 1 });
  });
});
