// A transactional step's timeout, a function that outlives it, and a worker connection the step can't
// get (core contract, "Transactional steps (E08)", rules 8 and 9): the timeout fails the try as a step
// timeout, retried like any failure, and rolls the transaction back; nothing the function does after
// it commits (the worker's own connection is closed; the application's is rolled back once the
// function settles); a pool checkout that times out is the step's failure, retried, and recorded
// when the handler survives it. Rows land in public.tx_ledger (e2e/workers/python/tasks_tx.py).

import type { TestDb } from '../../fixtures/index.ts';
import { expect, test } from '../../fixtures/index.ts';
import { enqueue, taskEffects, taskRow, taskState } from './support.ts';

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

test.describe('python sdk: a transactional step\'s timeout and a function that outlives it', () => {
  for (const task of ['tx_timeout', 'tx_timeout_sync']) {
    for (const app of [false, true]) {
      const where = app ? "the application's connection" : "the worker's own connection";
      test(`a try that times out fails as a step timeout, retried, and rolls back; the function, which outlives it on ${where}, commits nothing (${task})`, { timeout: 90_000 }, async ({ db, fx, python }) => {
        await ledgerTable(db);
        const worker = await python.worker(WORKER);
        const id = await enqueue(db, 'tx', task, { app });
        await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toMatch(/^(succeeded|failed|quarantined)$/);
        expect(await taskRow(db, id)).toMatchObject({ state: 'succeeded', result: { caught: 'StepTimeout', after: 3 }, epoch: '1' });
        // Two tries, each timed out; row 1 of each rolled back, and row 2, written after the
        // timeout, either refused (the worker's connection is closed) or written inside the
        // transaction and rolled back with it once the function settled.
        const effects = await taskEffects(fx, id);
        expect(effects.filter((e) => e.effect === `${id}/slow`).map((e) => e.phase)).toEqual(['try', 'try']);
        // (An async function's last late write may be cancelled by the attempt's end before it reports.)
        const late = effects.filter((e) => /\/late\d$/.test(e.effect)).map((e) => e.detail);
        expect(late.length).toBeGreaterThan(0);
        expect(late).toEqual(late.map(() => (app ? 'ok' : 'OperationalError')));
        expect(await rows(db, id)).toEqual([{ epoch: '1', n: 3 }]);
        expect(await checkpoints(db, id)).toEqual([
          { seq: 0, kind: 'transaction', name: 'slow', value: { error: expect.objectContaining({ type: 'step_timeout', message: "transaction 'slow' timed out after 0.5 s" }) } },
          { seq: 1, kind: 'transaction', name: 'after', value: { ok: 3 } },
        ]);
        const said = app
          ? "the application's connection it runs on is rolled back once it settles"
          : "the worker's connection it runs on is closed, so the server rolls its transaction back";
        expect(worker.output()).toMatch(new RegExp(`task ${id}: transactional step 'slow': its function still runs as its try ends; ${said}`));
        expect(worker.output()).toMatch(new RegExp(`task ${id}: step 'slow' failed \\(attempt 1 of 2\\): StepTimeout`));
      });
    }
  }

  // The worker's transaction pool holds one connection with concurrency 1, and `hold` keeps it 11 s:
  // `quick`'s checkout times out after the pool's 10 s.
  for (const tries of [2, 1]) {
    test(`a pool checkout that times out is the step's failure: ${tries === 2 ? 'retried by the step\'s policy, its second try runs' : 'recorded when the handler survives it, and replayed'}`, { timeout: 90_000 }, async ({ db, fx, python }) => {
      await ledgerTable(db);
      const worker = await python.worker(['--queues', 'tx', '--lease', '10', '--concurrency', '1', '--poll', '0.1']);
      const id = await enqueue(db, 'tx', 'tx_starved', { tries });
      await expect.poll(() => taskState(db, id), { timeout: 60_000 }).toMatch(/^(succeeded|failed|quarantined)$/);
      if (tries === 2) {
        expect(await taskRow(db, id)).toMatchObject({ state: 'succeeded', result: ['held', 'quick'] });
        expect(worker.output()).toMatch(new RegExp(`task ${id}: step 'quick' failed \\(attempt 1 of 2\\): PoolTimeout`));
        expect((await taskEffects(fx, id)).map((e) => e.phase)).toEqual(['try']);
        expect(await rows(db, id)).toEqual([{ epoch: '1', n: 1 }]);
        expect((await checkpoints(db, id)).map((c) => [c.seq, c.name, Object.keys(c.value as object)[0]])).toEqual([[0, 'hold', 'ok'], [1, 'quick', 'ok']]);
      } else {
        expect(await taskRow(db, id)).toMatchObject({ state: 'succeeded', result: ['held', 'PoolTimeout'] });
        expect((await taskEffects(fx, id)).map((e) => e.phase)).toEqual([]);
        expect(await rows(db, id)).toEqual([]);
        expect(await checkpoints(db, id)).toEqual([
          { seq: 0, kind: 'transaction', name: 'hold', value: { ok: 'held' } },
          { seq: 1, kind: 'transaction', name: 'quick', value: { error: expect.objectContaining({ type: 'PoolTimeout' }) } },
        ]);
      }
    });
  }
});
