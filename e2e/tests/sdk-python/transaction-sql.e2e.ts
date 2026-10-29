// E08's SQL, for every SDK (core contract, "Transactional steps (E08)"): transaction_checkpoint
// writes a transaction checkpoint inside the caller's own transaction, fenced like put_checkpoint
// (the lease checked under the task's row lock, with the time read after the lock), so the
// checkpoint commits or rolls back with the step's SQL; engine_database identifies the engine's
// database, so an SDK can refuse a connection to another one.

import pg from 'pg';
import { createTestDb, urlFor } from '../../fixtures/db.ts';
import { expect, test } from '../../fixtures/index.ts';
import { Engine, type Lease, sqlError, waitUntilBlocked, waitUntilLeaseExpired } from '../engine/helpers.ts';

function txCheckpoint(e: Engine, l: Lease, seq: number, name: string, value: unknown) {
  return e.one<{ status: string; value: unknown }>('select * from ripresa_v1.transaction_checkpoint($1, $2, $3, $4, $5, $6)', [
    l.task_id,
    l.epoch,
    l.lease_token,
    seq,
    name,
    JSON.stringify(value),
  ]);
}

async function ledger(e: Engine): Promise<number[]> {
  return (await e.query<{ id: number }>('select id from public.ledger order by id')).map((r) => r.id);
}

test.describe('E08 SQL: transaction_checkpoint', () => {
  test("the checkpoint commits or rolls back with the caller's transaction; a repeat answers exists, another operation conflict, and neither writes", async ({ db }) => {
    await db.query('create table public.ledger (id int primary key)');
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {});
    const c = await e.claimOne();
    await e.query('begin');
    await e.query('insert into public.ledger values (1)');
    expect(await txCheckpoint(e, c, 0, 'debit', { ok: { n: 1 } })).toEqual({ status: 'stored', value: { ok: { n: 1 } } });
    await e.query('rollback');
    expect(await e.checkpoints(id)).toEqual([]);
    expect(await ledger(e)).toEqual([]);

    await e.query('begin');
    await e.query('insert into public.ledger values (1)');
    expect(await txCheckpoint(e, c, 0, 'debit', { ok: { n: 1 } })).toEqual({ status: 'stored', value: { ok: { n: 1 } } });
    await e.query('commit');
    expect((await e.checkpoints(id)).map((r) => [r.seq, r.kind, r.name, r.value])).toEqual([[0, 'transaction', 'debit', { ok: { n: 1 } }]]);
    expect(await ledger(e)).toEqual([1]);

    // It committed once: a repeat gets the stored value, and its caller rolls its SQL back.
    await e.query('begin');
    await e.query('insert into public.ledger values (2)');
    expect(await txCheckpoint(e, c, 0, 'debit', { ok: { n: 2 } })).toEqual({ status: 'exists', value: { ok: { n: 1 } } });
    expect(await txCheckpoint(e, c, 0, 'credit', { ok: 1 })).toEqual({ status: 'conflict', value: { ok: { n: 1 } } });
    await e.query('rollback');
    // A step at that seq conflicts with the transaction, whose stored value passed its schema.
    expect(await e.putCheckpoint(c, 0, 'step', 'debit', { ok: { n: 1 } })).toEqual({ status: 'conflict', value: { ok: { n: 1 } } });
    // A failure the handler survived is written alone, after the step's transaction rolled back.
    const failure = { error: { type: 'IntegrityError', message: 'duplicate key' } };
    expect(await txCheckpoint(e, c, 1, 'credit', failure)).toEqual({ status: 'stored', value: failure });
    expect(await ledger(e)).toEqual([1]);
    expect((await e.task(id)).state).toBe('running');
  });

  test('a lost lease writes nothing, whatever its caller does next: lease_lost', async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {});
    const c = await e.claimOne('q', { leaseMs: 5_000 });
    for (const wrong of [{ ...c, epoch: 2 }, { ...c, lease_token: '00000000-0000-4000-8000-000000000001' }]) {
      expect(await txCheckpoint(e, wrong, 0, 'debit', { ok: 1 })).toEqual({ status: 'lease_lost', value: null });
    }
    await e.advance(5_000); // a lease is live while now < expires_at
    await e.query('begin');
    expect(await txCheckpoint(e, c, 0, 'debit', { ok: 1 })).toEqual({ status: 'lease_lost', value: null });
    await e.query('commit');
    expect(await e.checkpoints(id)).toEqual([]);
  });

  test('the lease is checked under the row lock, with the time read after it: a call that waited while the lease expired gets lease_lost', { timeout: 60_000 }, async ({ db }) => {
    const e = await Engine.openRealClock(db);
    const id = await e.enqueue('q', 'job', {});
    const c = await e.claimOne('q', { leaseMs: 1_000 });
    const holder = await db.session();
    await holder.query('begin');
    await holder.query('select 1 from ripresa.tasks where id = $1 for update', [id]);
    const pid = await e.pid();
    await e.query('begin');
    const pending = txCheckpoint(e, c, 0, 'debit', { ok: 1 });
    await waitUntilBlocked(db, pid);
    await waitUntilLeaseExpired(db, id);
    await holder.query('rollback');
    expect(await pending).toEqual({ status: 'lease_lost', value: null });
    await e.query('commit');
    expect(await e.checkpoints(id)).toEqual([]);
  });

  test('invalid input raises 22023 before anything is locked or written', { timeout: 60_000 }, async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {});
    const c = await e.claimOne();
    const holder = await db.session();
    await holder.query('begin');
    await holder.query('select 1 from ripresa.tasks where id = $1 for update', [id]);
    const cases: [Lease, number, string, unknown, RegExp][] = [
      [c, 0, 'debit', { ok: 1, error: { type: 'E', message: 'm' } }, /^value: must be \{"ok": <value>\} or \{"error": <error object>\}/],
      [c, 0, 'debit', [1], /^value: must be/],
      [c, 0, 'debit', { error: { type: 'E' } }, /^value\.error/],
      [c, 0, '', { ok: 1 }, /^name: /],
      [c, 0, 'x'.repeat(256), { ok: 1 }, /^name: /],
      [c, -1, 'debit', { ok: 1 }, /^seq: /],
      [{ ...c, epoch: 0 }, 0, 'debit', { ok: 1 }, /^epoch: /],
    ];
    for (const [lease, seq, name, value, message] of cases) {
      const err = await sqlError(txCheckpoint(e, lease, seq, name, value));
      expect({ code: err?.code, message: err?.message }).toEqual({ code: '22023', message: expect.stringMatching(message) });
    }
    await holder.query('rollback');
    expect(await e.checkpoints(id)).toEqual([]);
  });

  test('a stored transaction that fails its schema answers corrupt with the error that quarantines the task, and writes nothing; put_checkpoint quarantines over it', async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {});
    const c = await e.claimOne();
    await e.query(
      "insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at) values ($1, 0, 'transaction', 'debit', '{\"done\": true}', 1, $2)",
      [id, e.now],
    );
    expect(await txCheckpoint(e, c, 0, 'debit', { ok: 1 })).toEqual({
      status: 'corrupt',
      value: { type: 'corrupt_checkpoint', message: expect.stringMatching(/^checkpoints\[0\]\.value: must be/), seq: 0, kind: 'transaction', name: 'debit' },
    });
    expect((await e.task(id)).state).toBe('running');
    // The engine's own functions hold a stored transaction to the envelope too.
    expect(await e.putCheckpoint(c, 0, 'step', 'debit', { ok: 1 })).toEqual({ status: 'quarantined', value: null });
    expect(await e.task(id)).toMatchObject({ state: 'quarantined', error: { type: 'corrupt_checkpoint', kind: 'transaction' } });
  });
});

test.describe('E08 SQL: engine_database', () => {
  test('one id on every connection to the database, another on another Ripresa database, and no function where Ripresa is not installed', { timeout: 60_000 }, async ({ db }) => {
    const mine = await db.one<{ id: string; database: string }>('select * from ripresa_v1.engine_database()');
    expect(mine.database).toBe(db.name);
    expect(mine.id).toMatch(/^\d+\/\d+\/\d{4}-\d\d-\d\dT/);
    const session = await db.session();
    expect((await session.query('select * from ripresa_v1.engine_database()')).rows).toEqual([mine]);
    const other = await createTestDb();
    try {
      const theirs = await other.one<{ id: string; database: string }>('select * from ripresa_v1.engine_database()');
      expect(theirs.database).toBe(other.name);
      expect(theirs.id).not.toBe(mine.id);
    } finally {
      await other.drop();
    }
    const plain = new pg.Client({ connectionString: urlFor('postgres') });
    await plain.connect();
    try {
      expect((await sqlError(plain.query('select * from ripresa_v1.engine_database()')))?.code).toBe('3F000');
    } finally {
      await plain.end();
    }
  });
});
