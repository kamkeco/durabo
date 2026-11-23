// E22's decisions from data another transaction changes (contract section 3, "Snapshots"; the final
// review's D2 and D5). A REPEATABLE READ or SERIALIZABLE transaction reads its snapshot, which can
// predate the change; the call must raise 40001 (retried in a new transaction) or act on the change,
// never on the snapshot's stale copy. READ COMMITTED is the control: each statement sees the change.
//
// - D2: log_append's bound, the queue's max_log_entries, lowered by a put_queue committed after the
//   appender's snapshot. Before the fix the stale appender stored past the new bound.
// - D5: budget_settle's "nothing held" answer. After the attempt's first reservation budget_held stays
//   true, and a later reservation wrote no row the settle locks, so a settle whose snapshot predates
//   it answered settled and left the hold reserved; the completion then charged it in full.
// - RFD1 (FD-A's re-review): budget_reserve's "exists" answer, its inverse. A settle deleted the seq's
//   holds without writing a row the reservation locks, so a reservation repeated from a snapshot that
//   predates the settle saw the hold, answered exists and held nothing: the call's usage was dropped.

import { expect, test } from '../../fixtures/index.ts';
import { Engine, sqlError } from '../engine/helpers.ts';
import { append } from './helpers.ts';

const LEVELS = ['read committed', 'repeatable read', 'serializable'] as const;

/** A session whose transaction at `level` has taken its snapshot. */
async function snapshotAt(db: Parameters<typeof Engine.open>[0], level: string): Promise<Engine> {
  const s = await Engine.open(db);
  await s.query(`begin isolation level ${level}`);
  await s.query('select 1');
  return s;
}

async function logCount(e: Engine, id: string): Promise<number> {
  return (await e.one<{ n: number }>('select count(*)::int as n from ripresa.log_entries where task_id = $1', [id])).n;
}

for (const level of LEVELS) {
  test(`D2, ${level}: a log append honours a lower max_log_entries committed after its snapshot`, async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { max_log_entries: 10 });
    const id = await e.enqueue('q', 'job', {});
    const lease = await e.claimOne();
    expect((await append(e, lease, 0, 'chat', ['first'])).status).toBe('stored');

    const a = await snapshotAt(db, level);
    await e.putQueue('q', { max_log_entries: 1 });
    const error = await sqlError(append(a, lease, 1, 'chat', ['over-bound']));
    await a.query(error ? 'rollback' : 'commit');
    // READ COMMITTED sees the bound (RP003); a stronger level either sees the conflict (40001) or the
    // bound, never the snapshot's 10.
    expect(error?.code).toBe(level === 'read committed' ? 'RP003' : '40001');
    expect(await logCount(e, id)).toBe(1);
    if (level !== 'read committed') {
      // The retry, in a new transaction at the same level, meets the bound in force.
      const retry = await snapshotAt(db, level);
      expect((await sqlError(append(retry, lease, 1, 'chat', ['over-bound'])))?.code).toBe('RP003');
      await retry.query('rollback');
    }
  });

  test(`D2, ${level}: a log append never waits for a put_queue under way, and never passes its bound`, async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { max_log_entries: 10 });
    const id = await e.enqueue('q', 'job', {});
    const lease = await e.claimOne();
    expect((await append(e, lease, 0, 'chat', ['first'])).status).toBe('stored');

    const a = await snapshotAt(db, level);
    const admin = await Engine.open(db);
    await admin.query('begin isolation level read committed');
    await admin.query(`select * from ripresa_v1.put_queue('q', '{"max_log_entries": 1}')`);
    // At READ COMMITTED the append reads the committed bound (10) and doesn't lock the queue's row: the
    // change applies from the next call. A stronger level can't tell whether the change will commit, so
    // it raises 40001 rather than wait on a worker's path.
    const error = await sqlError(append(a, lease, 1, 'chat', ['during']));
    await a.query(error ? 'rollback' : 'commit');
    await admin.query('commit');
    if (level === 'read committed') {
      expect(error).toBeNull();
      expect(await logCount(e, id)).toBe(2);
    } else {
      expect(error?.code).toBe('40001');
      expect(await logCount(e, id)).toBe(1);
    }
  });

  test(`D5, ${level}: a budget settlement sees a reservation committed after its snapshot`, async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {}, { budgets: [{ scope: 'task', unit: 'tokens', limit: 10 }] });
    const l = await e.claimOne();
    const reserve = (seq: number, amount: number) =>
      e.one<{ status: string }>('select * from ripresa_v1.budget_reserve($1, $2, $3, $4, $5::jsonb)', [
        id, l.epoch, l.lease_token, seq, JSON.stringify({ tokens: amount }),
      ]);
    const settle = (s: Engine, seq: number) =>
      s.one<{ status: string }>(`select ripresa_v1.budget_settle($1, $2, $3, $4, '{"tokens": 0}') as status`, [
        id, l.epoch, l.lease_token, seq,
      ]);
    const budget = () => e.one<{ spent: number; reserved: number }>(
      'select spent::int, reserved::int from ripresa.budgets where owner = $1', [id]);

    expect((await reserve(0, 1)).status).toBe('reserved');
    expect((await settle(e, 0)).status).toBe('settled'); // budget_held stays true for the attempt
    const a = await snapshotAt(db, level);
    expect((await reserve(1, 9)).status).toBe('reserved');
    // The SDK's shape: the settle and the call's checkpoint in one transaction.
    const error = await sqlError((async () => {
      expect((await settle(a, 1)).status).toBe('settled');
      await a.putCheckpoint(l, 1, 'step', 'call', { ok: 'done' });
    })());
    await a.query(error ? 'rollback' : 'commit');
    if (level === 'read committed') {
      expect(error).toBeNull();
    } else {
      expect(error?.code).toBe('40001');
      expect(await budget()).toEqual({ spent: 0, reserved: 9 });
      const retry = await snapshotAt(db, level);
      expect((await settle(retry, 1)).status).toBe('settled');
      await retry.putCheckpoint(l, 1, 'step', 'call', { ok: 'done' });
      await retry.query('commit');
    }
    expect(await budget()).toEqual({ spent: 0, reserved: 0 });
    expect(await e.complete(l, null)).toBe('ok');
    expect(await budget()).toEqual({ spent: 0, reserved: 0 });
  });

  test(`RFD1, ${level}: a repeated reservation never acknowledges a hold settled after its snapshot`, async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {}, { budgets: [{ scope: 'task', unit: 'tokens', limit: 10 }] });
    const l = await e.claimOne();
    const reserve = (s: Engine) =>
      s.one<{ status: string }>(`select * from ripresa_v1.budget_reserve($1, $2, $3, 0, '{"tokens": 9}')`, [
        id, l.epoch, l.lease_token,
      ]);
    const settle = (s: Engine, used: number) =>
      s.one<{ status: string }>('select ripresa_v1.budget_settle($1, $2, $3, 0, $4::jsonb) as status', [
        id, l.epoch, l.lease_token, JSON.stringify({ tokens: used }),
      ]);
    const budget = () => e.one<{ spent: number; reserved: number }>(
      'select spent::int, reserved::int from ripresa.budgets where owner = $1', [id]);

    expect((await reserve(e)).status).toBe('reserved');
    const a = await snapshotAt(db, level);
    // B settles seq 0 (usage 0) and commits: the hold is gone.
    expect((await settle(e, 0)).status).toBe('settled');
    expect(await budget()).toEqual({ spent: 0, reserved: 0 });
    // A repeats the reservation (an SDK's retry after a lost reply, inside the application's transaction).
    let status = '';
    let error = await sqlError((async () => { status = (await reserve(a)).status; })());
    if (!error) error = await sqlError(a.query('commit'));
    if (error) await a.query('rollback');
    if (level === 'read committed') {
      expect(error).toBeNull();
    } else if (error) {
      // A stronger level sees the conflict, and nothing it did took effect; the retry reserves anew.
      expect(error.code).toBe('40001');
      expect(await budget()).toEqual({ spent: 0, reserved: 0 });
      const retry = await snapshotAt(db, level);
      expect((await reserve(retry)).status).toBe('reserved');
      await retry.query('commit');
      status = 'reserved';
    }
    // Never "exists" for a hold that's gone: the reservation holds the call's 9.
    expect(status).toBe('reserved');
    expect(await budget()).toEqual({ spent: 0, reserved: 9 });
    expect((await settle(e, 9)).status).toBe('settled');
    expect(await e.complete(l, 'done')).toBe('ok');
    expect(await budget()).toEqual({ spent: 9, reserved: 0 });
  });
}

test('RFD1: at READ COMMITTED a repeated reservation answers exists and locks nothing; at REPEATABLE READ and SERIALIZABLE it locks its holds FOR SHARE', async ({ db }) => {
  // FD-A's rule: READ COMMITTED takes no new lock. Its statement's snapshot comes after lock_lease's
  // task-row lock, which a settle takes first, so a hold a settle deleted is invisible already.
  const e = await Engine.open(db);
  const id = await e.enqueue('q', 'job', {}, { budgets: [{ scope: 'task', unit: 'tokens', limit: 10 }] });
  const l = await e.claimOne();
  const reserve = (s: Engine) =>
    s.one<{ status: string }>(`select * from ripresa_v1.budget_reserve($1, $2, $3, 0, '{"tokens": 9}')`, [id, l.epoch, l.lease_token]);
  // The hold row's xmax, read in the repeating transaction: 0 unless a lock (or a delete) marked it.
  const locked = async (s: Engine) =>
    (await s.one<{ locked: boolean }>("select bool_or(h.xmax::text <> '0') as locked from ripresa.budget_holds as h where h.task_id = $1", [id])).locked;
  expect((await reserve(e)).status).toBe('reserved');
  for (const level of LEVELS) {
    const a = await snapshotAt(db, level);
    expect((await reserve(a)).status).toBe('exists');
    expect({ level, locked: await locked(a) }).toEqual({ level, locked: level !== 'read committed' });
    await a.query('rollback');
  }
});
