// The lock protocol under every isolation level a session may default to. Engine calls can't
// choose their isolation level, so each race runs with the session's default_transaction_isolation
// set to READ COMMITTED, REPEATABLE READ and SERIALIZABLE in turn. The later transaction's snapshot
// predates the earlier one's commit: under READ COMMITTED it must see what the earlier one did;
// under the other two it must fail with 40001 (and the SDK retries it), never act on its old
// snapshot. Either way no wake-up is lost and no wait resolves twice.

import { expect, test } from '../../fixtures/index.ts';
import type { Session, Sessions } from '../../fixtures/index.ts';
import { type Claimed, Engine, T0, sqlError } from '../engine/helpers.ts';
import { checkpointAt, spawn, waitRow, waitTasks } from './helpers.ts';

export const LEVELS = ['read committed', 'repeatable read', 'serializable'] as const;
export type Level = (typeof LEVELS)[number];

const CAPS = [
  { task: 'parent', version: 1 },
  { task: 'child', version: 1 },
];
const WAIT_SQL = 'select * from ripresa_v1.wait_tasks($1, $2, $3, $4, $5, $6::uuid[], $7, $8, $9)';
const COMPLETE_SQL = 'select ripresa_v1.complete($1, $2, $3, $4) as s';

const waitArgs = (l: Claimed, seq: number, kids: string[]) => [l.task_id, l.epoch, l.lease_token, seq, 'kids', kids, 'all', null, '{}'];
const completeArgs = (l: Claimed, result: unknown) => [l.task_id, l.epoch, l.lease_token, JSON.stringify(result)];
const succeeded = (task_id: string, result: unknown) => ({ task_id, state: 'succeeded', result, error: null });

/** A session on the engine's virtual clock whose transactions default to `level`. */
export async function sessionAt(sessions: Sessions, label: string, level: Level): Promise<Session> {
  const s = await sessions.open(label);
  await s.query("select set_config('ripresa.fake_now', $1, false), set_config('default_transaction_isolation', $2, false)", [T0, level]);
  return s;
}

/**
 * Settles a call `s` started in its open transaction, after the transaction it was blocked by
 * committed: under READ COMMITTED it succeeds and commits; under REPEATABLE READ and SERIALIZABLE
 * it fails with 40001 and is retried in a new transaction, as SDKs do. Returns the rows that took
 * effect.
 */
export async function settle<R>(level: Level, s: Session, pending: PromiseLike<R[]>, sql: string, params: unknown[]): Promise<R[]> {
  if (level === 'read committed') {
    const rows = await pending;
    await s.commit();
    return rows;
  }
  expect((await sqlError(Promise.resolve(pending)))?.code).toBe('40001');
  await s.rollback();
  return s.query(sql, params) as Promise<R[]>;
}

/** A parent running with `n` children it spawned, each claimed by a worker. */
async function family(e: Engine, n: number) {
  const parent = await e.enqueue('q', 'parent', {});
  const p = await e.claimOne('q', { caps: CAPS });
  const kids: string[] = [];
  for (let i = 0; i < n; i++) kids.push((await spawn(e, p, i, `spawn-${i}`, 'child', { i })).child_id as string);
  const claimed = await e.claim('q', { caps: CAPS, limit: n });
  const leases = kids.map((id) => claimed.find((c) => c.task_id === id) as Claimed);
  return { parent, p, kids, leases };
}

test.describe('the lock protocol under each isolation level', () => {
  for (const level of LEVELS) {
    test(`${level}: a parent registering a wait while its child finishes gets the child, never a lost wake-up`, async ({ db, sessions }) => {
      const e = await Engine.open(db);
      const { parent, p, kids, leases } = await family(e, 1);
      const child = await sessionAt(sessions, 'child', level);
      const worker = await sessionAt(sessions, 'parent', level);
      // The parent's snapshot predates the child's commit.
      await worker.begin();
      await worker.query('select 1');
      await child.begin();
      expect(await child.query(COMPLETE_SQL, completeArgs(leases[0]!, 'done'))).toEqual([{ s: 'ok' }]);
      const pending = worker.start(WAIT_SQL, waitArgs(p, 1, kids));
      await worker.expectBlocked({ by: child, on: 'transactionid' });
      await child.commit();

      const want = { outcome: 'value', value: [succeeded(kids[0]!, 'done')] };
      expect(await settle(level, worker, pending, WAIT_SQL, waitArgs(p, 1, kids))).toEqual([
        { status: 'resolved', outcome: want, deadline_at: null },
      ]);
      expect((await e.task(parent)).state).toBe('running');
      expect(await waitRow(e, parent)).toBeUndefined();
      expect(await checkpointAt(e, parent, 1)).toEqual({ kind: 'wait', name: 'kids', value: want });
    });

    test(`${level}: a child finishing while its parent registers the wait wakes the parent`, async ({ db, sessions }) => {
      const e = await Engine.open(db);
      const { parent, p, kids, leases } = await family(e, 1);
      const child = await sessionAt(sessions, 'child', level);
      const worker = await sessionAt(sessions, 'parent', level);
      // The child's snapshot predates the registration's commit.
      await child.begin();
      await child.query('select 1');
      await worker.begin();
      expect(await worker.query(WAIT_SQL, waitArgs(p, 1, kids))).toEqual([{ status: 'waiting', outcome: null, deadline_at: null }]);
      const pending = child.start(COMPLETE_SQL, completeArgs(leases[0]!, 'done'));
      await child.expectBlocked({ by: worker, on: 'transactionid' });
      await worker.commit();

      expect(await settle(level, child, pending, COMPLETE_SQL, completeArgs(leases[0]!, 'done'))).toEqual([{ s: 'ok' }]);
      expect((await e.task(parent)).state).toBe('ready');
      expect(await waitRow(e, parent)).toBeUndefined();
      expect(await checkpointAt(e, parent, 1)).toEqual({
        kind: 'wait',
        name: 'kids',
        value: { outcome: 'value', value: [succeeded(kids[0]!, 'done')] },
      });
    });

    test(`${level}: two children finishing at once wake a parent waiting for all of them, exactly once`, async ({ db, sessions }) => {
      const e = await Engine.open(db);
      const { parent, p, kids, leases } = await family(e, 2);
      expect((await waitTasks(e, p, 2, 'kids', kids)).status).toBe('waiting');
      const first = await sessionAt(sessions, 'first', level);
      const second = await sessionAt(sessions, 'second', level);
      // The second child's snapshot predates the first one's commit.
      await second.begin();
      await second.query('select 1');
      await first.begin();
      expect(await first.query(COMPLETE_SQL, completeArgs(leases[0]!, 1))).toEqual([{ s: 'ok' }]);
      const pending = second.start(COMPLETE_SQL, completeArgs(leases[1]!, 2));
      await second.expectBlocked({ by: first, on: 'transactionid' });
      await first.commit();

      expect(await settle(level, second, pending, COMPLETE_SQL, completeArgs(leases[1]!, 2))).toEqual([{ s: 'ok' }]);
      expect((await e.task(parent)).state).toBe('ready');
      expect(await waitRow(e, parent)).toBeUndefined();
      expect(await checkpointAt(e, parent, 2)).toEqual({
        kind: 'wait',
        name: 'kids',
        value: { outcome: 'value', value: [succeeded(kids[0]!, 1), succeeded(kids[1]!, 2)] },
      });
    });
  }
});
