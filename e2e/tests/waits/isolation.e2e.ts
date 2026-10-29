// The lock protocol under every isolation level a session may default to. Engine calls can't
// choose their isolation level, so each race runs with the session's default_transaction_isolation
// set to READ COMMITTED, REPEATABLE READ and SERIALIZABLE in turn. The later transaction's snapshot
// predates the earlier one's commit: under READ COMMITTED it must see what the earlier one did;
// under the other two it must fail with 40001 (and the SDK retries it), never act on its old
// snapshot. Either way no wake-up is lost and no wait resolves twice.

import { expect, test } from '../../fixtures/index.ts';
import { type Claimed, Engine, sqlError } from '../engine/helpers.ts';
import { LEVELS, childWaitAt, sessionAt, settle, spawn, waitResults, waitRow, waitTasks } from './helpers.ts';

const CAPS = [
  { task: 'parent', version: 1 },
  { task: 'child', version: 1 },
];
const WAIT_SQL = 'select * from ripresa_v1.wait_tasks($1, $2, $3, $4, $5, $6::uuid[], $7, $8, $9)';
const COMPLETE_SQL = 'select ripresa_v1.complete($1, $2, $3, $4) as s';
const SPAWN_SQL = 'select * from ripresa_v1.spawn($1, $2, $3, $4, $5, $6, $7, $8)';
const spawnArgs = (l: Claimed, seq: number) => [l.task_id, l.epoch, l.lease_token, seq, `spawn-${seq}`, 'child', '{}', '{}'];
const openChildren = async (e: Engine, parent: string) =>
  (
    await e.one<{ n: number }>(
      "select count(*)::int as n from ripresa.tasks where parent_id = $1 and state not in ('succeeded', 'failed', 'cancelled')",
      [parent],
    )
  ).n;

const waitArgs = (l: Claimed, seq: number, kids: string[]) => [l.task_id, l.epoch, l.lease_token, seq, 'kids', kids, 'all', null, '{}'];
const completeArgs = (l: Claimed, result: unknown) => [l.task_id, l.epoch, l.lease_token, JSON.stringify(result)];
const succeeded = (task_id: string, result: unknown) => ({ task_id, state: 'succeeded', result, error: null });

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
        { status: 'resolved', outcome: { outcome: 'value', value: { mode: 'all', count: 1 } }, deadline_at: null },
      ]);
      expect((await e.task(parent)).state).toBe('running');
      expect(await waitRow(e, parent)).toBeUndefined();
      expect(await childWaitAt(e, parent, 1)).toEqual(want);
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
      expect(await childWaitAt(e, parent, 1)).toEqual({ outcome: 'value', value: [succeeded(kids[0]!, 'done')] });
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
      expect(await childWaitAt(e, parent, 2)).toEqual({ outcome: 'value', value: [succeeded(kids[0]!, 1), succeeded(kids[1]!, 2)] });
    });
  }
});

// Whatever adds an open child (spawn, resume) writes the parent's row before anything counts or
// reads its children, so the bound on open children and a new wait both hold at every level.
test.describe('adding an open child writes the parent first, at each isolation level', () => {
  for (const level of LEVELS) {
    test(`${level}: two spawns racing at the bound on open children admit one, never one too many`, async ({ db, sessions }) => {
      const e = await Engine.open(db);
      const { parent, p } = await family(e, 1);
      await e.query("update ripresa.queues set max_task_children = 2 where name = 'q'");
      const a = await sessionAt(sessions, 'a', level);
      const b = await sessionAt(sessions, 'b', level);
      // b's snapshot predates a's commit; a's spawn takes the last place.
      await b.begin();
      await b.query('select 1');
      await a.begin();
      expect(await a.query(SPAWN_SQL, spawnArgs(p, 1))).toMatchObject([{ status: 'stored', created: true }]);
      const pending = b.start(SPAWN_SQL, spawnArgs(p, 2));
      await b.expectBlocked({ by: a, on: 'transactionid' });
      await a.commit();

      let err = await sqlError(Promise.resolve(pending));
      await b.rollback();
      if (level !== 'read committed') {
        // The SDK retries the whole transaction, which counts again.
        expect(err?.code).toBe('40001');
        err = await sqlError(b.query(SPAWN_SQL, spawnArgs(p, 2)));
      }
      expect(err?.code).toBe('RP003');
      expect(await openChildren(e, parent)).toBe(2);
      expect(await e.query('select seq from ripresa.checkpoints where task_id = $1 order by seq', [parent])).toEqual([
        { seq: 0 },
        { seq: 1 },
      ]);
    });

    test(`${level}: a new wait never records a child as final once it was resumed`, async ({ db, sessions }) => {
      const e = await Engine.open(db);
      const parent = await e.enqueue('q', 'parent', {});
      const p = await e.claimOne('q', { caps: CAPS });
      const kid = (await spawn(e, p, 0, 'spawn-0', 'child', {})).child_id as string;
      expect(await e.cancel(kid)).toBe('cancelled');
      // An earlier wait recorded the child cancelled: that record never changes.
      expect((await waitTasks(e, p, 1, 'kids', [kid])).status).toBe('resolved');
      const worker = await sessionAt(sessions, 'parent', level);
      // The worker's snapshot predates the resume's commit.
      await worker.begin();
      await worker.query('select 1');
      expect(await e.one('select ripresa_v1.resume($1) as s', [kid])).toEqual({ s: 'resumed' });

      const pending = worker.start(WAIT_SQL, waitArgs(p, 2, [kid]));
      expect(await settle(level, worker, pending, WAIT_SQL, waitArgs(p, 2, [kid]))).toEqual([
        { status: 'waiting', outcome: null, deadline_at: null },
      ]);
      expect((await e.task(parent)).state).toBe('waiting');
      expect((await e.task(kid)).state).toBe('ready');
      expect((await waitResults(e, parent, 1)).map((r) => [r.task_id, r.state])).toEqual([[kid, 'cancelled']]);
    });
  }

  test('resume, an administrator action, may take a parent above its bound on open children', async ({ db }) => {
    const e = await Engine.open(db);
    const parent = await e.enqueue('q', 'parent', {});
    const p = await e.claimOne('q', { caps: CAPS });
    const first = (await spawn(e, p, 0, 'spawn-0', 'child', {})).child_id as string;
    expect(await e.cancel(first)).toBe('cancelled');
    await e.query("update ripresa.queues set max_task_children = 1 where name = 'q'");
    expect((await spawn(e, p, 1, 'spawn-1', 'child', {})).status).toBe('stored');
    expect(await e.one('select ripresa_v1.resume($1) as s', [first])).toEqual({ s: 'resumed' });
    expect(await openChildren(e, parent)).toBe(2);
    // The bound applies to spawn.
    expect((await sqlError(spawn(e, p, 2, 'spawn-2', 'child', {})))?.code).toBe('RP003');
  });
});
