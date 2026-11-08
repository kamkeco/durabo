// The cascade decides on the version of a row it locked (contract section 8, rule c, and section
// "Waits, mailboxes and child workflows (E06)"). At READ COMMITTED a row lock that follows a
// concurrent committed update returns the version it locked, while a read of the same row beside
// the lock returns the statement's snapshot: a selector that locks a parent but reads its state
// elsewhere cancels a child of a parent an administrator has just resumed. REPEATABLE READ and
// SERIALIZABLE fail with 40001 instead, and the retry sees the resume.
//
// The interleaving is forced inside the selector: the test database's own copy of cascade_victims
// waits at a gate (an advisory-lock barrier) in the lateral that locks a deferred child's parent,
// after the statement took its snapshot and before the lock. The gate's predicate is always true,
// so it changes no decision, and nothing else changes.

import { expect, test } from '../../fixtures/index.ts';
import type { Gate, TestDb } from '../../fixtures/index.ts';
import { BOOM, Engine, T0 } from '../engine/helpers.ts';
import { LEVELS, checkpointAt, receive, send, sessionAt, settle, spawn, waitTasks } from './helpers.ts';

const CAPS = [
  { task: 'parent', version: 1 },
  { task: 'child', version: 1 },
  { task: 'job', version: 1 },
];
const TICK_SQL = 'select * from ripresa_v1.tick(null, 60000)';
const at = (ms: number) => new Date(Date.parse(T0) + ms).toISOString();

/**
 * Makes the test database's cascade_victims wait at `gate` in its branch for deferred ids, in the
 * lateral that locks a child's parent: after the statement's snapshot, before the lock. That lateral
 * is the one whose probe has no parentheses and ends in a lock, before and after the fix. A final
 * parent is locked by its ripresa.final_parents row (E17's history layout: the parent has moved).
 */
async function gateParentLock(db: TestDb, gate: Gate): Promise<void> {
  await db.query(`create function public.at_gate(uuid) returns boolean language plpgsql volatile as $$
                  begin perform pg_advisory_xact_lock_shared(${gate.key[0]}, ${gate.key[1]}); return true; end $$`);
  const { def } = await db.one<{ def: string }>("select pg_get_functiondef('ripresa.cascade_victims(uuid[], uuid[], boolean)'::regprocedure) as def");
  const deferred = def.slice(def.indexOf('if p_ids is not null then'), def.indexOf('elsif p_parents is not null then'));
  const locks = [...deferred.matchAll(/from ripresa\.final_parents as (\w+)(\s+where [^()]*?)(\s+offset 0 for no key update skip locked)/g)];
  expect(locks.map((m) => m[0].replace(/\s+/g, ' '))).toHaveLength(1);
  const [lock, alias, where, rest] = locks[0]!;
  const gated = deferred.replace(lock, () => `from ripresa.final_parents as ${alias}${where} and public.at_gate(${alias}.task_id)${rest}`);
  await db.query(def.replace(deferred, () => gated));
}

/** Makes the test database's tick_waits wait at `gate` in its selector, before it locks a task. */
async function gateWaitsSelector(db: TestDb, gate: Gate): Promise<void> {
  await db.query(`create function public.at_gate(uuid) returns boolean language plpgsql volatile as $$
                  begin perform pg_advisory_xact_lock_shared(${gate.key[0]}, ${gate.key[1]}); return true; end $$`);
  const { def } = await db.one<{ def: string }>("select pg_get_functiondef('ripresa.tick_waits(timestamptz, timestamptz, int)'::regprocedure) as def");
  const due = /(where w\.deadline_at <= p_now)(\s+and \(w\.deadline_at, w\.task_id\) > \(v_after_due, v_after_id\))/g;
  expect([...def.matchAll(due)]).toHaveLength(1);
  await db.query(def.replace(due, (_, where: string, rest: string) => `${where} and public.at_gate(t.id)${rest}`));
}

test('the waits job admits a timeout by the wait its task has once both are held, not by the one its snapshot read', async ({ db, sessions }) => {
  const e = await Engine.open(db);
  // 100 tasks waiting on a message for a second: 300 rows of timeouts, one batch's worth.
  for (let i = 0; i < 100; i++) await e.enqueue('q', 'job', {});
  const claimed = await e.claim('q', { caps: CAPS, limit: 100 });
  expect(claimed).toHaveLength(100);
  for (const c of claimed) expect((await receive(e, c, 0, 'r', 't', 1_000)).status).toBe('waiting');
  const last = claimed.map((c) => c.task_id).sort().at(-1)!;

  // The selector reads every wait, and stops before its locks. Meanwhile the last task, the last in
  // the batch's order, gets its message, runs again and waits for a child for a millisecond: a
  // child wait that hands the child to the cascade when it times out, a row more.
  const gate = await sessions.gate('waits selector');
  await gateWaitsSelector(db, gate);
  const ticker = await sessionAt(sessions, 'ticker', 'read committed');
  await ticker.query("select set_config('ripresa.fake_now', $1, false)", [at(2_000)]);
  await ticker.begin();
  const pending = ticker.start<{ report: Record<string, Record<string, unknown>> }>(TICK_SQL);
  await gate.waitForWaiters(1);
  const other = await Engine.open(db, at(1_500));
  await send(other, last, 't', 'go');
  const again = await other.claimOne('q', { caps: CAPS });
  expect(again.task_id).toBe(last);
  const child = (await spawn(other, again, 1, 'spawn', 'child', {}, { queue: 'kids' })).child_id as string;
  expect((await waitTasks(other, again, 2, 'w', [child], 'all', 1)).status).toBe('waiting');
  await gate.open();
  const [tick] = await settle('read committed', ticker, pending, TICK_SQL, []);

  // 99 timeouts of 3 rows and one of 4 don't fit one batch of 300: the last starts a second.
  expect(tick!.report.waits).toMatchObject({ resolved: 100, batches: 2, errors: 0, locked: 0 });
  expect((await checkpointAt(e, last, 2))?.value).toEqual({ outcome: 'timeout' });
});

test.describe("the deferred cascade decides on the parent's version it locked", () => {
  for (const level of LEVELS) {
    test(`a parent resumed after a ${level} tick's snapshot, before the lock, keeps its waiting child`, async ({ db, sessions }) => {
      const e = await Engine.open(db);
      // A parent that failed for good with a child waiting on a message.
      const parent = await e.enqueue('q', 'parent', {});
      const p = await e.claimOne('q', { caps: CAPS });
      const child = (await spawn(e, p, 0, 'spawn', 'child', {}, { queue: 'kids' })).child_id as string;
      expect((await e.fail(p, BOOM, false)).status).toBe('failed');
      const c = await e.claimOne('kids', { caps: CAPS });
      expect((await receive(e, c, 0, 'r', 't')).status).toBe('waiting');
      // Another transaction holds the child's wait: the cascade sets the child aside for a second.
      const holder = await sessions.holding('holder', 'select 1 from ripresa.waits where task_id = $1 for update', [child]);
      expect((await e.tick(60_000)).report.cascade).toMatchObject({ cancelled: 0, locked: 1, errors: 0 });
      await holder.rollback();

      // Due again, the child is taken from the job's deferrals; the tick stops before its parent's lock.
      const gate = await sessions.gate('parent lock');
      await gateParentLock(db, gate);
      const ticker = await sessionAt(sessions, 'ticker', level);
      await ticker.query("select set_config('ripresa.fake_now', $1, false)", [at(2_000)]);
      await ticker.begin();
      const pending = ticker.start<{ report: Record<string, Record<string, unknown>> }>(TICK_SQL);
      await gate.waitForWaiters(1);
      const admin = await sessions.open('admin');
      await admin.query("select set_config('ripresa.fake_now', $1, false)", [at(2_000)]);
      expect(await admin.query('select ripresa_v1.resume($1) as s', [parent])).toEqual([{ s: 'resumed' }]);
      await gate.open();
      const [tick] = await settle(level, ticker, pending, TICK_SQL, []);

      expect(tick!.report.cascade).toMatchObject({ cancelled: 0, errors: 0, quarantined: 0 });
      const rows = await e.query<{ id: string; state: string; error: unknown }>(
        'select id, state, error from ripresa_test.tasks where id = any ($1::uuid[])',
        [[parent, child]],
      );
      expect(Object.fromEntries(rows.map((r) => [r.id, r.state]))).toEqual({ [parent]: 'ready', [child]: 'waiting' });
      expect(await e.query('select seq, kind from ripresa.waits where task_id = $1', [child])).toEqual([{ seq: 0, kind: 'receive' }]);
    });
  }
});
