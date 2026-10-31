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
import { LEVELS, receive, sessionAt, settle, spawn } from './helpers.ts';

const CAPS = [
  { task: 'parent', version: 1 },
  { task: 'child', version: 1 },
];
const TICK_SQL = 'select * from ripresa_v1.tick(null, 60000)';
const at = (ms: number) => new Date(Date.parse(T0) + ms).toISOString();

/**
 * Makes the test database's cascade_victims wait at `gate` in its branch for deferred ids, in the
 * lateral that locks a child's parent: after the statement's snapshot, before the lock. That lateral
 * is the one whose probe has no parentheses and ends in a lock, before and after the fix.
 */
async function gateParentLock(db: TestDb, gate: Gate): Promise<void> {
  await db.query(`create function public.at_gate(uuid) returns boolean language plpgsql volatile as $$
                  begin perform pg_advisory_xact_lock_shared(${gate.key[0]}, ${gate.key[1]}); return true; end $$`);
  const { def } = await db.one<{ def: string }>("select pg_get_functiondef('ripresa.cascade_victims(uuid[], uuid[], boolean)'::regprocedure) as def");
  const deferred = def.slice(def.indexOf('if p_ids is not null then'), def.indexOf('elsif p_parents is not null then'));
  const locks = [...deferred.matchAll(/from ripresa\.tasks as (\w+)(\s+where [^()]*?)(\s+offset 0 for no key update skip locked)/g)];
  expect(locks.map((m) => m[0].replace(/\s+/g, ' '))).toHaveLength(1);
  const [lock, alias, where, rest] = locks[0]!;
  const gated = deferred.replace(lock, () => `from ripresa.tasks as ${alias}${where} and public.at_gate(${alias}.id)${rest}`);
  await db.query(def.replace(deferred, () => gated));
}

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
        'select id, state, error from ripresa.tasks where id = any ($1::uuid[])',
        [[parent, child]],
      );
      expect(Object.fromEntries(rows.map((r) => [r.id, r.state]))).toEqual({ [parent]: 'ready', [child]: 'waiting' });
      expect(await e.query('select seq, kind from ripresa.waits where task_id = $1', [child])).toEqual([{ seq: 0, kind: 'receive' }]);
    });
  }
});
