// Retention deletes a task once the expire_at of the row it locked has passed (contract section 8,
// rule c and Retention). A task can finish again after retention read it as expired: resumed, then
// cancelled or completed, with the expire_at its queue's retention gives it then. Neither a row the
// job set aside earlier, nor a candidate whose version changed between the sweep's read and its
// lock, may be deleted on the expire_at the task no longer has. Nor may one whose new expire_at is
// ripresa.max_ts(), the value that never passes (contract section 4), when the clock reaches it.
//
// The race is forced inside the sweep: the test database's own copy of tick_retention waits at a
// gate (an advisory-lock barrier) in the statement that locks the candidates, after its snapshot and
// before the lock. The gate's predicate is always true, so it changes no decision.

import { expect, test } from '../../fixtures/index.ts';
import type { Gate, TestDb } from '../../fixtures/index.ts';
import { BOOM, Engine, T0 } from '../engine/helpers.ts';
import { LEVELS, sessionAt, settle, spawn } from '../waits/helpers.ts';

const CAPS = [
  { task: 'parent', version: 1 },
  { task: 'child', version: 1 },
  { task: 'job', version: 1 },
];
const WEEK = 7 * 24 * 3600 * 1000;
const TICK_SQL = 'select * from ripresa_v1.tick(null, 60000)';
const weekAfter = (at: string) => new Date(Date.parse(at) + WEEK);
// ripresa.max_ts(), and a second before it: a week's retention from then saturates to max_ts().
const MAX_TS = '9999-12-31T00:00:00.000Z';
const EVE = '9999-12-30T23:59:59.000Z';

/**
 * Makes the test database's retention wait at `gate` in the cursor's lock of its candidates (E17,
 * 430: retention_finished_batch's lock of the overflow table's rows, where every finished task of
 * this clock is).
 */
async function gateSweepLock(db: TestDb, gate: Gate): Promise<void> {
  await db.query(`create function public.at_gate(uuid) returns boolean language plpgsql volatile as $$
                  begin perform pg_advisory_xact_lock_shared(${gate.key[0]}, ${gate.key[1]}); return true; end $$`);
  const { def } = await db.one<{ def: string }>(
    "select pg_get_functiondef('ripresa.retention_finished_batch(ripresa.tick_run, uuid[], int)'::regprocedure) as def",
  );
  const lock = /(select f\.id from ripresa\.finished_overflow as f where f\.id = any \(p_ids\))(\s+order by f\.id for update skip locked)/g;
  const found = [...def.matchAll(lock)];
  expect(found.map((m) => m[0].replace(/\s+/g, ' '))).toHaveLength(1);
  await db.query(def.replace(lock, (_, where: string, rest: string) => `${where} and public.at_gate(f.id)${rest}`));
}

/**
 * The retention fence settled at now (E17, 430; design B, "The horizon"): a throwaway task of queue
 * `fence` (retention 0) finished, the tick that publishes the fence, then the tick whose seal
 * settles it and whose pass deletes the task. A task finishing after it at this instant is behind
 * the settled fence, so a tick at REPEATABLE READ (whose seal doesn't run) or one beside a
 * transaction holding an xid (which the barrier would wait for) still reaches it.
 */
async function settleFence(e: Engine): Promise<void> {
  await e.putQueue('fence', { retention_ms: 0 });
  await e.enqueue('fence', 'job', {});
  expect(await e.complete(await e.claimOne('fence', { caps: CAPS }), null)).toBe('ok');
  expect((await e.tick(60_000)).report.retention).toMatchObject({ fence_published: true, deleted: 0 });
  expect((await e.tick(60_000)).report.retention).toMatchObject({ deleted: 1 });
}

test.describe('retention decides on the expire_at of the row it locked', () => {
  test('a task it set aside, then resumed and finished again, stays until its new expire_at', async ({ db }) => {
    const e = await Engine.open(db);
    await settleFence(e);
    await e.putQueue('q', { retention_ms: 0 });
    await e.putQueue('kids', { retention_ms: 0 });
    await e.enqueue('q', 'parent', {});
    const p = await e.claimOne('q', { caps: CAPS, leaseMs: 600_000 });
    const child = (await spawn(e, p, 0, 'spawn', 'child', {}, { queue: 'kids' })).child_id as string;
    expect((await e.fail(await e.claimOne('kids', { caps: CAPS }), BOOM, false)).status).toBe('failed');
    // Expired at once, but its running parent may still wait for it: kept, set aside for a minute.
    expect((await e.tick(60_000)).report.retention).toMatchObject({ deleted: 0, kept: 1, errors: 0 });
    expect(await e.query('select backoff_ms from ripresa.retention_deferred where task_id = $1', [child])).toEqual([{ backoff_ms: 60_000 }]);

    // Resumed and completed again with a week's retention, and its parent finishes: nothing keeps it.
    await e.putQueue('kids', { retention_ms: WEEK });
    expect(await e.query('select ripresa_v1.resume($1) as s', [child])).toEqual([{ s: 'resumed' }]);
    expect(await e.complete(await e.claimOne('kids', { caps: CAPS }), 'done')).toBe('ok');
    expect(await e.complete(p, null)).toBe('ok');

    // Its deferral falls due: it hasn't expired, so it isn't deleted, and the deferral is done with.
    await e.advance(61_000);
    expect((await e.tick(60_000)).report.retention).toMatchObject({ deleted: 0, errors: 0 });
    expect(await e.query('select state, expire_at from ripresa_test.tasks where id = $1', [child])).toEqual([
      { state: 'succeeded', expire_at: weekAfter(T0) },
    ]);
    expect(await e.query('select 1 from ripresa.retention_deferred where task_id = $1', [child])).toEqual([]);
  });

  test('a task it set aside, then resumed and finished again with the expire_at that never passes, stays when the clock reaches it', async ({
    db,
    sessions,
  }) => {
    const e = await Engine.open(db);
    await settleFence(e);
    await e.putQueue('q', { retention_ms: 0 });
    const id = await e.enqueue('q', 'job', {});
    expect((await e.fail(await e.claimOne('q', { caps: CAPS }), BOOM, false)).status).toBe('failed');
    // Expired at once, but another session holds its attempt: set aside for a second.
    const holder = await sessions.holding('holder', 'select 1 from ripresa.attempts where task_id = $1 for update', [id]);
    expect((await e.tick(60_000)).report.retention).toMatchObject({ deleted: 0, locked: 1, errors: 0 });
    expect(await e.query('select backoff_ms, recheck_at from ripresa.retention_deferred where task_id = $1', [id])).toEqual([
      { backoff_ms: 0, recheck_at: new Date(e.now.getTime() + 1000) },
    ]);
    await holder.rollback();

    // Resumed and completed a second before max_ts() with a week's retention: its expire_at saturates.
    await e.putQueue('q', { retention_ms: WEEK });
    await e.setNow(EVE);
    expect(await e.query('select ripresa_v1.resume($1) as s', [id])).toEqual([{ s: 'resumed' }]);
    expect(await e.complete(await e.claimOne('q', { caps: CAPS }), 'done')).toBe('ok');
    expect(await e.query('select expire_at from ripresa_test.tasks where id = $1', [id])).toEqual([{ expire_at: new Date(MAX_TS) }]);

    // At max_ts() its deferral is due: the task stays, and the deferral is done with.
    await e.setNow(MAX_TS);
    expect((await e.tick(60_000)).report.retention).toMatchObject({ deleted: 0, errors: 0 });
    expect(await e.query('select state, expire_at from ripresa_test.tasks where id = $1', [id])).toEqual([
      { state: 'succeeded', expire_at: new Date(MAX_TS) },
    ]);
    expect(await e.query('select 1 from ripresa.retention_deferred where task_id = $1', [id])).toEqual([]);
  });

  for (const level of LEVELS) {
    test(`a task resumed and cancelled after a ${level} sweep read it as expired, before its lock, stays until its new expire_at`, async ({
      db,
      sessions,
    }) => {
      const e = await Engine.open(db);
      await settleFence(e);
      await e.putQueue('q', { retention_ms: 0 });
      const id = await e.enqueue('q', 'job', {});
      expect((await e.fail(await e.claimOne('q', { caps: CAPS }), BOOM, false)).status).toBe('failed');

      // The sweep reads it as expired, and stops before its lock; it is resumed and cancelled meanwhile.
      const gate = await sessions.gate('candidate lock');
      await gateSweepLock(db, gate);
      const ticker = await sessionAt(sessions, 'ticker', level);
      await ticker.begin();
      const pending = ticker.start<{ report: Record<string, Record<string, unknown>> }>(TICK_SQL);
      await gate.waitForWaiters(1);
      const admin = await sessionAt(sessions, 'admin', 'read committed');
      await admin.query('select * from ripresa_v1.put_queue($1, $2)', ['q', JSON.stringify({ retention_ms: WEEK })]);
      expect(await admin.query('select ripresa_v1.resume($1) as s', [id])).toEqual([{ s: 'resumed' }]);
      expect(await admin.query('select ripresa_v1.cancel($1) as s', [id])).toEqual([{ s: 'cancelled' }]);
      await gate.open();
      const [tick] = await settle(level, ticker, pending, TICK_SQL, []);

      expect(tick!.report.retention).toMatchObject({ deleted: 0, errors: 0 });
      expect(await e.query('select state, expire_at from ripresa_test.tasks where id = $1', [id])).toEqual([
        { state: 'cancelled', expire_at: weekAfter(T0) },
      ]);
    });

    test(`a task resumed and completed with the expire_at that never passes, after a ${level} sweep at that instant read it as expired, stays`, async ({
      db,
      sessions,
    }) => {
      const e = await Engine.open(db);
      await settleFence(e);
      await e.putQueue('q', { retention_ms: 0 });
      const id = await e.enqueue('q', 'job', {});
      expect((await e.fail(await e.claimOne('q', { caps: CAPS }), BOOM, false)).status).toBe('failed');

      // A sweep at max_ts() reads it as expired, and stops before its lock. Meanwhile, a second before
      // max_ts(), it is resumed and completed with a week's retention: its expire_at saturates.
      const gate = await sessions.gate('candidate lock');
      await gateSweepLock(db, gate);
      const ticker = await sessionAt(sessions, 'ticker', level);
      await ticker.query("select set_config('ripresa.fake_now', $1, false)", [MAX_TS]);
      await ticker.begin();
      const pending = ticker.start<{ report: Record<string, Record<string, unknown>> }>(TICK_SQL);
      await gate.waitForWaiters(1);
      await e.setNow(EVE);
      await e.putQueue('q', { retention_ms: WEEK });
      expect(await e.query('select ripresa_v1.resume($1) as s', [id])).toEqual([{ s: 'resumed' }]);
      expect(await e.complete(await e.claimOne('q', { caps: CAPS }), 'done')).toBe('ok');
      expect(await e.query('select expire_at from ripresa_test.tasks where id = $1', [id])).toEqual([{ expire_at: new Date(MAX_TS) }]);
      await gate.open();
      const [tick] = await settle(level, ticker, pending, TICK_SQL, []);

      expect(tick!.report.retention).toMatchObject({ deleted: 0, errors: 0 });
      expect(await e.query('select state, expire_at from ripresa_test.tasks where id = $1', [id])).toEqual([
        { state: 'succeeded', expire_at: new Date(MAX_TS) },
      ]);
      expect(await e.query('select 1 from ripresa.retention_deferred where task_id = $1', [id])).toEqual([]);
    });
  }
});
