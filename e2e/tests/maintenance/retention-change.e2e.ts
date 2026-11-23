// A final transition fixes expire_at from its queue's retention in force (contract section 8,
// Retention; invariant I9; the tick audit's B1 at READ COMMITTED, the coordinator's decision of
// 2026-11-23 above it): a put_queue that commits before a call starts applies to it, on every path
// that makes a task final, whatever the caller's isolation level; under REPEATABLE READ or
// SERIALIZABLE a call whose snapshot predates the change raises 40001 instead of using the old one.

import { expect, test } from '../../fixtures/index.ts';
import type { Session, Sessions } from '../../fixtures/index.ts';
import { BOOM, Engine, sqlError } from '../engine/helpers.ts';
import { spawn, waitTasks } from '../waits/helpers.ts';

const CAPS = [
  { task: 'parent', version: 1 },
  { task: 'child', version: 1 },
  { task: 'job', version: 1 },
];
const COMPLETE_SQL = 'select ripresa_v1.complete($1, $2, $3, $4) as s';
const TICK_SQL = 'select * from ripresa_v1.tick(null, 60000)';
const OLD = 10_000;
const NEW = 100_000;

/** expire_at - finished_at of a task, in milliseconds, and its state. */
async function retentionOf(e: Engine, id: string) {
  return e.one<{ state: string; ms: number }>(
    'select state, (extract(epoch from expire_at - finished_at) * 1000)::int as ms from ripresa_test.tasks where id = $1',
    [id],
  );
}

/** A REPEATABLE READ session on e's clock: each statement its own transaction, unless it begins one. */
async function caller(sessions: Sessions, e: Engine): Promise<Session> {
  const s = await sessions.open('caller');
  await s.query("select set_config('ripresa.fake_now', $1, false), set_config('default_transaction_isolation', 'repeatable read', false)", [
    e.now.toISOString(),
  ]);
  return s;
}

/** Raises q's retention, committed, before the call under test starts. */
const raise = (e: Engine) => e.putQueue('q', { retention_ms: NEW });

test.describe("a final transition takes its queue's retention as its call sees it", () => {
  test('complete, and a call whose snapshot predates the change raises 40001, its retry taking the new retention', async ({ db, sessions }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { retention_ms: OLD });
    const [a, b] = [await e.enqueue('q', 'job', {}), await e.enqueue('q', 'job', {})];
    const leases = await e.claim('q', { caps: CAPS, limit: 2 });
    const lease = (id: string) => leases.find((l) => l.task_id === id)!;
    const c = await caller(sessions, e);
    // A transaction whose snapshot was taken before the change commits: 40001, nothing changed.
    await c.begin();
    await c.query('select 1');
    await raise(e);
    expect((await sqlError(c.query(COMPLETE_SQL, [a, lease(a).epoch, lease(a).lease_token, '1'])))?.code).toBe('40001');
    await c.rollback();
    expect((await e.one<{ state: string }>('select state from ripresa_test.tasks where id = $1', [a])).state).toBe('running');
    // The retry, and the next call, see it.
    expect(await c.query(COMPLETE_SQL, [a, lease(a).epoch, lease(a).lease_token, '1'])).toEqual([{ s: 'ok' }]);
    expect(await retentionOf(e, a)).toEqual({ state: 'succeeded', ms: NEW });
    expect(await c.query(COMPLETE_SQL, [b, lease(b).epoch, lease(b).lease_token, '1'])).toEqual([{ s: 'ok' }]);
    expect(await retentionOf(e, b)).toEqual({ state: 'succeeded', ms: NEW });
  });

  test('fail', async ({ db, sessions }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { retention_ms: OLD });
    const id = await e.enqueue('q', 'job', {});
    const l = await e.claimOne('q', { caps: CAPS });
    const c = await caller(sessions, e);
    await raise(e);
    expect(await c.query('select status from ripresa_v1.fail($1, $2, $3, $4, false)', [id, l.epoch, l.lease_token, JSON.stringify(BOOM)])).toEqual([
      { status: 'failed' },
    ]);
    expect(await retentionOf(e, id)).toEqual({ state: 'failed', ms: NEW });
  });

  test("claim's deadline failure", async ({ db, sessions }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { retention_ms: OLD });
    const id = await e.enqueue('q', 'job', {}, { deadlines: { total_ms: 1_000 } });
    await e.advance(2_000);
    const c = await caller(sessions, e);
    await raise(e);
    await c.query("select * from ripresa_v1.claim('00000000-0000-4000-8000-00000000000a', 'q', $1, 10, 10000)", [JSON.stringify(CAPS)]);
    expect(await retentionOf(e, id)).toEqual({ state: 'failed', ms: NEW });
  });

  test('the deadlines, running and cascade jobs, the last cancelling a child a timed-out wait abandoned', async ({ db, sessions }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { retention_ms: OLD });
    // A running task whose lease and total deadline run out (a lost lease alone retries, revised
    // OI-14), a ready one past its total deadline.
    const lost = await e.enqueue('q', 'job', {}, { max_attempts: 1, deadlines: { total_ms: 1_000 } });
    expect((await e.claimOne('q', { caps: CAPS, leaseMs: 1_000 })).task_id).toBe(lost);
    const late = await e.enqueue('q', 'job', {}, { deadlines: { total_ms: 1_000 } });
    await e.enqueue('p', 'parent', {});
    const p = await e.claimOne('p', { caps: CAPS, leaseMs: 60_000 });
    const child = (await spawn(e, p, 0, 'spawn', 'child', {}, { queue: 'q' })).child_id as string;
    expect((await waitTasks(e, p, 1, 'kid', [child], 'all', 1_000)).status).toBe('waiting');
    await e.advance(2_000);
    const c = await caller(sessions, e);
    await raise(e);
    for (let i = 0; i < 3 && (await retentionOf(e, child)).state !== 'cancelled'; i++) await c.query(TICK_SQL);
    expect([await retentionOf(e, late), await retentionOf(e, lost), await retentionOf(e, child)]).toEqual([
      { state: 'failed', ms: NEW },
      { state: 'failed', ms: NEW },
      { state: 'cancelled', ms: NEW },
    ]);
  });
});
