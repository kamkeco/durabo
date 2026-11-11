// Retention fixed when a task finishes (E17, for 0.1; the coordinator's decisions 9 and 12, design:
// upgrades-and-history.md section C): every final transition stores expire_at = finished_at + its
// queue's retention_ms at that moment, in the statement that sets finished_at; whatever takes a task
// out of its final state clears it; retention deletes a task once its expire_at has passed, E06's
// keep rule and the delete guard allowing, through tasks_expire; and a deleted task's idempotency
// reservation runs out that same retention after the deletion, stored then. An expire_at saturated
// at the value profile's last instant never passes. The invariant catalog's I9 checks every test's
// database at teardown. Contract: section 8, Retention.

import { expect, test } from '../../fixtures/index.ts';
import { callBuffers, growBacklog, lit, planProblems, statementPlans, T0 as CLAIMS_T0 } from '../claims/helpers.ts';
import { BOOM, Engine, T0 } from '../engine/helpers.ts';
import type { Claimed } from '../engine/helpers.ts';
import { spawn } from '../waits/helpers.ts';

const HOUR = 3_600_000;
const at = (ms: number): number => Date.parse(T0) + ms;

/** A task's state, and its expire_at less its finished_at in ms (null when either is null). */
async function expiry(e: Engine, id: string): Promise<{ state: string; retained: number | null; expires: number | null }> {
  const r = await e.one<{ state: string; retained: string | null; expires: Date | null }>(
    `select state, (extract(epoch from expire_at - finished_at) * 1000)::bigint as retained, expire_at as expires
       from ripresa_test.tasks where id = $1`,
    [id],
  );
  return { state: r.state, retained: r.retained === null ? null : Number(r.retained), expires: r.expires?.getTime() ?? null };
}

const left = async (e: Engine, id: string): Promise<boolean> => (await e.query('select 1 from ripresa_test.tasks where id = $1', [id])).length > 0;

/**
 * A tick's retention report, after the tick that publishes the retention fence when that one does
 * (E17, 430: the row-delete cursor deletes nothing past the settled fence, and the next tick's seal
 * settles the published one).
 */
async function retentionTick(e: Engine): Promise<Record<string, unknown>> {
  const first = (await e.tick()).report.retention as Record<string, unknown>;
  if (first.fence_published !== true) return first;
  expect(first).toMatchObject({ deleted: 0 });
  return (await e.tick()).report.retention as Record<string, unknown>;
}

test.describe('retention fixed when a task finishes (E17)', () => {
  test('every final transition stores expire_at, its queue\'s retention at that moment past finished_at, and a transition that isn\'t final stores none', async ({ db }) => {
    const e = await Engine.open(db);
    // Each path runs under a retention of its own, set just before it, so each task shows its queue's
    // retention at its own final transition.
    let n = 0;
    const retention = async (queue = 'q'): Promise<number> => {
      n += 1;
      const ms = n * 60_000 + 7;
      await e.putQueue(queue, { retention_ms: ms });
      return ms;
    };
    const claim = async (queue = 'q', leaseMs = 10_000): Promise<Claimed> => e.claimOne(queue, { leaseMs });
    const seen: Record<string, unknown> = {};
    const want: Record<string, unknown> = {};
    const check = async (path: string, id: string, state: string, ms: number | null) => {
      const { state: now, retained } = await expiry(e, id);
      seen[path] = { state: now, retained };
      want[path] = { state, retained: ms };
    };
    await e.putQueue('q', {});

    // complete, fail and the worker's acknowledgement of a cancellation (end_running).
    let id = await e.enqueue('q', 'job', 'complete');
    let l = await claim();
    let ms = await retention();
    await e.complete(l);
    await check('complete', id, 'succeeded', ms);
    id = await e.enqueue('q', 'job', 'fail');
    l = await claim();
    ms = await retention();
    await e.fail(l, BOOM, false);
    await check('fail', id, 'failed', ms);
    id = await e.enqueue('q', 'job', 'acknowledged', { max_attempts: 1 });
    l = await claim();
    await e.cancel(id);
    ms = await retention();
    expect(await e.acknowledgeCancel(l)).toBe('cancelled');
    await check('acknowledge_cancel', id, 'cancelled', ms);
    // An administrator's cancel of a task that isn't running.
    id = await e.enqueue('q', 'job', 'cancel');
    ms = await retention();
    expect(await e.cancel(id)).toBe('cancelled');
    await check('cancel', id, 'cancelled', ms);
    // A claim that meets a task past its start deadline fails it (200_claim.sql).
    id = await e.enqueue('q', 'job', 'claim deadline', { deadlines: { start_ms: 1000 } });
    await e.advance(2000);
    ms = await retention();
    expect(await e.claim('q')).toEqual([]);
    await check('claim past a deadline', id, 'failed', ms);
    // tick's deadlines job (420), the reaper (410: a lost lease past the total deadline; a lost lease
    // alone retries, revised OI-14) and an enforced cancellation (410).
    id = await e.enqueue('q', 'job', 'deadlines', { delay_ms: 60_000, deadlines: { total_ms: 1000 } });
    await e.advance(2000);
    ms = await retention();
    expect((await e.tick()).report.deadlines).toMatchObject({ failed: 1 });
    await check('deadlines', id, 'failed', ms);
    id = await e.enqueue('q', 'job', 'reaped', { max_attempts: 1, deadlines: { total_ms: 1000 } });
    await claim('q', 1000);
    await e.advance(2000);
    ms = await retention();
    expect((await e.tick()).report.running).toMatchObject({ deadline_total: 1 });
    await check('reaper', id, 'failed', ms);
    // The cancellation is due a lease after the request; a renewal keeps the lease live past it.
    id = await e.enqueue('q', 'job', 'enforced');
    l = await claim('q', 2000);
    expect(await e.cancel(id)).toBe('cancel_requested');
    await e.advance(1000);
    await e.renew([l], 5000);
    await e.advance(1500);
    ms = await retention();
    expect((await e.tick()).report.running).toMatchObject({ cancelled: 1 });
    await check('enforced cancel', id, 'cancelled', ms);
    // The cascade (530): a parent finishes, and tick cancels its open child, on the child's queue.
    await e.putQueue('kids', {});
    const parent = await e.enqueue('q', 'job', 'parent');
    l = await claim();
    const child = (await spawn(e, l, 0, 'kid', 'job', {}, { queue: 'kids' })).child_id!;
    await e.complete(l);
    ms = await retention('kids');
    expect((await e.tick()).report.cascade).toMatchObject({ cancelled: 1 });
    await check('cascade', child, 'cancelled', ms);
    expect((await expiry(e, parent)).state).toBe('succeeded');

    // Transitions that aren't final store none: a retry, a sleep, a quarantine, a release.
    id = await e.enqueue('q', 'job', 'retry', { max_attempts: 2 });
    l = await claim();
    expect((await e.fail(l, BOOM, true)).status).toBe('retry_scheduled');
    await check('retry', id, (await expiry(e, id)).state, null);
    id = await e.enqueue('q', 'job', 'sleep');
    l = await claim();
    expect((await e.sleep(l, 0, 'nap', { delayMs: 60_000 })).status).toBe('suspended');
    await check('sleep', id, 'scheduled', null);
    id = await e.enqueue('q', 'job', 'quarantine');
    l = await claim();
    await e.quarantine(l);
    await check('quarantine', id, 'quarantined', null);
    expect(seen).toEqual(want);
  });

  test('a queue\'s retention lowered after a task finished doesn\'t delete it early, and raised doesn\'t keep it longer', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { retention_ms: HOUR });
    const early = await e.enqueue('q', 'job', 'early');
    await e.complete(await e.claimOne());
    expect(await expiry(e, early)).toEqual({ state: 'succeeded', retained: HOUR, expires: at(HOUR) });

    // Lowered to a minute: the task finished before keeps its hour; one finishing now gets a minute.
    await e.putQueue('q', { retention_ms: 60_000 });
    await e.advance(120_000);
    expect(await retentionTick(e)).toMatchObject({ deleted: 0 });
    expect(await left(e, early)).toBe(true);
    const late = await e.enqueue('q', 'job', 'late');
    await e.complete(await e.claimOne());
    expect(await expiry(e, late)).toEqual({ state: 'succeeded', retained: 60_000, expires: at(180_000) });
    await e.advance(60_000);
    expect(await retentionTick(e)).toMatchObject({ deleted: 1 });
    expect([await left(e, early), await left(e, late)]).toEqual([true, false]);

    // Raised to a day: the early task still goes at its hour.
    await e.putQueue('q', { retention_ms: 24 * HOUR });
    await e.setNow(new Date(at(HOUR) - 1));
    expect(await retentionTick(e)).toMatchObject({ deleted: 0 });
    await e.setNow(new Date(at(HOUR)));
    expect(await retentionTick(e)).toMatchObject({ deleted: 1 });
    expect(await left(e, early)).toBe(false);
  });

  test('resume clears expire_at, and the next finish sets it again from the queue\'s retention then', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { retention_ms: HOUR });
    const id = await e.enqueue('q', 'job', {});
    await e.fail(await e.claimOne(), BOOM, false);
    expect(await expiry(e, id)).toEqual({ state: 'failed', retained: HOUR, expires: at(HOUR) });
    await e.advance(1000);
    expect((await e.one<{ s: string }>('select ripresa_v1.resume($1) as s', [id])).s).toBe('resumed');
    expect(await expiry(e, id)).toEqual({ state: 'ready', retained: null, expires: null });
    // Past its old expire_at, a task that isn't final stays.
    await e.setNow(new Date(at(2 * HOUR)));
    expect(await retentionTick(e)).toMatchObject({ deleted: 0 });
    await e.putQueue('q', { retention_ms: 60_000 });
    await e.complete(await e.claimOne());
    expect(await expiry(e, id)).toEqual({ state: 'succeeded', retained: 60_000, expires: at(2 * HOUR + 60_000) });
    await e.advance(60_000);
    expect(await retentionTick(e)).toMatchObject({ deleted: 1 });
  });

  test('E06\'s keep rule holds a parent past its expire_at until its child is gone, and the delete guard holds it against any delete', async ({ db }) => {
    const e = await Engine.open(db);
    // The parent's queue keeps a minute, the child's an hour.
    await e.putQueue('q', { retention_ms: 60_000 });
    await e.putQueue('kids', { retention_ms: HOUR });
    const parent = await e.enqueue('q', 'job', 'parent');
    const l = await e.claimOne();
    const child = (await spawn(e, l, 0, 'kid', 'job', {}, { queue: 'kids' })).child_id!;
    await e.complete(l);
    await e.tick(); // the cascade cancels the child
    expect([(await expiry(e, parent)).expires, (await expiry(e, child)).expires]).toEqual([at(60_000), at(HOUR)]);
    // Past the parent's expire_at: kept, since it has a child; and no delete gets past the guard.
    await e.setNow(new Date(at(120_000)));
    expect(await retentionTick(e)).toMatchObject({ deleted: 0, kept: 1 });
    await e.query('delete from ripresa.finished_overflow where id = $1', [parent]);
    expect(await left(e, parent)).toBe(true);
    // The child goes at its hour, and the parent after it.
    await e.setNow(new Date(at(HOUR)));
    let deleted = 0;
    for (let i = 0; i < 10 && (await left(e, parent)); i++) {
      deleted += Number((await e.tick()).report.retention?.deleted ?? 0);
      await e.advance(HOUR);
    }
    expect([await left(e, child), await left(e, parent), deleted]).toEqual([false, false, 2]);
  });

  test('a reservation\'s expiry is fixed when its task is deleted: the retention fixed into the task, past the deletion, whatever the queue says later', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { retention_ms: HOUR });
    const reservation = async (key: string) =>
      (await e.query<{ task_id: string; expires_at: Date | null }>("select task_id, expires_at from ripresa.idempotency_keys where queue = 'q' and key = $1", [key]))[0];
    // a finishes at once, b half an hour later: their expire_at are at an hour and an hour and a half.
    const a = await e.enqueue('q', 'job', 'a', { idempotency_key: 'a' });
    await e.complete(await e.claimOne());
    await e.advance(HOUR / 2);
    const b = await e.enqueue('q', 'job', 'b', { idempotency_key: 'b' });
    await e.complete(await e.claimOne());
    expect([await reservation('a'), await reservation('b')]).toEqual([{ task_id: a, expires_at: null }, { task_id: b, expires_at: null }]);
    // Raised after they finished: neither the tasks nor their reservations move.
    await e.putQueue('q', { retention_ms: 10 * HOUR });
    // a goes on time, at its hour: its key runs out an hour later, not ten.
    await e.setNow(new Date(at(HOUR)));
    expect(await retentionTick(e)).toMatchObject({ deleted: 1 });
    expect(await reservation('a')).toEqual({ task_id: a, expires_at: new Date(at(2 * HOUR)) });
    // b goes half an hour late, at two hours, when a's key runs out: b's key runs out an hour
    // after b went, a whole retention period, not an hour after its expire_at.
    // (E17: b lies past the fence settled at an hour, so this tick publishes the next fence while
    // a's key runs out, and the next deletes b, at the same instant.)
    await e.setNow(new Date(at(2 * HOUR)));
    expect((await e.tick()).report.retention).toMatchObject({ fence_published: true, deleted: 0, keys_expired: 1 });
    expect((await e.tick()).report.retention).toMatchObject({ deleted: 1, keys_expired: 0 });
    expect([await reservation('a'), await reservation('b')]).toEqual([undefined, { task_id: b, expires_at: new Date(at(3 * HOUR)) }]);
    // Lowered afterwards: the reservation doesn't move, and the key still answers with the task.
    await e.putQueue('q', { retention_ms: 1000 });
    await e.setNow(new Date(at(3 * HOUR) - 1));
    expect((await e.tick()).report.retention).toMatchObject({ keys_expired: 0 });
    const again = await e.one<{ task_id: string; created: boolean }>(`select * from ripresa_v1.enqueue('q', 'job', '{}', '{"idempotency_key": "b"}')`);
    expect(again).toEqual({ task_id: b, created: false });
    await e.setNow(new Date(at(3 * HOUR)));
    expect((await e.tick()).report.retention).toMatchObject({ keys_expired: 1 });
    expect(await reservation('b')).toBeUndefined();
  });

  test('a retention that runs past the value profile saturates expire_at at its last instant, which never passes: the task stays, and is never due', async ({ db }) => {
    const e = await Engine.open(db);
    const LAST = '9999-12-31T00:00:00.000Z';
    await e.putQueue('q', { retention_ms: HOUR });
    await e.setNow(new Date('9999-12-30T23:30:00Z'));
    const kept = await e.enqueue('q', 'job', 'kept');
    await e.complete(await e.claimOne());
    expect(await expiry(e, kept)).toEqual({ state: 'succeeded', retained: HOUR / 2, expires: Date.parse(LAST) });
    // One whose retention ends inside the profile goes then, beside it.
    await e.putQueue('q', { retention_ms: 60_000 });
    const gone = await e.enqueue('q', 'job', 'gone');
    await e.complete(await e.claimOne());
    await e.setNow(new Date(LAST));
    expect(await retentionTick(e)).toMatchObject({ deleted: 1, errors: 0 });
    expect([await left(e, kept), await left(e, gone)]).toEqual([true, false]);
    const again = await e.tick();
    expect(again.report.retention).toMatchObject({ deleted: 0, errors: 0, next_due_at: null });
    expect(await e.query("select job from ripresa_v1.maintenance_lag() where job = 'retention'")).toEqual([]);
  });

  test('the retention job\'s plans and costs: through tasks_expire, every queue at once, an idle pass costs the same over 10,000 finished tasks as over 100, and a pass deletes what expired in expiry order', { timeout: 120_000 }, async ({
    db,
    invariants,
  }) => {
    invariants.optOut('grows its finished tasks with generate_series inserts, without the attempts the engine would write', ['I5']);
    const s = await db.session();
    await s.query(`set ripresa.fake_now = ${lit(CLAIMS_T0)}`);
    // Ten queues of 1 to 10 days' retention; finished tasks spread over them.
    for (let q = 1; q <= 10; q++) await s.query("select ripresa_v1.put_queue($1, jsonb_build_object('retention_ms', $2::bigint))", [`r${q}`, q * 86_400_000]);
    const grow = async (series: number, n: number) => {
      for (let q = 1; q <= 10; q++) {
        await growBacklog(s, { queue: `r${q}`, series: series * 16 + q, state: 'succeeded', version: 1, runAt: `${lit(CLAIMS_T0)}::timestamptz - interval '2 hours'` }, 0, n / 10);
      }
      await s.query('vacuum analyze ripresa.tasks, ripresa.finished_overflow, ripresa.retention_due');
    };
    const retentionPass = 'select ripresa.tick_retention(ripresa.now(), clock_timestamp() + interval \'100 milliseconds\', 4)';
    for (const setting of ['jit = off', 'enable_seqscan = off', 'enable_bitmapscan = off', 'enable_sort = off']) await s.query(`set ${setting}`);
    const idle = async () => {
      for (let i = 0; i < 4; i++) await s.query(retentionPass);
      return callBuffers(s, retentionPass);
    };
    await grow(1, 100);
    const few = await idle();
    await grow(2, 10_000);
    const many = await idle();
    expect(many - few).toBeLessThanOrEqual(3);
    // A day and an hour later, queue r1's tasks have expired (finished an hour before T0, a day's
    // retention). E17: they are in the overflow table with their due entries (growBacklog), so the
    // row-delete cursor deletes them: the first tick publishes the retention fence, and the next,
    // whose seal settles it, deletes them in expiry order through index probes.
    await s.query(`set ripresa.fake_now = ${lit(new Date(Date.parse(CLAIMS_T0) + 86_400_000).toISOString())}`);
    const report = async () => (await s.query<{ report: Record<string, Record<string, unknown>> }>('select report from ripresa_v1.tick(null, 60000)')).rows[0]!.report;
    expect((await report()).retention).toMatchObject({ fence_published: true, deleted: 0 });
    const plans = await statementPlans(s, 'select * from ripresa_v1.tick(null, 60000)');
    expect(planProblems(plans)).toEqual([]);
    expect(plans.some((p) => p.query.replace(/\s+/g, ' ').includes('and d.expire_at <= v_limit'))).toBe(true);
    expect((await report()).retention).toMatchObject({ deleted: 1010, errors: 0 });
    expect(await s.query("select queue, count(*)::int as n from ripresa_test.tasks where queue in ('r1', 'r2') group by queue order by queue").then((r) => r.rows)).toEqual([{ queue: 'r2', n: 1010 }]);
  });
});
