// Retention fixed when a task finishes (E17, for 0.1; the coordinator's decisions 9 and 12, design:
// upgrades-and-history.md section C): every final transition stores expire_at = finished_at + its
// queue's retention_ms at that moment, in the statement that sets finished_at, and whatever takes a
// task out of its final state clears it. The invariant catalog's I9 checks every test's database at
// teardown. Contract: section 8, Retention.

import { expect, test } from '../../fixtures/index.ts';
import { BOOM, Engine, T0 } from '../engine/helpers.ts';
import type { Claimed } from '../engine/helpers.ts';
import { spawn } from '../waits/helpers.ts';

const HOUR = 3_600_000;
const at = (ms: number): number => Date.parse(T0) + ms;

/** A task's state, and its expire_at less its finished_at in ms (null when either is null). */
async function expiry(e: Engine, id: string): Promise<{ state: string; retained: number | null; expires: number | null }> {
  const r = await e.one<{ state: string; retained: string | null; expires: Date | null }>(
    `select state, (extract(epoch from expire_at - finished_at) * 1000)::bigint as retained, expire_at as expires
       from ripresa.tasks where id = $1`,
    [id],
  );
  return { state: r.state, retained: r.retained === null ? null : Number(r.retained), expires: r.expires?.getTime() ?? null };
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

    // complete, fail and the worker's acknowledgement of a cancellation (leave_running).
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
    // tick's deadlines job (420), the reaper (410: a lost lease with no attempt left) and an
    // enforced cancellation (410).
    id = await e.enqueue('q', 'job', 'deadlines', { delay_ms: 60_000, deadlines: { total_ms: 1000 } });
    await e.advance(2000);
    ms = await retention();
    expect((await e.tick()).report.deadlines).toMatchObject({ failed: 1 });
    await check('deadlines', id, 'failed', ms);
    id = await e.enqueue('q', 'job', 'reaped', { max_attempts: 1 });
    await claim('q', 1000);
    await e.advance(2000);
    ms = await retention();
    expect((await e.tick()).report.running).toMatchObject({ reaped: 1 });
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
    expect((await e.tick()).report.retention).toMatchObject({ deleted: 0 });
    await e.putQueue('q', { retention_ms: 60_000 });
    await e.complete(await e.claimOne());
    expect(await expiry(e, id)).toEqual({ state: 'succeeded', retained: 60_000, expires: at(2 * HOUR + 60_000) });
    await e.advance(60_000);
    expect((await e.tick()).report.retention).toMatchObject({ deleted: 1 });
  });
});
