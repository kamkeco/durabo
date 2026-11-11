// Engine review, findings 2, 3, 6 and 7: tick never throws on a corrupt row while selecting work
// or computing next_due_at, never waits on a lock a producer holds, and reports work as due until
// it's done, NULL only when maintenance is idle.

import { expect, test } from '../../fixtures/index.ts';
import { Engine, waitUntilBlocked } from '../engine/helpers.ts';

test.describe('tick faults', () => {
  test('a corrupt running row neither fails the selector nor next_due_at, and healthy leases are still reaped', async ({ db }) => {
    const e = await Engine.open(db);
    const corrupt = await e.enqueue('q', 'job', 'corrupt', { deadlines: { progress_ms: 3_153_600_000_000 } });
    const healthy = await e.enqueue('q', 'job', 'healthy', { priority: -1 });
    const c = await e.claimOne('q', { leaseMs: 60_000 });
    expect(c.task_id).toBe(corrupt);
    await e.claimOne('q', { leaseMs: 1000 });
    // Valid for PostgreSQL, and progress_at + progress_ms overflows timestamptz. The engine's CHECK
    // keeps such a value out, so this test's own database drops it to stand for corrupt storage
    // (a restore, a manual edit with the constraint off).
    await e.query('alter table ripresa.tasks drop constraint tasks_progress_at_in_profile');
    await e.query("update ripresa.tasks set progress_at = '294276-12-31 00:00:00+00' where id = $1", [corrupt]);
    await e.advance(1000);
    const { next_due_at, report } = await e.tick();
    expect(report.running).toMatchObject({ reaped: 1, errors: 0 });
    // A first lost lease retries at once (the recovery backoff, revised OI-14).
    expect((await e.task(healthy)).state).toBe('ready');
    expect(next_due_at).not.toBeNull();
    // The corrupt task's lease runs out too, and it's reaped like any other.
    await e.advance(60_000);
    expect((await e.tick()).report.running).toMatchObject({ reaped: 1, errors: 0, quarantined: 0 });
    expect((await e.task(corrupt)).state).toBe('ready');
  });

  test('a corrupt finished row doesn\'t fail retention or next_due_at', async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {});
    await e.complete(await e.claimOne());
    // Corrupt storage: this test's own database drops the CHECKs that keep such values out. The
    // sweep reads expire_at (E17), and the deletion finished_at too, for the reservation's expiry.
    await e.query('alter table ripresa.tasks drop constraint tasks_finished_at_in_profile, drop constraint tasks_expire_at_in_profile');
    await e.query("update ripresa.tasks set finished_at = '294276-12-31 00:00:00+00', expire_at = '294276-12-31 00:00:00+00' where id = $1", [id]);
    const { report } = await e.tick();
    expect(report.retention).toMatchObject({ errors: 0, deleted: 0 });
  });

  // E17 B3: finished tasks leave by the row-delete cursor (430_tick_retention.sql), which deletes
  // nothing past the settled retention fence: a pass that finds a due row past it publishes the next
  // fence, and the next tick's seal settles it. A transaction holding an xid (a producer holding a
  // reservation) holds the fence's barrier, so that test settles a fence first with a throwaway task.
  test('retention skips a finished task whose reservation a producer holds, without waiting', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('fence', { retention_ms: 0 });
    await e.enqueue('fence', 'job', {});
    await e.complete(await e.claimOne('fence'));
    expect((await e.tick()).report.retention).toMatchObject({ fence_published: true, deleted: 0 });
    expect((await e.tick()).report.retention).toMatchObject({ deleted: 1 });
    await e.putQueue('q', { retention_ms: 0 });
    const id = await e.enqueue('q', 'job', {}, { idempotency_key: 'k' });
    await e.complete(await e.claimOne());
    // A producer enqueues the same key and stays in its transaction: it holds the reservation.
    const producer = await Engine.open(db);
    await producer.query('begin');
    expect(await producer.enqueue('q', 'job', {}, { idempotency_key: 'k' })).toBe(id);
    await e.query("set statement_timeout = '5s'");
    const blocked = await e.tick();
    expect(blocked.report.retention).toMatchObject({ deleted: 0, reservation_locked: 1, locked: 1, errors: 0 });
    expect((blocked.report as Record<string, unknown>).skipped).toEqual([]);
    // Skipped and rescheduled: tried again a second later.
    expect(blocked.next_due_at?.getTime()).toBe(e.now.getTime() + 1000);
    await producer.query('commit');
    await e.advance(1000);
    expect((await e.tick()).report.retention).toMatchObject({ deleted: 1 });
  });

  test('expired reservations are cleaned up without waiting on one a producer holds', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { retention_ms: 1000 });
    await e.enqueue('q', 'job', {}, { idempotency_key: 'a' });
    await e.enqueue('q', 'job', {}, { idempotency_key: 'b' });
    for (const c of await e.claim('q', { limit: 2 })) await e.complete(c);
    await e.advance(1000);
    // Retention deletes both tasks, once its fence is published and settled; their reservations
    // live one more retention period.
    expect((await e.tick()).report.retention).toMatchObject({ fence_published: true, deleted: 0 });
    expect((await e.tick()).report.retention).toMatchObject({ deleted: 2 });
    const next = await e.tick();
    expect(next.next_due_at?.getTime()).toBe(e.now.getTime() + 1000);
    await e.advance(1000);
    const holder = await db.session();
    await holder.query('begin');
    await holder.query("select 1 from ripresa.idempotency_keys where key = 'a' for update");
    await e.query("set statement_timeout = '5s'");
    expect((await e.tick()).report.retention).toMatchObject({ keys_expired: 1 });
    await holder.query('commit');
    expect((await e.tick()).report.retention).toMatchObject({ keys_expired: 1 });
    expect((await e.tick()).next_due_at).toBeNull();
  });

  test('next_due_at counts retention, and a full batch left over is due now', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { retention_ms: 1000 });
    await e.query(`select ripresa_v1.enqueue_many(jsonb_agg(jsonb_build_object('queue', 'q', 'task', 'job', 'payload', i)))
                   from generate_series(1, 501) as i`);
    for (const c of await e.claim('q', { limit: 1000 })) await e.complete(c);
    expect((await e.tick()).next_due_at?.getTime()).toBe(e.now.getTime() + 1000);
    await e.advance(1000);
    expect((await e.tick(60_000)).report.retention).toMatchObject({ fence_published: true, deleted: 0 });
    // Batches of 50 in one pass, whatever the machine's speed: the budget is no limit.
    const { report } = await e.tick(60_000);
    expect(report.retention).toMatchObject({ deleted: 501, more: false });
  });

  // Engine review, finding 2; hot-path review, F7: retention's cleanup of an expired reservation
  // raced an enqueue waiting for that key, leaving two tasks and no reservation. The engine core's
  // reservation loop (110_enqueue.sql) fixes it; this is the original reproduction.
  test('an enqueue that waits for a reservation its holder lets expire and deletes still ends with one task holding the key', async ({
    db,
  }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { retention_ms: 1000 });
    await e.enqueue('q', 'job', {}, { idempotency_key: 'k' });
    await e.complete(await e.claimOne());
    await e.advance(1000);
    expect((await e.tick()).report.retention).toMatchObject({ fence_published: true, deleted: 0 });
    expect((await e.tick()).report.retention).toMatchObject({ deleted: 1 });
    await e.advance(1000);
    // The holder locks the expired reservation; an enqueue of the key waits for it; the holder's
    // own tick deletes the reservation, then commits.
    const holder = await Engine.open(db, e.now.toISOString());
    await holder.query('begin');
    await holder.query("select 1 from ripresa.idempotency_keys where queue = 'q' and key = 'k' for update");
    const pid = await e.pid();
    const pending = e.enqueue('q', 'job', {}, { idempotency_key: 'k' });
    await waitUntilBlocked(db, pid);
    expect((await holder.tick()).report.retention).toMatchObject({ keys_expired: 1 });
    await holder.query('commit');
    const first = await pending;
    expect(await e.enqueue('q', 'job', {}, { idempotency_key: 'k' })).toBe(first);
    expect(await e.query("select id from ripresa.tasks where queue = 'q'")).toEqual([{ id: first }]);
    expect(await e.query("select task_id from ripresa.idempotency_keys where queue = 'q'")).toEqual([{ task_id: first }]);
  });
});
