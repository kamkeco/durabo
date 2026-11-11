// The fence clock (contract sections 1 and 3), on the database's real clock: a lease-owned call
// decides with the time it got the task's row lock, not the time its statement started. A call
// that waited for the row while its lease expired finds the lease lost, although no tick reaped it,
// and a call that waited computes and records its times from when it got the lock.

import { expect, test } from '../../fixtures/index.ts';
import { Engine, LEASE_OWNED, type Lease, lost, pause, snapshot, waitUntilBlocked, waitUntilLeaseExpired } from './helpers.ts';

test.describe('fence clock', () => {
  for (const [name, call] of LEASE_OWNED) {
    // renew never waits for the row (E03; fencing.e2e.ts, "renew never waits ...").
    if (name === 'renew') continue;
    test(`${name} that waited for the row while its lease expired changes nothing, before any tick`, async ({ db }) => {
      const e = await Engine.openRealClock(db);
      const holder = await Engine.openRealClock(db);
      await e.putQueue('q', { default_retry: { kind: 'fixed', delay_ms: 0 } });
      const id = await e.enqueue('q', 'job', {});
      const a = await e.claimOne('q', { leaseMs: 60_000 });
      const pidA = await e.pid();

      // While A's lease is live, another session holds the task row, and A's call waits for it.
      await holder.query('begin');
      await holder.query('select 1 from ripresa.tasks where id = $1 for update', [id]);
      const pending = call(e, a);
      await waitUntilBlocked(db, pidA);
      // The lease now runs out 200 ms after A's call started waiting, so A's statement began while
      // it was live however slowly this runs. The database clock passes it; nothing reaps it.
      await holder.query("update ripresa.leases set expires_at = clock_timestamp() + interval '200 milliseconds' where task_id = $1", [
        id,
      ]);
      const before = await snapshot(holder, id);
      await waitUntilLeaseExpired(holder, id);
      await holder.query('commit');

      expect(await pending).toBe(lost(name));
      expect(await snapshot(holder, id)).toEqual(before);
      // The lease was never revived: the first tick reaps it.
      expect((await holder.tick()).report.running).toMatchObject({ reaped: 1 });
    });
  }

  test('a call that waited for the row computes and records its times from when it got the lock', async ({ db }) => {
    const e = await Engine.openRealClock(db);
    const holder = await Engine.openRealClock(db);
    const pidE = await e.pid();

    /** Runs `call` while the holder keeps the task row for 300 ms; returns its result and when the holder let go. */
    const stalled = async <T>(id: string, call: () => Promise<T>) => {
      await holder.query('begin');
      await holder.query('select 1 from ripresa.tasks where id = $1 for update', [id]);
      const pending = call();
      await waitUntilBlocked(db, pidE);
      await pause(300);
      const { at } = await holder.one<{ at: Date }>('select clock_timestamp() as at');
      await holder.query('commit');
      return { result: await pending, released: at.getTime() };
    };
    // Each case on a queue of its own, so a task a case leaves ready isn't claimed by the next.
    let queues = 0;
    const claimed = async (options: Record<string, unknown> = {}): Promise<Lease & { id: string }> => {
      const queue = `q${++queues}`;
      const id = await e.enqueue(queue, 'job', {}, { retry: { kind: 'fixed', delay_ms: 5000 }, ...options });
      const c = await e.claimOne(queue, { leaseMs: 60_000 });
      expect(c.task_id).toBe(id);
      return { ...c, id };
    };
    const times = (id: string) =>
      e.one<{ ended_at: Date | null; finished_at: Date | null; progress_at: Date | null; created_at: Date | null }>(
        `select (select max(a.ended_at) from ripresa_test.attempts as a where a.task_id = $1) as ended_at,
                t.finished_at, t.progress_at,
                (select max(c.created_at) from ripresa_test.checkpoints as c where c.task_id = $1) as created_at
         from ripresa_test.tasks as t where t.id = $1`,
        [id],
      );

    // renew doesn't wait for the row (E03): it answers busy and changes nothing.
    let l = await claimed();
    await holder.query('begin');
    await holder.query('select 1 from ripresa.tasks where id = $1 for update', [l.id]);
    expect((await e.renew([l], 10_000)).map((r) => [r.status, r.lease_expires_at])).toEqual([['busy', null]]);
    await holder.query('commit');

    // fail: retry_at, and the attempt's end.
    l = await claimed();
    const failed = await stalled(l.id, () => e.fail(l));
    expect(failed.result.status).toBe('retry_scheduled');
    expect(failed.result.retry_at?.getTime()).toBeGreaterThanOrEqual(failed.released + 5000);
    expect((await times(l.id)).ended_at?.getTime()).toBeGreaterThanOrEqual(failed.released);
    expect((await e.task(l.id)).run_at).toEqual(failed.result.retry_at);

    // sleep: wake_at from a delay, the checkpoint and the attempt's end.
    l = await claimed();
    const slept = await stalled(l.id, () => e.sleep(l, 0, 'nap', { delayMs: 5000 }));
    expect(slept.result.status).toBe('suspended');
    expect(slept.result.wake_at?.getTime()).toBeGreaterThanOrEqual(slept.released + 5000);
    let at = await times(l.id);
    expect(at.created_at?.getTime()).toBeGreaterThanOrEqual(slept.released);
    expect(at.ended_at?.getTime()).toBeGreaterThanOrEqual(slept.released);

    // put_checkpoint: the checkpoint's time and the progress it records.
    l = await claimed({ deadlines: { progress_ms: 60_000 } });
    const put = await stalled(l.id, () => e.putCheckpoint(l, 0, 'step', 's', { ok: 1 }));
    expect(put.result.status).toBe('stored');
    at = await times(l.id);
    expect(at.created_at?.getTime()).toBeGreaterThanOrEqual(put.released);
    expect(at.progress_at?.getTime()).toBeGreaterThanOrEqual(put.released);

    // complete, release, acknowledge_cancel and quarantine: the attempt's end and the task's finish.
    const ending: [string, (lease: Lease) => Promise<string>, string, boolean][] = [
      ['complete', (lease) => e.complete(lease, 'done'), 'ok', true],
      ['release', (lease) => e.release(lease), 'ok', false],
      ['acknowledge_cancel', (lease) => e.acknowledgeCancel(lease), 'cancelled', true],
      ['quarantine', (lease) => e.quarantine(lease), 'quarantined', false],
    ];
    for (const [name, call, status, finishes] of ending) {
      l = await claimed();
      const ended = await stalled(l.id, () => call(l));
      expect({ name, status: ended.result }).toEqual({ name, status });
      at = await times(l.id);
      expect({ name, after: (at.ended_at?.getTime() ?? 0) >= ended.released }).toEqual({ name, after: true });
      if (finishes) expect({ name, after: (at.finished_at?.getTime() ?? 0) >= ended.released }).toEqual({ name, after: true });
    }
  });
});
