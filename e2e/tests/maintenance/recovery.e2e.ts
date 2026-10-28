// E05: recovery and the report. Expired leases are recovered within the lease plus 1 s by a
// ticker process; an unacknowledged cancellation is enforced one lease after it was requested
// (OI-7); jobs skipped because another caller holds their lock are listed (OI-9); and the report
// carries now and due_in_ms, on the database clock.

import { expect, test } from '../../fixtures/index.ts';
import { record } from '../claims/helpers.ts';
import { Engine, WORKER_A } from '../engine/helpers.ts';

test.describe('recovery', () => {
  test('with a ticker calling tick every second, an expired lease is recovered within the lease plus 1 s', { timeout: 120_000 }, async ({
    db,
    procs,
  }) => {
    const ticker = await procs.node(
      'ticker',
      'support/scripts/pg-ticker.ts',
      ['--interval', '900', '--sql', 'select next_due_at, report -> \'running\' as running from ripresa_v1.tick()'],
      { env: { DATABASE_URL: db.url }, ready: /^connected/ },
    );
    await ticker.waitForLine(/^tick 2 /);
    await db.query(`select ripresa_v1.put_queue('q', '{"default_retry": {"kind": "fixed", "delay_ms": 0}}')`);
    const { task_id } = await db.one<{ task_id: string }>("select task_id from ripresa_v1.enqueue('q', 'job', '{}')");
    const claimed = await db.query<{ task_id: string }>(
      `select task_id from ripresa_v1.claim($1, 'q', '[{"task": "job", "version": 1}]', 1, 2000)`,
      [WORKER_A],
    );
    expect(claimed).toEqual([{ task_id }]);
    // The worker dies: nobody renews.
    const outcome = async () =>
      (await db.query<{ outcome: string }>('select outcome from ripresa.attempts where task_id = $1 and epoch = 1', [task_id]))[0]
        ?.outcome;
    await expect.poll(outcome, { timeout: 15_000 }).toBe('lost');
    const { ms } = await db.one<{ ms: number }>(
      `select (extract(epoch from (ended_at - started_at)) * 1000)::float8 as ms
       from ripresa.attempts where task_id = $1 and epoch = 1`,
      [task_id],
    );
    record({ test: 'recovery', lease_ms: 2000, recovered_after_ms: ms });
    expect(ms).toBeGreaterThanOrEqual(2000);
    expect(ms).toBeLessThanOrEqual(3000);
    expect((await db.one<{ state: string }>('select state from ripresa.tasks where id = $1', [task_id])).state).toBe('ready');
  });

  test('a lease holder that renews but never acknowledges a cancellation is cancelled one lease after the request', async ({
    db,
  }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {});
    const lease = await e.claimOne('q', { leaseMs: 10_000 });
    expect(await e.cancel(id)).toBe('cancel_requested');
    expect((await e.tick()).report.running).toMatchObject({ processed: 0 });
    // The holder keeps renewing, and keeps being told; tick waits one lease from the first request,
    // which neither renewals nor repeated cancels postpone.
    for (let i = 0; i < 3; i++) {
      await e.advance(3000);
      expect(await e.cancel(id)).toBe('cancel_requested');
      expect((await e.renew([lease]))[0]?.status).toBe('cancel_requested');
      expect((await e.tick()).report.running).toMatchObject({ processed: 0 });
    }
    await e.advance(1000);
    const { report } = await e.tick();
    expect(report.running).toMatchObject({ cancelled: 1, processed: 1 });
    expect(await e.task(id)).toMatchObject({ state: 'cancelled', failures: 0, error: { type: 'cancel_enforced' } });
    expect((await e.attempts(id)).map((a) => a.outcome)).toEqual(['cancelled']);
    // The lease is revoked: the holder's later calls are fenced.
    expect((await e.renew([lease]))[0]?.status).toBe('lost');
    expect(await e.complete(lease, 'late')).toBe('lease_lost');
  });

  test('a holder that acknowledges in time is not affected', async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {});
    const lease = await e.claimOne('q', { leaseMs: 10_000 });
    await e.cancel(id);
    await e.tick();
    await e.advance(5000);
    expect(await e.acknowledgeCancel(lease)).toBe('cancelled');
    await e.advance(10_000);
    expect((await e.tick()).report.running).toMatchObject({ processed: 0 });
    expect(await e.task(id)).toMatchObject({ state: 'cancelled', error: null });
  });

  test("tick's report lists the jobs another caller's lock made it skip, with now and due_in_ms", async ({ db }) => {
    const e = await Engine.open(db);
    await e.enqueue('q', 'job', {}, { delay_ms: 30_000 });
    const holder = await db.session();
    await holder.query('select pg_advisory_lock(1380536402, 1)');
    // Hot-path review, F1: a skipped job still reports when its work falls due, and tick folds it.
    const first = await e.tick();
    const skipped = first.report as Record<string, unknown>;
    expect(skipped.promote).toEqual({ skipped: true, next_due_at: '2030-01-01T00:00:30.000000Z' });
    expect(skipped.skipped).toEqual(['promote']);
    expect(skipped.running).toMatchObject({ processed: 0, errors: 0 });
    expect(first.next_due_at?.getTime()).toBe(e.now.getTime() + 30_000);
    expect(skipped.due_in_ms).toBe(30_000);
    // Overdue while the lock is still held: due now, not forgotten.
    await e.advance(32_000);
    const overdue = await e.tick();
    expect(overdue.report.promote).toEqual({ skipped: true, next_due_at: '2030-01-01T00:00:30.000000Z' });
    expect(overdue.next_due_at?.getTime()).toBe(e.now.getTime());
    expect((overdue.report as Record<string, unknown>).due_in_ms).toBe(0);
    await e.setNow('2030-01-01T00:00:00.000Z');
    await holder.query('select pg_advisory_unlock(1380536402, 1)');

    const { next_due_at, report } = await e.tick();
    expect((report as Record<string, unknown>).skipped).toEqual([]);
    expect(report.promote).toMatchObject({ processed: 0, next_due_at: '2030-01-01T00:00:30.000000Z' });
    expect(next_due_at?.getTime()).toBe(e.now.getTime() + 30_000);
    expect(report).toMatchObject({ now: '2030-01-01T00:00:00.000000Z', due_in_ms: 30_000 });
    await e.advance(30_000);
    expect((await e.tick()).report).toMatchObject({ due_in_ms: null });
  });
});
