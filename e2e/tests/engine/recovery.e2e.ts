// The recovery budget (revised OI-14, epics/STATUS.md; contract section 2, expire, and section 4,
// Counters): a lost lease is charged to `losses`, against `max_losses` (snapshotted at enqueue from
// the queue's `default_max_losses`), never to `failures`; it retries after the recovery backoff,
// whatever the handler's retry policy; exhausting the budget quarantines the task. Virtual time
// (ripresa.fake_now) throughout.

import { expect, test } from '../../fixtures/index.ts';
import { type Claimed, Engine, sqlError, WORKER_A, WORKER_B } from './helpers.ts';

interface Counters {
  state: string;
  failures: number;
  losses: number;
  max_losses: number;
  reset_epoch: string;
  entered_by: string;
  finished_at: Date | null;
  expire_at: Date | null;
  error_type: string | null;
}

async function counters(e: Engine, id: string): Promise<Counters> {
  return e.one<Counters>(
    `select state, failures, losses, max_losses, reset_epoch, entered_by, finished_at, expire_at,
            error ->> 'type' as error_type
       from ripresa_test.tasks where id = $1`,
    [id],
  );
}

async function continueAsNew(e: Engine, c: Claimed): Promise<string> {
  const sql = 'select status from ripresa_v1.continue_as_new($1, $2, $3, $4, $5)';
  return (await e.one<{ status: string }>(sql, [c.task_id, c.epoch, c.lease_token, JSON.stringify({ next: true }), '{}'])).status;
}

/** Claims the queue's one task with a 1 s lease and lets the lease expire; tick reaps it. */
async function lose(e: Engine, queue = 'q'): Promise<Claimed> {
  const c = await e.claimOne(queue, { leaseMs: 1000 });
  await e.advance(1000);
  expect((await e.tick()).report.running).toMatchObject({ reaped: 1, errors: 0, quarantined: 0 });
  return c;
}

test.describe('the recovery budget', () => {
  test('a lost lease charges losses, never failures: max_attempts 1 with retry none runs again', async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {}, { max_attempts: 1, retry: { kind: 'none' } });

    await lose(e);
    expect(await e.task(id)).toMatchObject({
      state: 'ready',
      failures: 0,
      losses: 1,
      max_losses: 10,
      error: { type: 'lease_expired' },
    });
    expect(await counters(e, id)).toMatchObject({ entered_by: 'l', finished_at: null });
    expect(await e.attempts(id)).toEqual([{ epoch: '1', outcome: 'lost', worker_id: WORKER_A }]);

    const again = await e.claimOne('q', { worker: WORKER_B });
    expect(again).toMatchObject({ epoch: '2', failures: 0, max_attempts: 1 });
    expect(await e.complete(again, 'done')).toBe('ok');
    expect(await e.task(id)).toMatchObject({ state: 'succeeded', failures: 0, losses: 1 });
  });

  test('the recovery backoff is its own fixed schedule (at once, 1 s, 10 s, then 60 s), and its exhaustion quarantines', async ({
    db,
  }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { default_max_losses: 6 });
    // A handler policy that would wait a day: the recovery backoff never reads it.
    const id = await e.enqueue('q', 'job', {}, { retry: { kind: 'fixed', delay_ms: 86_400_000 } });

    const delays: number[] = [];
    for (let loss = 1; loss <= 5; loss++) {
      await lose(e);
      const t = await e.task(id);
      const delay = t.run_at.getTime() - e.now.getTime();
      delays.push(delay);
      expect({ loss, state: t.state, failures: t.failures, losses: t.losses }).toEqual({
        loss,
        state: delay === 0 ? 'ready' : 'scheduled',
        failures: 0,
        losses: loss,
      });
      if (delay > 0) {
        await e.advance(delay);
        expect((await e.tick()).report.promote).toMatchObject({ promoted: 1 });
      }
    }
    expect(delays).toEqual([0, 1000, 10_000, 60_000, 60_000]);

    // The sixth loss exhausts max_losses = 6: quarantined, not final, the attempt lost.
    await lose(e);
    expect(await e.task(id)).toMatchObject({
      state: 'quarantined',
      failures: 0,
      losses: 6,
      error: { type: 'recovery_budget_exhausted', losses: 6 },
    });
    expect(await counters(e, id)).toMatchObject({ entered_by: 'l', finished_at: null, expire_at: null });
    expect((await e.attempts(id)).map((a) => a.outcome)).toEqual(Array(6).fill('lost'));
    expect(await e.claim('q')).toHaveLength(0);
  });

  test('precedence when a lease is reaped: a cancellation, then a passed total deadline, then the loss', async ({ db }) => {
    const e = await Engine.open(db);
    const cancelled = await e.enqueue('cancel', 'job', {}, { max_attempts: 1 });
    const total = await e.enqueue('total', 'job', {}, { max_attempts: 1, deadlines: { total_ms: 1000 } });
    const lost = await e.enqueue('lost', 'job', {}, { max_attempts: 1 });
    const late = await e.enqueue('late', 'job', {}, { deadlines: { total_ms: 2500 } });
    for (const q of ['cancel', 'total', 'lost']) await e.claimOne(q, { leaseMs: 1000 });
    // late's first loss retries at once; its second waits 1 s, past its total deadline.
    await e.claimOne('late', { leaseMs: 1000 });
    expect(await e.cancel(cancelled)).toBe('cancel_requested');

    await e.advance(1000);
    expect((await e.tick()).report.running).toMatchObject({ reaped: 3, deadline_total: 1, errors: 0 });
    // A requested cancellation ends the task cancelled, charging nothing.
    expect(await counters(e, cancelled)).toMatchObject({ state: 'cancelled', failures: 0, losses: 0, entered_by: 'l' });
    // A passed total deadline fails it; the loss is charged, not a failure.
    expect(await counters(e, total)).toMatchObject({ state: 'failed', failures: 0, losses: 1, entered_by: 'l' });
    expect(await e.task(total)).toMatchObject({ error: { type: 'deadline_exceeded', deadline: 'total' } });
    // Otherwise the loss is charged and the task retried.
    expect(await counters(e, lost)).toMatchObject({ state: 'ready', failures: 0, losses: 1, entered_by: 'l' });
    for (const id of [cancelled, total, lost]) expect((await e.attempts(id)).map((a) => a.outcome)).toEqual(['lost']);

    // A recovery retry due at or after the total deadline fails now instead.
    await lose(e, 'late');
    expect(await counters(e, late)).toMatchObject({ state: 'failed', failures: 0, losses: 2, error_type: 'lease_expired' });
  });

  test('resume resets both counters and records reset_epoch, never the epoch', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { default_max_losses: 1 });
    const id = await e.enqueue('q', 'job', {}, { max_attempts: 3, retry: { kind: 'fixed', delay_ms: 0 } });
    expect((await e.fail(await e.claimOne())).status).toBe('retry_scheduled');
    await e.tick();
    await lose(e);
    expect(await counters(e, id)).toMatchObject({ state: 'quarantined', failures: 1, losses: 1, reset_epoch: '0' });
    expect((await e.attempts(id)).map((a) => a.outcome)).toEqual(['failed', 'lost']);

    expect((await e.one<{ s: string }>('select ripresa_v1.resume($1) as s', [id])).s).toBe('resumed');
    expect(await counters(e, id)).toMatchObject({ state: 'ready', failures: 0, losses: 0, reset_epoch: '2' });
    expect(await e.task(id)).toMatchObject({ epoch: '2' });
    const audit = await e.one<{ details: Record<string, unknown> }>(
      `select details from ripresa.audit where task_id = $1 and action = 'resume'`,
      [id],
    );
    expect(audit.details).toMatchObject({ from: 'quarantined', failures: 1, losses: 1, epoch: 2 });
    // The budget is whole again: one more loss quarantines once more.
    expect((await e.claimOne()).epoch).toBe('3');
    await e.advance(10_000);
    await e.tick();
    expect(await counters(e, id)).toMatchObject({ state: 'quarantined', losses: 1, error_type: 'recovery_budget_exhausted' });
  });

  test('continue_as_new resets both counters and sets reset_epoch; rerun starts a fresh task at zero', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { default_max_losses: 4 });
    const id = await e.enqueue('q', 'job', {}, { max_attempts: 5, retry: { kind: 'fixed', delay_ms: 0 } });
    expect((await e.fail(await e.claimOne())).status).toBe('retry_scheduled');
    await e.tick();
    await lose(e);
    expect(await counters(e, id)).toMatchObject({ failures: 1, losses: 1, reset_epoch: '0' });

    const c = await e.claimOne();
    expect(c.epoch).toBe('3');
    expect(await continueAsNew(e, c)).toBe('continued');
    expect(await counters(e, id)).toMatchObject({ state: 'ready', failures: 0, losses: 0, reset_epoch: '3' });

    // A rerun of the finished task is a new task: zero counters, the queue's budget now.
    const last = await e.claimOne();
    expect(await e.fail(last, undefined, false)).toMatchObject({ status: 'failed' });
    await e.putQueue('q', { default_max_losses: 7 });
    const rerun = await e.one<{ status: string; task_id: string }>('select * from ripresa_v1.rerun($1)', [id]);
    expect(rerun.status).toBe('rerun');
    expect(await counters(e, rerun.task_id)).toMatchObject({
      state: 'ready',
      failures: 0,
      losses: 0,
      max_losses: 7,
      reset_epoch: '0',
    });
  });

  test('default_max_losses is 10 for a new queue, 1 to 1,000, and snapshotted at enqueue', async ({ db }) => {
    const e = await Engine.open(db);
    expect(await e.putQueue('q', {})).toMatchObject({ default_max_losses: 10 });
    for (const bad of [0, 1001, 2.5, '5', true]) {
      const err = await sqlError(e.putQueue('q', { default_max_losses: bad }));
      expect({ bad, code: err?.code }).toEqual({ bad, code: '22023' });
    }
    expect(await e.putQueue('q', { default_max_losses: 1 })).toMatchObject({ default_max_losses: 1 });
    expect(await e.putQueue('q', { default_max_losses: 1000 })).toMatchObject({ default_max_losses: 1000 });
    const id = await e.enqueue('q', 'job', {});
    await e.putQueue('q', { default_max_losses: 2 });
    expect(await e.task(id)).toMatchObject({ losses: 0, max_losses: 1000 });
    expect(await e.one('select default_max_losses from ripresa_v1.queue($1)', ['q'])).toEqual({ default_max_losses: 2 });
    const audited = await e.one<{ n: number }>(
      `select count(*)::int as n from ripresa.audit
        where action = 'put_queue' and details -> 'changes' -> 'default_max_losses' = '{"from": 1000, "to": 2}'::jsonb`,
    );
    expect(audited).toEqual({ n: 1 });
  });

  test('a database restart: every lease expires while every worker is gone, and no task uses an attempt', async ({ db }) => {
    const e = await Engine.open(db);
    const ids: string[] = [];
    for (let i = 0; i < 40; i++) ids.push(await e.enqueue('q', 'job', i, { max_attempts: 1, retry: { kind: 'none' } }));
    expect(await e.claim('q', { worker: WORKER_A, limit: 20, leaseMs: 30_000 })).toHaveLength(20);
    expect(await e.claim('q', { worker: WORKER_B, limit: 20, leaseMs: 30_000 })).toHaveLength(20);

    // The database is down for five minutes: no renewal, no tick. It comes back, the workers are gone.
    await e.advance(300_000);
    expect((await e.tick()).report.running).toMatchObject({ reaped: 40, errors: 0, quarantined: 0 });
    const after = await e.query<{ state: string; failures: number; losses: number; n: string }>(
      'select state, failures, losses, count(*) as n from ripresa.tasks group by state, failures, losses',
    );
    expect(after).toEqual([{ state: 'ready', failures: 0, losses: 1, n: '40' }]);

    // New workers take every task again and finish it.
    const claimed = await e.claim('q', { worker: WORKER_B, limit: 100, leaseMs: 30_000 });
    expect(claimed).toHaveLength(40);
    for (const c of claimed) expect(await e.complete(c, 'done')).toBe('ok');
    // Finished tasks have moved (E17's history layout): read over both places.
    const done = await e.query<{ state: string; n: string }>('select state, count(*) as n from ripresa_test.tasks group by state');
    expect(done).toEqual([{ state: 'succeeded', n: '40' }]);
    expect((await e.attempts(ids[0] as string)).map((a) => a.outcome)).toEqual(['lost', 'succeeded']);
  });
});
