// tick: maintenance off the claim path. One bad row never blocks another, and concurrent callers
// never process a row twice.

import { expect, test } from '../../fixtures/index.ts';
import { Engine, WORKER_A } from './helpers.ts';

/** Makes every update of one task raise, except the one that quarantines it. */
async function injectFault(e: Engine, taskId: string) {
  await e.query(`
    create function public.inject_fault() returns trigger language plpgsql as $$
    begin
      if new.id = '${taskId}' and new.state <> 'quarantined' then
        raise exception 'injected fault';
      end if;
      return new;
    end $$`);
  await e.query(
    'create trigger inject_fault before update on ripresa.tasks for each row execute function public.inject_fault()',
  );
}

test.describe('tick', () => {
  test('a row that makes promotion fail is quarantined while every other due row is promoted', async ({ db }) => {
    const e = await Engine.open(db);
    const ids: string[] = [];
    for (let i = 0; i < 250; i++) ids.push(await e.enqueue('q', 'job', i, { delay_ms: 1000 + i }));
    const bad = ids[17] as string;
    await injectFault(e, bad);

    await e.advance(2000);
    // Promote's share is 16 scopes a tick since E17's history and bucket jobs joined tick_jobs()
    // (rule a): the halving down to the bad row can take a second tick, which goes on where the
    // first stopped (tick_bisections).
    const total = { promoted: 0, quarantined: 0, errors: 0 };
    let more = true;
    for (let tick = 0; tick < 3 && more; tick++) {
      const { report } = await e.tick();
      const p = report.promote as { promoted: number; quarantined: number; errors: number; more: boolean };
      total.promoted += p.promoted;
      total.quarantined += p.quarantined;
      total.errors += p.errors;
      more = p.more;
    }
    expect({ ...total, more }).toEqual({ promoted: 249, quarantined: 1, errors: 0, more: false });
    const quarantined = await e.task(bad);
    expect(quarantined).toMatchObject({
      state: 'quarantined',
      error: { type: 'maintenance_error', job: 'promote', message: 'injected fault', sqlstate: 'P0001' },
    });
    expect(await e.claim('q', { limit: 1000 })).toHaveLength(249);
  });

  test('a running row with a corrupt retry policy is quarantined while the other run deadlines fail', async ({
    db,
    invariants,
  }) => {
    invariants.optOut('writes a corrupt retry policy directly, to see the reaper quarantine its row', ['I8']);
    const e = await Engine.open(db);
    // A run deadline, not a lost lease: a lost lease retries after the recovery backoff, which never
    // reads the policy (revised OI-14).
    for (let i = 0; i < 20; i++) {
      await e.enqueue('q', 'job', i, { retry: { kind: 'fixed', delay_ms: 0 }, deadlines: { run_ms: 1000 } });
    }
    const claimed = await e.claim('q', { limit: 20, leaseMs: 60_000 });
    const bad = claimed[5]?.task_id as string;
    await e.query(`update ripresa.tasks set retry = '{"kind": "exponential", "base_ms": "soon"}' where id = $1`, [bad]);

    await e.advance(1000);
    const { report } = await e.tick();
    expect(report.running).toMatchObject({ deadline_run: 19, quarantined: 1, errors: 0 });
    expect(await e.task(bad)).toMatchObject({ state: 'quarantined', error: { type: 'maintenance_error', job: 'running' } });
    expect((await e.attempts(bad)).map((a) => a.outcome)).toEqual(['quarantined']);
    expect(await e.claim('q', { limit: 100 })).toHaveLength(19);
    // The quarantined row holds no lease, and nothing is left for tick.
    const { leases } = await e.one<{ leases: string }>('select count(*) as leases from ripresa.leases where task_id = $1', [bad]);
    expect(leases).toBe('0');
  });

  test('concurrent tick callers never process a row twice', { timeout: 120_000 }, async ({ db }) => {
    const setup = await Engine.open(db);
    await setup.putQueue('q', { default_retry: { kind: 'fixed', delay_ms: 0 } });
    await setup.query(
      `select ripresa_v1.enqueue_many(jsonb_agg(jsonb_build_object('queue', 'q', 'task', 'job', 'payload', i)))
       from generate_series(1, 300) as i`,
    );
    expect(await setup.claim('q', { limit: 300, leaseMs: 1000 })).toHaveLength(300);
    await setup.query(
      `select ripresa_v1.enqueue_many(jsonb_agg(jsonb_build_object(
         'queue', 'q', 'task', 'job', 'payload', i, 'options', jsonb_build_object('delay_ms', 500))))
       from generate_series(1, 300) as i`,
    );

    const tickers = await Promise.all(Array.from({ length: 8 }, () => Engine.open(db, '2030-01-01T00:00:01.000Z')));
    const reports = await Promise.all(tickers.map((t) => t.tick(10_000)));
    const sum = (job: string, key: string) =>
      reports.reduce((n, r) => n + Number((r.report[job] as Record<string, unknown>)[key] ?? 0), 0);
    expect(sum('running', 'reaped')).toBe(300);
    expect(sum('promote', 'promoted')).toBe(300);

    const stats = await setup.one<{ ready: string; lost: string; twice: string }>(
      `select (select count(*) from ripresa.tasks where state = 'ready') as ready,
              (select count(*) from ripresa.attempts where outcome = 'lost') as lost,
              (select count(*) from ripresa.tasks where failures > 1) as twice`,
    );
    expect(stats).toEqual({ ready: '600', lost: '300', twice: '0' });
  });

  test('start, run, total and progress deadlines on the database clock', async ({ db }) => {
    const e = await Engine.open(db);
    const retry = { kind: 'fixed', delay_ms: 0 };
    const start = await e.enqueue('q', 'job', 'start', { deadlines: { start_ms: 1000 } });
    const total = await e.enqueue('other', 'job', 'total', { deadlines: { total_ms: 5000 } });
    const run = await e.enqueue('run', 'job', 'run', { max_attempts: 2, retry, deadlines: { run_ms: 2000 } });
    const progress = await e.enqueue('progress', 'job', 'progress', { max_attempts: 2, retry, deadlines: { progress_ms: 3000 } });

    const t = await e.claimOne('other', { leaseMs: 60_000 });
    expect(t.deadline_at?.getTime()).toBe(e.now.getTime() + 5000);
    const r = await e.claimOne('run', { leaseMs: 60_000 });
    expect(r.deadline_at?.getTime()).toBe(e.now.getTime() + 2000);
    const p = await e.claimOne('progress', { leaseMs: 60_000 });

    await e.advance(1000);
    expect((await e.tick()).report.deadlines).toMatchObject({ failed: 1 });
    expect(await e.task(start)).toMatchObject({ state: 'failed', error: { type: 'deadline_exceeded', deadline: 'start' } });

    await e.advance(1000);
    expect((await e.putCheckpoint(p, 0, 'step', 's', { ok: 1 })).status).toBe('stored');
    expect((await e.tick()).report.running).toMatchObject({ deadline_run: 1 });
    expect(await e.task(run)).toMatchObject({ state: 'ready', failures: 1, error: { deadline: 'run' } });
    expect((await e.renew([r]))[0]?.status).toBe('lost');

    // Progress at 2 s moved the progress deadline to 5 s.
    await e.advance(2000);
    expect((await e.tick()).report.running).not.toMatchObject({ deadline_progress: 1 });
    await e.advance(1000);
    const report = (await e.tick()).report.running;
    expect(report).toMatchObject({ deadline_progress: 1, deadline_total: 1 });
    expect(await e.task(progress)).toMatchObject({ state: 'ready', failures: 1, error: { deadline: 'progress' } });
    expect(await e.task(total)).toMatchObject({ state: 'failed', error: { deadline: 'total' } });
    expect(await e.complete(t, 'late')).toBe('lease_lost');
  });

  test('next_due_at is the earliest scheduled task, lease or deadline, and NULL when idle', async ({ db }) => {
    const e = await Engine.open(db);
    // E17: on the test's clock every bucket the install made is past, so the first ticks close,
    // seal, retire and (with no maintainer) empty them; then the tick is idle.
    for (let i = 0; i < 4; i++) await e.tick();
    expect((await e.tick()).next_due_at).toBeNull();
    await e.enqueue('q', 'job', {}, { delay_ms: 30_000 });
    expect((await e.tick()).next_due_at?.getTime()).toBe(e.now.getTime() + 30_000);
    const leased = await e.enqueue('q', 'job', {});
    await e.claimOne('q', { leaseMs: 10_000 });
    expect((await e.tick()).next_due_at?.getTime()).toBe(e.now.getTime() + 10_000);
    await e.enqueue('q', 'job', {}, { deadlines: { total_ms: 4000 } });
    expect((await e.tick()).next_due_at?.getTime()).toBe(e.now.getTime() + 4000);
    // After a long pause everything is overdue; tick handles it and the next due time is never past.
    await e.advance(60_000);
    const after = await e.tick();
    expect(after.report.running).toMatchObject({ reaped: 1 });
    expect(after.report.deadlines).toMatchObject({ failed: 1 });
    // The reaped lease's first recovery retry is at once (revised OI-14), so the next due time is
    // the failed task's retention.
    expect(await e.task(leased)).toMatchObject({ state: 'ready', failures: 0, losses: 1 });
    const next = after.next_due_at?.getTime() ?? 0;
    expect(next).toBeGreaterThan(e.now.getTime());
    const lost = await e.query<{ worker_id: string }>("select worker_id from ripresa.attempts where outcome = 'lost'");
    expect(lost).toEqual([{ worker_id: WORKER_A }]);
  });
});
