// Provenance at the transition point (E18, contract "Observability (E18)", design 2.1): every
// writer changes a task's state in one update that also writes what made the transition
// (tasks.entered_by, a closed vocabulary) and when (tasks.entered_at), with the failures, error,
// result, run and version it changes. Out of running, entered_by is exactly the outcome written to
// the attempt it ends (ripresa.end_running). B1's cases one by one (design 2.9), on the task row and
// on its attempt; the deltas the trigger derives from them are checked in counts.e2e.ts.

import { expect, test } from '../../fixtures/index.ts';
import { Engine, type Lease } from '../engine/helpers.ts';

interface Provenance {
  state: string;
  entered: string;
  entered_at: Date;
  failures: number;
  error_type: string | null;
  handler_version: number;
  run: number;
}

async function provenance(e: Engine, id: string): Promise<Provenance> {
  return e.one<Provenance>(
    `select state, ripresa.entered_name(entered_by) as entered, entered_at, failures,
            error ->> 'type' as error_type, handler_version, run
     from ripresa_test.tasks where id = $1`,
    [id],
  );
}

/** The attempt the claim of `l` started: its outcome and end. */
async function attempt(e: Engine, l: Lease) {
  return e.one<{ outcome: string; ended_at: Date | null; started_at: Date }>(
    'select outcome, ended_at, started_at from ripresa_test.attempts where task_id = $1 and epoch = $2',
    [l.task_id, l.epoch],
  );
}

async function continueAsNew(e: Engine, l: Lease, options: Record<string, unknown>): Promise<string> {
  const sql = 'select status from ripresa_v1.continue_as_new($1, $2, $3, $4, $5)';
  return (await e.one<{ status: string }>(sql, [l.task_id, l.epoch, l.lease_token, JSON.stringify({ next: true }), JSON.stringify(options)])).status;
}

test.describe('provenance', () => {
  test('an enqueue is a creation and a claim a claim, each at its fence time', async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {});
    expect(await provenance(e, id)).toMatchObject({ state: 'ready', entered: 'create', entered_at: e.now });
    await e.advance(1_500);
    const l = await e.claimOne();
    expect(await provenance(e, id)).toMatchObject({ state: 'running', entered: 'claim', entered_at: e.now });
    expect((await attempt(e, l)).started_at).toEqual(e.now);
  });

  test('a zero-backoff failure is a retry with its cause, not a release', async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {}, { max_attempts: 3, retry: { kind: 'fixed', delay_ms: 0 } });
    const l = await e.claimOne();
    await e.advance(250);
    expect((await e.fail(l, { type: 'step_timeout', message: 'slow' })).status).toBe('retry_scheduled');
    expect(await provenance(e, id)).toMatchObject({
      state: 'ready', entered: 'failed', entered_at: e.now, failures: 1, error_type: 'step_timeout',
    });
    expect(await attempt(e, l)).toMatchObject({ outcome: 'failed', ended_at: e.now });
  });

  test('a zero-delay sleep is suspended, and a release released', async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {});
    let l = await e.claimOne();
    expect((await e.sleep(l, 1, 'nap', { delayMs: 0 })).status).toBe('suspended');
    expect(await provenance(e, id)).toMatchObject({ state: 'ready', entered: 'suspended', failures: 0 });
    expect((await attempt(e, l)).outcome).toBe('suspended');

    l = await e.claimOne();
    expect(await e.release(l)).toBe('ok');
    expect(await provenance(e, id)).toMatchObject({ state: 'ready', entered: 'released', failures: 0 });
    expect((await attempt(e, l)).outcome).toBe('released');
  });

  test('a quarantine carries its cause in the transition', async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {});
    const l = await e.claimOne();
    expect(await e.quarantine(l, { type: 'nondeterminism', message: 'diverged' })).toBe('quarantined');
    expect(await provenance(e, id)).toMatchObject({ state: 'quarantined', entered: 'quarantined', error_type: 'nondeterminism' });
    expect((await attempt(e, l)).outcome).toBe('quarantined');
  });

  test('continue_as_new into another version is a success that starts the next run in the same update', async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {}, { max_attempts: 3, retry: { kind: 'fixed', delay_ms: 0 } });
    let l = await e.claimOne();
    expect((await e.fail(l)).status).toBe('retry_scheduled');
    l = await e.claimOne();
    expect(await continueAsNew(e, l, { handler_version: 2 })).toBe('continued');
    expect(await provenance(e, id)).toMatchObject({
      state: 'ready', entered: 'succeeded', failures: 0, error_type: null, handler_version: 2, run: 2,
    });
    expect((await attempt(e, l)).outcome).toBe('succeeded');
  });

  test('a lost lease is lost, with lease_expired', async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {}, { max_attempts: 3, retry: { kind: 'fixed', delay_ms: 0 } });
    const l = await e.claimOne();
    await e.advance(10_001);
    await e.tick();
    // Charged to the recovery budget, never to failures (revised OI-14).
    expect(await provenance(e, id)).toMatchObject({ entered: 'lost', entered_at: e.now, failures: 0, error_type: 'lease_expired' });
    expect(await attempt(e, l)).toMatchObject({ outcome: 'lost', ended_at: e.now });
  });

  test('a lost lease that exhausts the recovery budget is lost too, into quarantine', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { default_max_losses: 1 });
    const id = await e.enqueue('q', 'job', {});
    const l = await e.claimOne();
    await e.advance(10_001);
    await e.tick();
    expect(await provenance(e, id)).toMatchObject({
      state: 'quarantined', entered: 'lost', entered_at: e.now, failures: 0, error_type: 'recovery_budget_exhausted',
    });
    expect(await attempt(e, l)).toMatchObject({ outcome: 'lost', ended_at: e.now });
  });

  test('the operations: promote, deadline, cancel, resume', async ({ db }) => {
    const e = await Engine.open(db);
    const late = await e.enqueue('q', 'job', {}, { delay_ms: 1_000 });
    const dead = await e.enqueue('q', 'job', {}, { delay_ms: 60_000, deadlines: { total_ms: 2_000 } });
    expect(await provenance(e, late)).toMatchObject({ state: 'scheduled', entered: 'create' });
    await e.advance(1_000);
    await e.tick();
    expect(await provenance(e, late)).toMatchObject({ state: 'ready', entered: 'promote', entered_at: e.now });
    await e.advance(60_000);
    await e.tick();
    expect(await provenance(e, dead)).toMatchObject({ state: 'failed', entered: 'deadline', error_type: 'deadline_exceeded' });
    expect(await e.cancel(late)).toBe('cancelled');
    expect(await provenance(e, late)).toMatchObject({ state: 'cancelled', entered: 'cancel', entered_at: e.now });
    await e.advance(5);
    expect((await e.one<{ s: string }>('select ripresa_v1.resume($1) as s', [late])).s).toBe('resumed');
    expect(await provenance(e, late)).toMatchObject({ state: 'ready', entered: 'resume', entered_at: e.now });
  });

  test('every attempt that ended agrees with its task: entered_by is its outcome and entered_at its end', async ({ db }) => {
    const e = await Engine.open(db);
    const ids: string[] = [];
    for (let i = 0; i < 6; i++) ids.push(await e.enqueue('q', 'job', { i }, { max_attempts: 5, retry: { kind: 'fixed', delay_ms: 0 } }));
    const ls = await e.claim('q', { limit: 6 });
    expect(ls).toHaveLength(6);
    const [a, b, c, d, f, g] = ls as unknown as [Lease, Lease, Lease, Lease, Lease, Lease];
    await e.advance(10);
    expect(await e.complete(a, { ok: true })).toBe('ok');
    expect((await e.fail(b, undefined, false)).status).toBe('failed');
    expect(await e.release(c)).toBe('ok');
    expect((await e.sleep(d, 1, 'nap', { delayMs: 5_000 })).status).toBe('suspended');
    expect(await e.cancel(f.task_id)).toBe('cancel_requested');
    expect(await e.acknowledgeCancel(f)).toBe('cancelled');
    expect(await e.quarantine(g)).toBe('quarantined');
    const disagree = await e.query(
      `select t.id, t.state, ripresa.entered_name(t.entered_by) as entered, a.outcome, t.entered_at, a.ended_at
       from ripresa_test.tasks as t join ripresa_test.attempts as a on a.task_id = t.id and a.epoch = t.epoch
       where t.id = any ($1::uuid[])
         and (a.outcome is distinct from ripresa.entered_name(t.entered_by) or a.ended_at is distinct from t.entered_at)`,
      [ids],
    );
    expect(disagree).toEqual([]);
    expect(await provenance(e, a.task_id)).toMatchObject({ state: 'succeeded', entered: 'succeeded' });
  });
});
