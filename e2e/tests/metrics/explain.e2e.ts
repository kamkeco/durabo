// ripresa_v1.explain(task) (E18 round 2, contract "Observability (E18)", design 2.5): one verdict on
// why a task is where it is and what happens next, chosen from the task's row and its current
// attempt in the order the engine acts (what tick or the next claim does first, then entered_by,
// then whether anything can take it now), never from a surviving checkpoint. One test per reason,
// every precedence pair of 2.5 (with the coordinator's OI-14 amendments), Astra's journal
// fixtures, resume then cancel, the budget and plans, the canary and access. Every case is built
// through the API on the clock fixture.

import { readFileSync } from 'node:fs';
import { join } from 'node:path';

import type pg from 'pg';

import { SQL_DIR } from '../../fixtures/db.ts';
import { expect, test } from '../../fixtures/index.ts';
import { planProblems, statementPlans } from '../claims/helpers.ts';
import { BOOM, CAPS, Engine, type Lease, sqlError, WORKER_A, WORKER_B } from '../engine/helpers.ts';
import { quoteIdent, withRoles } from '../security/helpers.ts';
import { continueAsNew, receive, spawn, waitTasks } from '../waits/helpers.ts';

interface Verdict {
  task_id: string;
  state: string;
  reason: string;
  since: string | null;
  facts: Record<string, unknown>;
  next: { at: string | null; what: string; actions: string[] };
  message: string;
}

const HOUR = 3_600_000;
const LEASE = 10_000;

async function explain(e: Engine, id: string): Promise<Verdict> {
  return (await e.one<{ v: Verdict }>('select ripresa_v1.explain($1) as v', [id])).v;
}

/** Registers a live worker of `queues` serving `caps`. */
async function register(e: Engine, id: string, caps: unknown = CAPS, queues = ['q']): Promise<void> {
  await e.query('select ripresa_v1.register_worker($1, $2)', [id, JSON.stringify({ queues, capabilities: caps, sdk: 'test-sdk', host: 'host-1' })]);
}

/** The lease runs out and tick reaps it. */
async function lose(e: Engine): Promise<void> {
  await e.advance(LEASE + 1);
  await e.tick();
}

async function enqueueAt(e: Engine, n: number, options: Record<string, unknown> = {}): Promise<void> {
  await e.query("select ripresa_v1.enqueue('q', 'job', '{}', $2) from generate_series(1, $1)", [n, JSON.stringify(options)]);
}

/** A held task: the queue's limit of one taken by a running task, then an enqueue the limit holds. */
async function held(e: Engine, options: Record<string, unknown> = {}): Promise<string> {
  await e.putQueue('q', { max_running: 1 });
  await e.enqueue('q', 'job', {});
  await e.claimOne();
  return e.enqueue('q', 'job', {}, options);
}

/** A ready task behind a full limit: two enqueued, then a claim takes the one slot. */
async function behindFullLimit(e: Engine): Promise<string> {
  await e.putQueue('q', { max_running: 1 });
  await e.enqueue('q', 'job', {});
  await e.advance(1);
  const second = await e.enqueue('q', 'job', {});
  await e.claimOne();
  return second;
}

/** A parent that spawned a child and finished, and the cascade that cancelled the child. */
async function cascaded(e: Engine): Promise<string> {
  await e.enqueue('q', 'parent', {});
  const p = await e.claimOne('q', { caps: [{ task: 'parent', version: 1 }] });
  const child = (await spawn(e, p, 1, 'c', 'job', {}, { delay_ms: HOUR })).child_id as string;
  expect(await e.complete(p, null)).toBe('ok');
  await e.tick();
  return child;
}

/** A running task whose cancellation fell due while its lease lives on (renewed past it). */
async function cancelDue(e: Engine, options: Record<string, unknown> = {}): Promise<Lease> {
  await e.enqueue('q', 'job', {}, options);
  const l = await e.claimOne();
  expect(await e.cancel(l.task_id)).toBe('cancel_requested');
  await e.advance(5_000);
  await e.renew([l], 60_000);
  await e.advance(5_001);
  return l;
}

type Build = (e: Engine) => Promise<string>;
type Check = (v: Verdict, e: Engine) => void;

/** One case per reason: how to get there through the API, and what else the verdict says. */
const REASONS: Array<[string, Build, Check?]> = [
  ['scheduled.past_deadline', async (e) => {
    const id = await e.enqueue('q', 'job', {}, { delay_ms: 60_000, deadlines: { total_ms: 1_000 } });
    await e.advance(2_000);
    return id;
  }, (v) => expect(v.facts).toMatchObject({ deadline: 'total', at: '2030-01-01T00:00:01.000000Z', lag: { job: 'deadlines', lag_ms: 1_000 } })],
  ['scheduled.overdue', async (e) => {
    const id = await e.enqueue('q', 'job', {}, { delay_ms: 1_000 });
    await e.advance(2_000);
    return id;
  }, (v) => expect(v.facts).toMatchObject({ due_at: '2030-01-01T00:00:01.000000Z', lag: { job: 'promote', lag_ms: 1_000 } })],
  ['scheduled.retry', async (e) => {
    const id = await e.enqueue('q', 'job', {}, { max_attempts: 3, retry: { kind: 'fixed', delay_ms: HOUR } });
    expect((await e.fail(await e.claimOne())).status).toBe('retry_scheduled');
    return id;
  }, (v) => expect(v.facts).toMatchObject({ attempt: 1, failures: 1, max_attempts: 3, outcome: 'failed', error_type: 'Boom', error_message: 'boom' })],
  ['scheduled.recovery', async (e) => {
    const id = await e.enqueue('q', 'job', {});
    await e.claimOne();
    await lose(e);
    await e.claimOne();
    await lose(e);
    return id;
  }, (v) => expect(v.facts).toMatchObject({ attempt: 2, losses: 2, max_losses: 10, outcome: 'lost' })],
  ['scheduled.sleep', async (e) => {
    const id = await e.enqueue('q', 'job', {});
    expect((await e.sleep(await e.claimOne(), 1, 'nap', { delayMs: HOUR })).status).toBe('suspended');
    return id;
  }, (v) => expect(v.facts).toMatchObject({ step: 'nap', seq: 1, wake_at: '2030-01-01T01:00:00.000000Z' })],
  ['scheduled.continued', async (e) => {
    const id = await e.enqueue('q', 'job', {});
    expect((await continueAsNew(e, await e.claimOne(), {}, { delay_ms: 60_000 })).status).toBe('continued');
    return id;
  }, (v) => expect(v.facts).toMatchObject({ run: 2 })],
  ['scheduled.delayed', (e) => e.enqueue('q', 'job', {}, { delay_ms: 60_000 }), (v) => expect(v.next).toMatchObject({ what: 'promote', at: '2030-01-01T00:01:00.000000Z' })],
  ['scheduled.unknown', async (e) => {
    // A row from before provenance: the column's default (create) on a task that has run.
    const id = await e.enqueue('q', 'job', {}, { max_attempts: 3, retry: { kind: 'fixed', delay_ms: HOUR } });
    await e.fail(await e.claimOne());
    await e.query("update ripresa.tasks set entered_by = 'c' where id = $1", [id]);
    return id;
  }],
  ['ready.past_deadline', async (e) => {
    const id = await e.enqueue('q', 'job', {}, { deadlines: { start_ms: 1_000 } });
    await e.advance(2_000);
    return id;
  }, (v) => expect(v.facts).toEqual({ deadline: 'start', at: '2030-01-01T00:00:01.000000Z' })],
  ['ready.queue_paused', async (e) => {
    await e.putQueue('q', { paused: true });
    return e.enqueue('q', 'job', {});
  }, (v) => expect(v.facts).toEqual({ queue: 'q', queue_paused: true })],
  ['ready.limit_full', behindFullLimit, (v) => expect(v.facts).toEqual({ limit: 'queue', key: null, max_running: 1, in_use: { count: 1, capped: false } })],
  ['ready.no_worker', async (e) => {
    await register(e, WORKER_B, [{ task: 'job', version: 2 }]);
    return e.enqueue('q', 'job', {});
  }, (v) => expect(v.facts).toEqual({ task: 'job', version: 1, versions: [2], live_workers: 1 })],
  ['ready.worker_unknown', async (e) => {
    await register(e, WORKER_A);
    await e.advance(1);
    await e.query(`select ripresa_v1.register_worker(gen_random_uuid(), '{"queues": ["q"], "capabilities": [{"task": "other", "version": 1}]}') from generate_series(1, 1000)`);
    return e.enqueue('q', 'job', {});
  }, (v) => expect(v.facts).toEqual({ scanned: 1000, capped: true })],
  ['ready.behind', async (e) => {
    await register(e, WORKER_A);
    await e.enqueue('q', 'job', {});
    await e.advance(1);
    return e.enqueue('q', 'job', {});
  }, (v) => expect(v.facts).toEqual({ ahead: { count: 1, capped: false }, live_workers: 1 })],
  ['ready.next', async (e) => {
    await register(e, WORKER_A);
    const id = await e.enqueue('q', 'job', {});
    await e.advance(250);
    return id;
  }, (v) => expect(v.facts).toEqual({ live_workers: 1, waiting_ms: 250, entered_by: 'create' })],
  ['held.past_deadline', async (e) => {
    const id = await held(e, { deadlines: { start_ms: 1_000 } });
    await e.advance(2_000);
    return id;
  }, (v) => expect(v.facts).toMatchObject({ deadline: 'start', lag: { job: 'deadlines' } })],
  ['held.concurrency', (e) => held(e), (v) => expect(v.facts).toEqual({
    limit: 'queue', key: null, max_running: 1, in_use: { count: 1, capped: false }, owed: { count: 0, capped: false }, held: { count: 1, capped: false },
  })],
  ['held.limit_removed', async (e) => {
    const id = await held(e);
    await e.putQueue('q', { max_running: null });
    await e.advance(500);
    return id;
  }, (v) => expect(v.facts).toEqual({ waiting_ms: 500 })],
  ['running.lease_expired', async (e) => {
    const id = await e.enqueue('q', 'job', {});
    await e.claimOne();
    await e.advance(LEASE + 1);
    return id;
  }, (v) => expect(v.facts).toMatchObject({ worker_id: WORKER_A, expired_at: '2030-01-01T00:00:10.000000Z', will: 'recover', losses: 0, max_losses: 10, lag: { job: 'running' } })],
  ['running.cancel_due', async (e) => (await cancelDue(e)).task_id, (v) => expect(v.facts).toEqual({ requested_at: '2030-01-01T00:00:00.000000Z', enforced_at: '2030-01-01T00:00:10.000000Z' })],
  ['running.past_deadline', async (e) => {
    const id = await e.enqueue('q', 'job', {}, { deadlines: { run_ms: 1_000 } });
    await e.claimOne();
    await e.advance(1_001);
    return id;
  }, (v) => expect(v.facts).toMatchObject({ deadline: 'run', at: '2030-01-01T00:00:01.000000Z' })],
  ['running.cancel_requested', async (e) => {
    const id = await e.enqueue('q', 'job', {});
    await e.claimOne();
    await e.cancel(id);
    return id;
  }, (v) => expect(v.next).toMatchObject({ what: 'cancel', at: '2030-01-01T00:00:10.000000Z' })],
  ['running.active', async (e) => {
    await register(e, WORKER_A);
    const id = await e.enqueue('q', 'job', {});
    await e.claimOne();
    await e.advance(100);
    return id;
  }, (v) => expect(v.facts).toMatchObject({ worker_id: WORKER_A, host: 'host-1', sdk: 'test-sdk', draining: false, seen_ms_ago: 100, attempt: 1, started_at: '2030-01-01T00:00:00.000000Z', lease_expires_at: '2030-01-01T00:00:10.000000Z' })],
  ['waiting.past_deadline', async (e) => {
    const id = await e.enqueue('q', 'job', {}, { deadlines: { total_ms: 5_000 } });
    expect((await receive(e, await e.claimOne(), 1, 'r', 'topic')).status).toBe('waiting');
    await e.advance(6_000);
    return id;
  }],
  ['waiting.overdue', async (e) => {
    const id = await e.enqueue('q', 'job', {});
    await receive(e, await e.claimOne(), 1, 'r', 'topic', 1_000);
    await e.advance(2_000);
    return id;
  }, (v) => expect(v.facts).toMatchObject({ deadline_at: '2030-01-01T00:00:01.000000Z', lag: { job: 'waits', lag_ms: 1_000 } })],
  ['waiting.message', async (e) => {
    const id = await e.enqueue('q', 'job', {});
    await receive(e, await e.claimOne(), 1, 'r', 'orders', 60_000);
    return id;
  }, (v) => expect(v.facts).toMatchObject({ topic: 'orders', step: 'r', seq: 1, deadline_at: '2030-01-01T00:01:00.000000Z' })],
  ['waiting.children', async (e) => {
    const id = await e.enqueue('q', 'job', {});
    const l = await e.claimOne();
    const a = (await spawn(e, l, 1, 'a', 'job', {})).child_id as string;
    const b = (await spawn(e, l, 2, 'b', 'job', {})).child_id as string;
    expect((await waitTasks(e, l, 3, 'w', [a, b], 'all')).status).toBe('waiting');
    return id;
  }, (v) => expect(v.facts).toMatchObject({ mode: 'all', children: 2, open: { count: 2, capped: false } })],
  ['waiting.unknown', async (e) => {
    const id = await e.enqueue('q', 'job', {});
    await receive(e, await e.claimOne(), 1, 'r', 'topic');
    await e.query('delete from ripresa.waits where task_id = $1', [id]);
    return id;
  }],
  ...['nondeterminism', 'undecodable_checkpoint', 'value_profile', 'unknown_task'].map((type): [string, Build, Check] => [`quarantined.${type}`, async (e) => {
    const id = await e.enqueue('q', 'job', {});
    expect(await e.quarantine(await e.claimOne(), { type, message: 'diverged', seq: 3, kind: 'step', name: 'charge' })).toBe('quarantined');
    return id;
  }, (v) => expect(v.facts).toEqual({ seq: 3, kind: 'step', name: 'charge', error_message: 'diverged' })]),
  ['quarantined.maintenance_error', async (e) => {
    const id = await e.enqueue('q', 'job', {});
    expect((await e.one<{ s: string }>("select ripresa.quarantine_row($1, 'waits', 'XX000', 'the job raised', ripresa.now()) as s", [id])).s).toBe('quarantined');
    return id;
  }, (v) => expect(v.facts).toEqual({ job: 'waits', sqlstate: 'XX000', error_message: 'the job raised' })],
  ['quarantined.recovery_budget_exhausted', async (e) => {
    await e.putQueue('q', { default_max_losses: 1 });
    const id = await e.enqueue('q', 'job', {});
    await e.claimOne();
    await lose(e);
    return id;
  }, (v) => expect(v.facts).toMatchObject({ losses: 1, max_losses: 1, error_message: 'the task lost its lease 1 times, its recovery budget (max_losses)' })],
  ['quarantined.other', async (e) => {
    const id = await e.enqueue('q', 'job', {});
    await e.quarantine(await e.claimOne(), { type: 'Diverged', message: 'x' });
    return id;
  }, (v) => expect(v.facts).toEqual({ error_type: 'Diverged', error_message: 'x' })],
  ['succeeded', async (e) => {
    const id = await e.enqueue('q', 'job', {});
    await e.complete(await e.claimOne(), { ok: true });
    return id;
  }, (v) => expect(v.facts).toMatchObject({ attempts: 1, run: 1, finished_at: '2030-01-01T00:00:00.000000Z' })],
  ['failed.deadline', async (e) => {
    const id = await e.enqueue('q', 'job', {}, { delay_ms: 60_000, deadlines: { total_ms: 1_000 } });
    await e.advance(2_000);
    await e.tick();
    return id;
  }, (v) => expect(v.facts).toMatchObject({ deadline: 'total' })],
  ['failed.exhausted', async (e) => {
    const id = await e.enqueue('q', 'job', {}, { max_attempts: 1 });
    expect((await e.fail(await e.claimOne())).status).toBe('failed');
    return id;
  }, (v) => expect(v.facts).toEqual({ attempts: 1, failures: 1, max_attempts: 1, error_type: 'Boom', error_message: 'boom' })],
  ['failed.not_retried', async (e) => {
    const id = await e.enqueue('q', 'job', {}, { max_attempts: 3 });
    expect((await e.fail(await e.claimOne(), BOOM, false)).status).toBe('failed');
    return id;
  }, (v) => expect(v.facts).toEqual({ error_type: 'Boom', error_message: 'boom', attempts: 1, max_attempts: 3 })],
  ['cancelled.cascade', cascaded, (v) => expect(v.facts).toMatchObject({ reason: 'parent_finished' })],
  ['cancelled.enforced', async (e) => {
    const l = await cancelDue(e);
    await e.tick();
    return l.task_id;
  }, (v) => expect(v.facts).toEqual({ requested_at: '2030-01-01T00:00:00.000000Z', finished_at: '2030-01-01T00:00:10.001000Z' })],
  ['cancelled.acknowledged', async (e) => {
    const id = await e.enqueue('q', 'job', {});
    const l = await e.claimOne();
    await e.cancel(id);
    expect(await e.acknowledgeCancel(l)).toBe('cancelled');
    return id;
  }, (v) => expect(v.facts).toMatchObject({ requested_at: '2030-01-01T00:00:00.000000Z', request: { at: '2030-01-01T00:00:00.000000Z', on_behalf_of: null } })],
  ['cancelled.at_end', async (e) => {
    const id = await e.enqueue('q', 'job', {});
    const l = await e.claimOne();
    await e.cancel(id);
    expect((await e.sleep(l, 1, 'nap', { delayMs: HOUR })).status).toBe('cancelled');
    return id;
  }, (v) => expect(v.facts).toMatchObject({ outcome: 'suspended', requested_at: '2030-01-01T00:00:00.000000Z' })],
  ['cancelled.requested', async (e) => {
    const id = await e.enqueue('q', 'job', {});
    expect(await e.cancel(id)).toBe('cancelled');
    return id;
  }, (v) => expect(v.facts).toMatchObject({ on_behalf_of: null, at: '2030-01-01T00:00:00.000000Z' })],
  ['cancelled.other', async (e) => {
    // A cancel that predates the audit.
    const id = await e.enqueue('q', 'job', {});
    await e.cancel(id);
    await e.query('delete from ripresa.audit where task_id = $1', [id]);
    return id;
  }],
];

test.describe('explain: one test per reason', () => {
  for (const [reason, build, check] of REASONS) {
    test(reason, async ({ db, invariants }) => {
      if (reason === 'waiting.unknown') invariants.optOut('deletes a waiting task\'s wait to make a row the engine never writes', ['I3', 'S']);
      if (reason === 'scheduled.unknown') invariants.optOut('writes the column\'s default to entered_by, as a row from before provenance has it', ['I3', 'S']);
      const e = await Engine.open(db);
      const id = await build(e);
      const v = await explain(e, id);
      expect(v.reason, JSON.stringify(v)).toBe(reason);
      expect(v.state).toBe(reason.split('.')[0] ?? '');
      expect(v.task_id).toBe(id);
      expect(typeof v.message).toBe('string');
      expect(v.next.actions.every((a) => ['resume', 'cancel', 'resume_queue', 'raise_limit', 'start_worker', 'run_tick'].includes(a))).toBe(true);
      check?.(v, e);
    });
  }

  test('every reason the function can give has its test, and an unknown task is NULL', async ({ db }) => {
    const src = readFileSync(join(SQL_DIR, '910_explain.sql'), 'utf8');
    const codes = new Set([...src.matchAll(/v_reason := '([a-z_.]+)'/g)].map((m) => m[1]));
    for (const t of ['nondeterminism', 'undecodable_checkpoint', 'value_profile', 'unknown_task', 'maintenance_error', 'recovery_budget_exhausted']) codes.add(`quarantined.${t}`);
    codes.delete('quarantined.');
    expect([...codes].sort()).toEqual(REASONS.map(([r]) => r).sort());
    const e = await Engine.open(db);
    expect(await e.one('select ripresa_v1.explain($1) as v', ['00000000-0000-4000-8000-000000000999'])).toEqual({ v: null });
  });
});

/** Design 2.5's precedence pairs, two causes at once, with the coordinator's OI-14 amendments. */
const PAIRS: Array<[string, string, Build, Check?]> = [
  ['sleep for 0, then a failure with a one-hour retry', 'scheduled.retry', async (e) => {
    const id = await e.enqueue('q', 'job', {}, { max_attempts: 3, retry: { kind: 'fixed', delay_ms: HOUR } });
    expect((await e.sleep(await e.claimOne(), 1, 'nap', { delayMs: 0 })).status).toBe('suspended');
    expect((await e.fail(await e.claimOne())).status).toBe('retry_scheduled');
    return id;
  }, (v) => expect(v.facts).toMatchObject({ attempt: 2, failures: 1, outcome: 'failed' })],
  ['a failure retried at once, then a sleep for an hour', 'scheduled.sleep', async (e) => {
    const id = await e.enqueue('q', 'job', {}, { max_attempts: 3, retry: { kind: 'fixed', delay_ms: 0 } });
    await e.fail(await e.claimOne());
    await e.sleep(await e.claimOne(), 1, 'nap', { delayMs: HOUR });
    return id;
  }],
  ['a failure, then continue_as_new with a delay', 'scheduled.continued', async (e) => {
    const id = await e.enqueue('q', 'job', {}, { max_attempts: 3, retry: { kind: 'fixed', delay_ms: 0 } });
    await e.fail(await e.claimOne());
    await continueAsNew(e, await e.claimOne(), {}, { delay_ms: 60_000 });
    return id;
  }],
  ['a retry due but not promoted, and a passed total deadline', 'scheduled.past_deadline', async (e) => {
    const id = await e.enqueue('q', 'job', {}, { max_attempts: 3, retry: { kind: 'fixed', delay_ms: 10_000 }, deadlines: { total_ms: 30_000 } });
    await e.fail(await e.claimOne());
    await e.advance(31_000);
    return id;
  }, (v) => expect(v.facts).toMatchObject({ deadline: 'total' })],
  ['a sleep over but not promoted', 'scheduled.overdue', async (e) => {
    const id = await e.enqueue('q', 'job', {});
    await e.sleep(await e.claimOne(), 1, 'nap', { delayMs: 1_000 });
    await e.advance(2_000);
    return id;
  }],
  ['a passed start deadline, a paused queue and a serving worker', 'ready.past_deadline', async (e) => {
    await register(e, WORKER_A);
    const id = await e.enqueue('q', 'job', {}, { deadlines: { start_ms: 1_000 } });
    await e.putQueue('q', { paused: true });
    await e.advance(2_000);
    return id;
  }, (v) => expect(v.facts).toMatchObject({ queue_paused: true })],
  ['a paused queue and a full limit', 'ready.queue_paused', async (e) => {
    const id = await behindFullLimit(e);
    await e.putQueue('q', { paused: true });
    return id;
  }],
  ['a full limit, a serving worker and nothing ahead', 'ready.limit_full', async (e) => {
    await register(e, WORKER_A);
    return behindFullLimit(e);
  }],
  ['a full limit and no worker', 'ready.limit_full', behindFullLimit],
  ['no worker and tasks ahead', 'ready.no_worker', async (e) => {
    await e.enqueue('q', 'job', {});
    await e.advance(1);
    return e.enqueue('q', 'job', {});
  }, (v) => expect(v.facts).toMatchObject({ live_workers: 0, versions: [] })],
  ['only a draining worker registers its version', 'ready.no_worker', async (e) => {
    await register(e, WORKER_A);
    await e.query('select ripresa_v1.heartbeat_worker($1, true)', [WORKER_A]);
    return e.enqueue('q', 'job', {});
  }, (v) => expect(v.facts).toMatchObject({ live_workers: 0 })],
  ['1,000 live registrations of the queue before the one that serves it', 'ready.worker_unknown', async (e) => {
    await register(e, WORKER_A);
    await e.advance(1);
    await e.query(`select ripresa_v1.register_worker(gen_random_uuid(), '{"queues": ["q"], "capabilities": [{"task": "job", "version": 9}]}') from generate_series(1, 1000)`);
    return e.enqueue('q', 'job', {});
  }],
  ['a serving worker and 1,001 tasks ahead', 'ready.behind', async (e) => {
    await register(e, WORKER_A);
    await enqueueAt(e, 1001);
    await e.advance(1);
    return e.enqueue('q', 'job', {});
  }, (v) => expect(v.facts).toEqual({ ahead: { count: 1000, capped: true }, live_workers: 1 })],
  ['held, its start deadline passed', 'held.past_deadline', async (e) => {
    const id = await held(e, { deadlines: { start_ms: 1_000 } });
    await e.advance(1_001);
    return id;
  }],
  ['held behind a removed limit, its total deadline passed', 'held.past_deadline', async (e) => {
    const id = await held(e, { deadlines: { total_ms: 1_000 } });
    await e.putQueue('q', { max_running: null });
    await e.advance(1_001);
    return id;
  }, (v) => expect(v.facts).toMatchObject({ deadline: 'total' })],
  ['a lost lease and a pending cancellation', 'running.lease_expired', async (e) => {
    const id = await e.enqueue('q', 'job', {});
    await e.claimOne();
    await e.cancel(id);
    await e.advance(LEASE + 1);
    return id;
  }, (v) => expect(v.facts).toMatchObject({ will: 'cancel' })],
  ['a lost lease and a passed total deadline', 'running.lease_expired', async (e) => {
    const id = await e.enqueue('q', 'job', {}, { deadlines: { total_ms: 5_000 } });
    await e.claimOne();
    await e.advance(LEASE + 1);
    return id;
  }, (v) => expect(v.facts).toMatchObject({ will: 'fail' })],
  ['a cancellation due and a passed total deadline', 'running.cancel_due', async (e) => (await cancelDue(e, { deadlines: { total_ms: 5_000 } })).task_id],
  ['a passed total and run deadline', 'running.past_deadline', async (e) => {
    const id = await e.enqueue('q', 'job', {}, { deadlines: { total_ms: 1_000, run_ms: 1_000 } });
    await e.claimOne();
    await e.advance(1_001);
    return id;
  }, (v) => expect(v.facts).toMatchObject({ deadline: 'total' })],
  ['a passed run and progress deadline', 'running.past_deadline', async (e) => {
    const id = await e.enqueue('q', 'job', {}, { deadlines: { run_ms: 1_000, progress_ms: 1_000 } });
    await e.claimOne();
    await e.advance(1_001);
    return id;
  }, (v) => expect(v.facts).toMatchObject({ deadline: 'run' })],
  ['a pending cancellation not yet due and a passed progress deadline', 'running.past_deadline', async (e) => {
    const id = await e.enqueue('q', 'job', {}, { deadlines: { progress_ms: 1_000 } });
    await e.claimOne();
    await e.cancel(id);
    await e.advance(1_001);
    return id;
  }, (v) => expect(v.facts).toMatchObject({ deadline: 'progress' })],
  ['waiting, its wait overdue and its total deadline passed', 'waiting.past_deadline', async (e) => {
    const id = await e.enqueue('q', 'job', {}, { deadlines: { total_ms: 5_000 } });
    await receive(e, await e.claimOne(), 1, 'r', 'topic', 1_000);
    await e.advance(6_000);
    return id;
  }],
  ['waiting on a message, its wait overdue', 'waiting.overdue', async (e) => {
    const id = await e.enqueue('q', 'job', {});
    await receive(e, await e.claimOne(), 1, 'r', 'topic', 1_000);
    await e.advance(1_001);
    return id;
  }],
  ['a lost lease on a task allowed one attempt with retry: none, after its first loss', 'ready.next', async (e) => {
    await register(e, WORKER_A);
    const id = await e.enqueue('q', 'job', {}, { max_attempts: 1, retry: { kind: 'none' } });
    await e.claimOne();
    await lose(e);
    return id;
  }, (v) => expect(v.facts).toMatchObject({ entered_by: 'lost' })],
  ['a lost lease on a task allowed one attempt with retry: none, after a later loss', 'scheduled.recovery', async (e) => {
    const id = await e.enqueue('q', 'job', {}, { max_attempts: 1, retry: { kind: 'none' } });
    await e.claimOne();
    await lose(e);
    await e.claimOne();
    await lose(e);
    return id;
  }, (v) => expect(v.facts).toMatchObject({ losses: 2, retry_at: '2030-01-01T00:00:21.002000Z' })],
  ['the loss that exhausts the recovery budget', 'quarantined.recovery_budget_exhausted', async (e) => {
    await e.putQueue('q', { default_max_losses: 2 });
    const id = await e.enqueue('q', 'job', {});
    await e.claimOne();
    await lose(e);
    await e.claimOne();
    await lose(e);
    return id;
  }, (v) => expect(v.facts).toMatchObject({ losses: 2, max_losses: 2 })],
  ['a lost lease, then a handler failure retried in an hour', 'scheduled.retry', async (e) => {
    const id = await e.enqueue('q', 'job', {}, { max_attempts: 3, retry: { kind: 'fixed', delay_ms: HOUR } });
    await e.claimOne();
    await lose(e);
    await e.fail(await e.claimOne());
    return id;
  }, (v) => expect(v.facts).toMatchObject({ attempt: 2, failures: 1, outcome: 'failed' })],
  ['a failure while a cancellation was pending', 'cancelled.at_end', async (e) => {
    const id = await e.enqueue('q', 'job', {}, { max_attempts: 3 });
    const l = await e.claimOne();
    await e.cancel(id);
    await e.fail(l);
    return id;
  }, (v) => expect(v.facts).toMatchObject({ outcome: 'failed' })],
  ['a release while a cancellation was pending', 'cancelled.at_end', async (e) => {
    const id = await e.enqueue('q', 'job', {});
    const l = await e.claimOne();
    await e.cancel(id);
    await e.release(l);
    return id;
  }, (v) => expect(v.facts).toMatchObject({ outcome: 'released' })],
  ['a cascade, then an admin cancel attempt', 'cancelled.cascade', async (e) => {
    const child = await cascaded(e);
    await e.advance(1);
    expect(await e.cancel(child)).toBe('already_finished');
    return child;
  }],
];

test.describe('explain: precedence pairs', () => {
  for (const [pair, reason, build, check] of PAIRS) {
    test(`${pair}: ${reason}`, async ({ db }) => {
      const e = await Engine.open(db);
      const v = await explain(e, await build(e));
      expect(v.reason, JSON.stringify(v)).toBe(reason);
      check?.(v, e);
    });
  }
});

test.describe("explain: Astra's journal fixtures", () => {
  test('a sleep for 0 then a one-hour retry is the retry, though the last checkpoint is the sleep', async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {}, { max_attempts: 3, retry: { kind: 'fixed', delay_ms: HOUR } });
    await e.sleep(await e.claimOne(), 1, 'nap', { delayMs: 0 });
    await e.fail(await e.claimOne());
    expect((await e.one<{ d: { sleep: unknown } }>('select ripresa_v1.task_detail($1) as d', [id])).d.sleep).toMatchObject({ name: 'nap' });
    expect(await explain(e, id)).toMatchObject({ reason: 'scheduled.retry', next: { what: 'retry', at: '2030-01-01T01:00:00.000000Z' } });
  });

  test('a ready head behind a full slot, with a serving worker and nothing ahead: the claim parks it', async ({ db }) => {
    const e = await Engine.open(db);
    await register(e, WORKER_A);
    const id = await behindFullLimit(e);
    expect(await explain(e, id)).toMatchObject({ reason: 'ready.limit_full', next: { what: 'park' } });
    // One head it couldn't take: no rows (the give-up row comes after 100, below).
    expect(await e.claim()).toEqual([]);
    expect(await explain(e, id)).toMatchObject({ state: 'held', reason: 'held.concurrency' });
  });

  test("100 such heads, and the claim's give-up row", async ({ db }) => {
    const e = await Engine.open(db);
    await register(e, WORKER_A);
    await e.putQueue('q', { max_running: 1 });
    await e.enqueue('q', 'job', {});
    await e.advance(1);
    await enqueueAt(e, 100);
    await e.claimOne();
    const ids = (await e.query<{ id: string }>("select id from ripresa.tasks where state = 'ready' order by id")).map((r) => r.id);
    expect(ids).toHaveLength(100);
    const before = await Promise.all(ids.map((id) => explain(e, id)));
    expect(new Set(before.map((v) => v.reason))).toEqual(new Set(['ready.limit_full']));
    const give = await e.claim();
    expect(give).toEqual([expect.objectContaining({ task_id: null, more: true })]);
    const after = [];
    for (const id of ids) after.push(await explain(e, id));
    expect(new Set(after.map((v) => v.reason))).toEqual(new Set(['held.concurrency']));
    expect(after[0]?.facts).toMatchObject({ held: { count: 100, capped: false } });
  });

  test('a ready head past its start deadline, failed by the claim', async ({ db }) => {
    const e = await Engine.open(db);
    await register(e, WORKER_A);
    const id = await e.enqueue('q', 'job', {}, { deadlines: { start_ms: 1_000 } });
    await e.advance(1_001);
    expect(await explain(e, id)).toMatchObject({ reason: 'ready.past_deadline', facts: { deadline: 'start' } });
    expect(await e.claim()).toEqual([]);
    expect(await explain(e, id)).toMatchObject({ state: 'failed', reason: 'failed.deadline', facts: { deadline: 'start' } });
  });
});

test('resume then cancel: the enforced cancellation is read from the current attempt, never tasks.error, which resume keeps', async ({ db }) => {
  const e = await Engine.open(db);
  const l = await cancelDue(e);
  await e.tick();
  const id = l.task_id;
  expect(await explain(e, id)).toMatchObject({ reason: 'cancelled.enforced' });
  await e.advance(1);
  expect((await e.one<{ s: string }>('select ripresa_v1.resume($1) as s', [id])).s).toBe('resumed');
  expect((await e.task(id)).error).toMatchObject({ type: 'cancel_enforced' });
  await register(e, WORKER_A);
  const resumed = await explain(e, id);
  expect(resumed).toMatchObject({ reason: 'ready.next', facts: { entered_by: 'resume', resumed: { at: '2030-01-01T00:00:10.002000Z' } } });
  await e.advance(1);
  expect(await e.cancel(id)).toBe('cancelled');
  expect(await explain(e, id)).toMatchObject({ reason: 'cancelled.requested' });
  // Resumed again, claimed, and cancelled at the request: its worker acknowledged it.
  await e.advance(1);
  await e.one('select ripresa_v1.resume($1)', [id]);
  const again = await e.claimOne();
  await e.cancel(id);
  await e.acknowledgeCancel(again);
  expect((await e.task(id)).error).toMatchObject({ type: 'cancel_enforced' });
  expect(await explain(e, id)).toMatchObject({ reason: 'cancelled.acknowledged' });
});

const RETURNED = `select coalesce(sum(pg_stat_get_xact_tuples_returned(c.oid)), 0)::bigint as n
                    from pg_class as c where c.relnamespace = 'ripresa'::regnamespace and c.relkind = 'i'`;

/** The index entries one call returns from ripresa's indexes, nested statements included (cli/budget.e2e.ts). */
async function entriesRead(s: pg.Client, sql: string): Promise<number> {
  await s.query('begin');
  try {
    const before = Number((await s.query<{ n: string }>(RETURNED)).rows[0]?.n);
    await s.query(sql);
    return Number((await s.query<{ n: string }>(RETURNED)).rows[0]?.n) - before;
  } finally {
    await s.query('rollback');
  }
}

test('the budget: every probe bounded, within cli_scan_rows() on a large database (1,000 registrations, 1,001 tasks ahead, 1,001 open children, 1,001 held, 1,001 running), each statement by index', { timeout: 300_000 }, async ({ db }) => {
  const e = await Engine.open(db);
  const s = e.client;
  // 999 live registrations of the queue that don't serve it, then the one that does, seen last.
  await s.query(`select ripresa_v1.register_worker(gen_random_uuid(), '{"queues": ["q"], "capabilities": [{"task": "job", "version": 9}]}') from generate_series(1, 999)`);
  await e.advance(1);
  await register(e, WORKER_A, [...CAPS, { task: 'parent', version: 1 }], ['q', 'p', 'h', 'r']);
  // A ready task behind 1,001 others.
  await enqueueAt(e, 1001);
  await e.advance(1);
  const behind = await e.enqueue('q', 'job', {});
  // A parent waiting for 1,000 of its 1,001 open children.
  await e.enqueue('p', 'parent', {});
  const p = await e.claimOne('p', { caps: [{ task: 'parent', version: 1 }], leaseMs: HOUR });
  await s.query(`select ripresa_v1.spawn($1, $2, $3, g, 'c' || g, 'job', '{}', '{"queue": "c"}') from generate_series(1, 1001) as g`, [p.task_id, p.epoch, p.lease_token]);
  const children = (await e.query<{ id: string }>('select id from ripresa.tasks where parent_id = $1 order by id limit 1000', [p.task_id])).map((r) => r.id);
  expect((await waitTasks(e, p, 1002, 'w', children, 'all')).status).toBe('waiting');
  // 1,001 tasks held behind a queue's limit of one.
  await e.putQueue('h', { max_running: 1 });
  await e.enqueue('h', 'job', {});
  await e.claimOne('h');
  await e.query("select ripresa_v1.enqueue('h', 'job', '{}') from generate_series(1, 1001)");
  const [heldOne] = await e.query<{ id: string }>("select id from ripresa.tasks where state = 'held' limit 1");
  // 1,001 running tasks past their run deadline, for the running job's probe.
  await e.query(`select ripresa_v1.enqueue('r', 'job', '{}', '{"deadlines": {"run_ms": 1000}}') from generate_series(1, 1001)`);
  await e.claim('r', { limit: 1000 });
  await e.claim('r', { limit: 1 });
  const [running] = await e.query<{ id: string }>("select id from ripresa.tasks where state = 'running' and queue = 'r' limit 1");
  await e.advance(1_001);

  const calls: Array<[string, string]> = [
    [behind, 'ready.behind'], [p.task_id, 'waiting.children'], [heldOne?.id ?? '', 'held.concurrency'], [running?.id ?? '', 'running.past_deadline'],
  ];
  const reads: Record<string, number[]> = {};
  for (const stats of ['stale', 'fresh']) {
    if (stats === 'fresh') await s.query('analyze ripresa.tasks, ripresa.workers, ripresa.leases, ripresa.waits, ripresa.flow_slots, ripresa.audit, ripresa.attempts');
    for (const [id, reason] of calls) {
      const v = await explain(e, id);
      expect(v.reason, JSON.stringify(v)).toBe(reason);
      const sql = `select ripresa_v1.explain('${id}')`;
      (reads[reason] ??= []).push(await entriesRead(s, sql));
      const plans = await statementPlans(s, sql);
      expect(planProblems(plans, 1_001).map((x) => `${reason}, ${stats} statistics: ${x}`)).toEqual([]);
    }
  }
  console.log(`explain: index entries read a call, stale then fresh statistics: ${JSON.stringify(reads)}`);
  expect((await explain(e, behind)).facts).toMatchObject({ ahead: { count: 1000, capped: true }, live_workers: 1000 });
  expect((await explain(e, p.task_id)).facts).toMatchObject({ open: { count: 1000, capped: true }, children: 1000 });
  expect((await explain(e, heldOne?.id ?? '')).facts).toMatchObject({ held: { count: 1000, capped: true } });
  expect((await explain(e, running?.id ?? '')).facts).toMatchObject({ lag: { job: 'running', capped: true } });
  const limit = (await e.one<{ n: number }>('select ripresa.cli_scan_rows() as n')).n;
  for (const [reason, n] of Object.entries(reads)) for (const x of n) expect(x, reason).toBeLessThanOrEqual(limit);
  // The registration cap itself: 1,000 non-serving live registrations newer than the serving one.
  await e.advance(1);
  await s.query(`select ripresa_v1.register_worker(gen_random_uuid(), '{"queues": ["q"], "capabilities": [{"task": "job", "version": 9}]}') from generate_series(1, 1000)`);
  expect((await explain(e, behind)).reason).toBe('ready.worker_unknown');
});

test('the canary: no payload, header, result, checkpoint value or error field beyond the value-free ones reaches the verdict', async ({ db }) => {
  const e = await Engine.open(db);
  const CANARY = 'canary-7d1f0c';
  const opts = { headers: { trace: CANARY }, max_attempts: 3, retry: { kind: 'fixed', delay_ms: HOUR } };
  const ids: string[] = [];
  const make = async () => {
    const id = await e.enqueue('q', 'job', { secret: CANARY }, opts);
    ids.push(id);
    return id;
  };
  // A retry whose error carries the canary in fields that aren't value-free, and a long message.
  await make();
  let l = await e.claimOne();
  await e.putCheckpoint(l, 1, 'step', 'charge', { ok: { card: CANARY } });
  await e.fail(l, { type: 'Boom', message: `${'x'.repeat(600)}`, detail: CANARY, kind: { v: CANARY }, seq: CANARY });
  // A success with the canary in its result.
  await make();
  l = await e.claimOne();
  await e.putCheckpoint(l, 1, 'step', 'charge', { ok: { card: CANARY } });
  await e.complete(l, { card: CANARY });
  // A quarantine whose error holds it beside its value-free fields.
  await make();
  l = await e.claimOne();
  await e.quarantine(l, { type: 'nondeterminism', message: 'diverged', seq: 1, kind: 'step', name: 'charge', expected: CANARY, got: { v: CANARY } });
  // A running one with a checkpoint, a waiting one with a message queued, a failed one.
  await make();
  l = await e.claimOne();
  await e.putCheckpoint(l, 1, 'step', 'charge', { ok: { card: CANARY } });
  await make();
  l = await e.claimOne();
  await receive(e, l, 1, 'r', 'topic');
  await e.query("select ripresa_v1.send($1::jsonb, 'other', $2::jsonb)", [JSON.stringify({ task_id: l.task_id }), JSON.stringify({ v: CANARY })]);
  await make();
  await e.fail(await e.claimOne(), { type: 'Boom', message: 'm', extra: CANARY }, false);
  for (const id of ids) {
    const v = await explain(e, id);
    expect(JSON.stringify(v), v.reason).not.toContain(CANARY);
  }
  const retry = await explain(e, ids[0] ?? '');
  expect(retry.reason).toBe('scheduled.retry');
  expect(String(retry.facts.error_message)).toHaveLength(500);
  expect((await explain(e, ids[2] ?? '')).facts).toEqual({ seq: 1, kind: 'step', name: 'charge', error_message: 'diverged' });
});

test('access: an observer and an administrator may call explain, a producer and a worker may not', async ({ db }) => {
  const e = await Engine.open(db);
  const id = await e.enqueue('q', 'job', {});
  await withRoles(db, ['producer', 'worker', 'observer', 'administrator'], async (roles) => {
    await db.query('select * from ripresa_v1.configure_grants($1)', [
      JSON.stringify({ producer: [roles.producer], worker: [roles.worker], observer: [roles.observer], administrator: [roles.administrator] }),
    ]);
    const s = await db.session();
    for (const role of ['producer', 'worker', 'observer', 'administrator'] as const) {
      await s.query(`set session authorization ${quoteIdent(roles[role] ?? '')}`);
      const error = await sqlError(s.query('select ripresa_v1.explain($1) as v', [id]));
      expect({ role, code: error?.code ?? null }).toEqual({ role, code: role === 'producer' || role === 'worker' ? '42501' : null });
      if (!error) expect((await s.query<{ v: Verdict }>('select ripresa_v1.explain($1) as v', [id])).rows[0]?.v.reason).toBe('ready.no_worker');
      await s.query('reset session authorization');
    }
    expect(await db.query("select role from ripresa.role_functions where signature = 'explain(uuid)' order by role")).toEqual([
      { role: 'administrator' }, { role: 'observer' },
    ]);
  });
});
