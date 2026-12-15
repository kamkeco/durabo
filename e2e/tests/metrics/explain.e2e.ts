// durabo_v1.explain(task) (E18 round 2, contract "Observability (E18)", design 2.5): one verdict on
// why a task is where it is and what happens next, chosen from the task's row and its current
// attempt in the order the engine acts (what tick or the next claim does first, then entered_by,
// then whether anything can take it now), never from a surviving checkpoint. One test per reason,
// every precedence pair of 2.5 (with the coordinator's OI-14 amendments), Astra's journal
// fixtures, resume then cancel, the budget and plans, the canary and access. Every case is built
// through the API on the clock fixture.

import { readFileSync } from 'node:fs';
import { join } from 'node:path';

import pg from 'pg';

import { ADMIN_URL, SQL_DIR } from '../../fixtures/db.ts';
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
  return (await e.one<{ v: Verdict }>('select durabo_v1.explain($1) as v', [id])).v;
}

/** Registers a live worker of `queues` serving `caps`. */
async function register(e: Engine, id: string, caps: unknown = CAPS, queues = ['q']): Promise<void> {
  await e.query('select durabo_v1.register_worker($1, $2)', [id, JSON.stringify({ queues, capabilities: caps, sdk: 'test-sdk', host: 'host-1' })]);
}

/** The lease runs out and tick reaps it. */
async function lose(e: Engine): Promise<void> {
  await e.advance(LEASE + 1);
  await e.tick();
}

async function enqueueAt(e: Engine, n: number, options: Record<string, unknown> = {}): Promise<void> {
  await e.query("select durabo_v1.enqueue('q', 'job', '{}', $2) from generate_series(1, $1)", [n, JSON.stringify(options)]);
}

/** A held task: the queue's limit of one taken by a running task, then an enqueue the limit holds. */
async function held(e: Engine, options: Record<string, unknown> = {}): Promise<string> {
  await e.putQueue('q', { max_running: 1 });
  await e.enqueue('q', 'job', {});
  await e.claimOne();
  return e.enqueue('q', 'job', {}, options);
}

/**
 * A task held by a rate limit: the queue's own (key null) or key `key`'s, 1 a second with burst 1.
 * Two enqueued: the claim starts the first with the one token and parks the second on the bucket,
 * whose next token, and so its admission, is due a second later.
 */
async function rateHeld(e: Engine, key: string | null = null): Promise<string> {
  await e.putQueue('q', key === null ? { rate_limit: 1, rate_burst: 1 } : { rate_limit_per_key: 1, rate_burst_per_key: 1 });
  const options = key === null ? {} : { concurrency_key: key };
  await e.enqueue('q', 'job', {}, options);
  const id = await e.enqueue('q', 'job', {}, options);
  expect((await e.claim('q', { limit: 2 })).map((c) => c.task_id)).not.toContain(id);
  return id;
}

/** What explain says of a task rateHeld made, the bucket's facts but its scope. */
const RATE_HELD = {
  rate_limit: 1, rate_interval_ms: 1000, rate_burst: 1, tokens: 0, next_token_at: '2030-01-01T00:00:01.000000Z', held: { count: 1, capped: false },
};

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
    await e.query("update durabo.tasks set entered_by = 'c' where id = $1", [id]);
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
    await e.query(`select durabo_v1.register_worker(gen_random_uuid(), '{"queues": ["q"], "capabilities": [{"task": "other", "version": 1}]}') from generate_series(1, 1000)`);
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
  ['held.rate_limit', async (e) => {
    const id = await rateHeld(e);
    await e.advance(250);
    return id;
  }, (v) => {
    expect(v.facts).toEqual({ limit: 'queue', key: null, ...RATE_HELD });
    expect(v.next).toEqual({ at: '2030-01-01T00:00:01.000000Z', what: 'admit', actions: ['raise_limit', 'cancel'] });
  }],
  ['held.rate_removed', async (e) => {
    const id = await rateHeld(e);
    await e.putQueue('q', { rate_limit: null });
    await e.advance(500);
    return id;
  }, (v) => {
    expect(v.facts).toEqual({ limit: 'queue', key: null, waiting_ms: 500 });
    expect(v.next).toEqual({ at: null, what: 'admit', actions: ['run_tick'] });
  }],
  ['held.limit_removed', async (e) => {
    const id = await held(e);
    await e.putQueue('q', { max_running: null });
    await e.advance(500);
    return id;
  }, (v) => {
    expect(v.facts).toEqual({ waiting_ms: 500 });
    expect(v.message).toContain('The concurrency limit it waits for was removed');
  }],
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
    await e.query('delete from durabo.waits where task_id = $1', [id]);
    return id;
  }],
  ...['nondeterminism', 'undecodable_checkpoint', 'value_profile', 'unknown_task'].map((type): [string, Build, Check] => [`quarantined.${type}`, async (e) => {
    const id = await e.enqueue('q', 'job', {});
    expect(await e.quarantine(await e.claimOne(), { type, message: 'diverged', seq: 3, kind: 'step', name: 'charge' })).toBe('quarantined');
    return id;
  }, (v) => expect(v.facts).toEqual({ seq: 3, kind: 'step', name: 'charge', error_message: 'diverged' })]),
  ['quarantined.maintenance_error', async (e) => {
    const id = await e.enqueue('q', 'job', {});
    expect((await e.one<{ s: string }>("select durabo.quarantine_row($1, 'waits', 'XX000', 'the job raised', durabo.now()) as s", [id])).s).toBe('quarantined');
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
    await e.query('delete from durabo.audit where task_id = $1', [id]);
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
    expect(await e.one('select durabo_v1.explain($1) as v', ['00000000-0000-4000-8000-000000000999'])).toEqual({ v: null });
  });
});

// E18 Done-when 3 (the 1.0 re-audit's G1): a task a rate bucket holds was explained as
// held.limit_removed, "the concurrency limit it waits for was removed", since a bucket's id is no
// flow_keys row. Its own reason, the bucket's scope, settings and due time, for a queue's rate (in
// REASONS) and a key's; a removed rate is its own reason until tick's flow job releases the task.
test.describe('explain: a task held by a rate limit', () => {
  test("a key's rate: held.rate_limit, the key's bucket, its settings and its due admission", async ({ db }) => {
    const e = await Engine.open(db);
    const id = await rateHeld(e, 'k');
    const v = await explain(e, id);
    expect(v.reason, JSON.stringify(v)).toBe('held.rate_limit');
    expect(v.facts).toEqual({ limit: 'key', key: 'k', ...RATE_HELD });
    expect(v.next).toEqual({ at: '2030-01-01T00:00:01.000000Z', what: 'admit', actions: ['raise_limit', 'cancel'] });
    expect(v.message).toContain("key's rate limit (1 per 1000 ms, burst 1)");
    // At the due time tick's flow job admits it, and the claim after starts it.
    await e.advance(1_000);
    await e.tick();
    expect((await explain(e, id)).state).toBe('ready');
    expect((await e.claim('q', { limit: 2 })).map((c) => c.task_id)).toEqual([id]);
  });

  test("a queue's and a key's rate on one queue: the bucket that holds the task is the one explained", async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { rate_limit: 10, rate_burst: 10, rate_limit_per_key: 1, rate_interval_ms_per_key: 60_000, rate_burst_per_key: 1 });
    await e.enqueue('q', 'job', {}, { concurrency_key: 'k' });
    const id = await e.enqueue('q', 'job', {}, { concurrency_key: 'k' });
    expect((await e.claim('q', { limit: 2 })).map((c) => c.task_id)).not.toContain(id);
    const v = await explain(e, id);
    expect(v.reason, JSON.stringify(v)).toBe('held.rate_limit');
    expect(v.facts).toMatchObject({ limit: 'key', key: 'k', rate_limit: 1, rate_interval_ms: 60_000, rate_burst: 1, tokens: 0 });
  });

  test("a removed rate: held.rate_removed until tick's flow job releases the task, then ready", async ({ db }) => {
    const e = await Engine.open(db);
    const id = await rateHeld(e, 'k');
    await e.putQueue('q', { rate_limit_per_key: null });
    const v = await explain(e, id);
    expect(v.reason, JSON.stringify(v)).toBe('held.rate_removed');
    expect(v.facts).toEqual({ limit: 'key', key: 'k', waiting_ms: 0 });
    await e.tick();
    expect((await explain(e, id)).state).toBe('ready');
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
    await e.query('select durabo_v1.heartbeat_worker($1, true)', [WORKER_A]);
    return e.enqueue('q', 'job', {});
  }, (v) => expect(v.facts).toMatchObject({ live_workers: 0 })],
  ['1,000 live registrations of the queue before the one that serves it', 'ready.worker_unknown', async (e) => {
    await register(e, WORKER_A);
    await e.advance(1);
    await e.query(`select durabo_v1.register_worker(gen_random_uuid(), '{"queues": ["q"], "capabilities": [{"task": "job", "version": 9}]}') from generate_series(1, 1000)`);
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

/**
 * The independent review's findings (B1, B2, S1), each failing before its fix: a worker's
 * deadline_exceeded error leaking into the verdict, a decision on any 50 of a task's audit rows,
 * and a surviving checkpoint taken for the current sleep.
 */
test.describe('explain: review fixes (E18 round 2 review: B1, B2, S1)', () => {
  test("B1: a deadline_exceeded error a worker wrote shows only the engine's deadline names; a structured, oversized or unknown one is unknown, in the facts and the message, to an administrator", async ({ db }) => {
    const e = await Engine.open(db);
    const SECRET = 'explain-b1-canary';
    const deadlines: unknown[] = [{ secret: SECRET, padding: 'x'.repeat(1_000) }, `${SECRET}-${'y'.repeat(1_000)}`, [SECRET], 42, 'run'];
    const ids: string[] = [];
    for (const deadline of deadlines) {
      ids.push(await e.enqueue('q', 'job', {}));
      expect((await e.fail(await e.claimOne(), { type: 'deadline_exceeded', message: 'handler failure', deadline }, false)).status).toBe('failed');
    }
    // A cascade's reason the same way: a worker's error of type cancelled, kept by resume, then a
    // cancel whose audit row is gone (as cancelled.other's case), so the cascade's branch reads it.
    const cascade = await e.enqueue('q', 'job', {});
    ids.push(cascade);
    expect((await e.fail(await e.claimOne(), { type: 'cancelled', message: 'handler failure', reason: { secret: SECRET } }, false)).status).toBe('failed');
    await e.advance(1);
    expect((await e.one<{ s: string }>('select durabo_v1.resume($1) as s', [cascade])).s).toBe('resumed');
    await e.advance(1);
    expect(await e.cancel(cascade)).toBe('cancelled');
    await e.query("delete from durabo.audit where task_id = $1 and action = 'cancel'", [cascade]);

    // Read as an administrator alone, the role that sees errors but no values.
    const verdicts = await withRoles(db, ['administrator'], async (roles) => {
      await db.query('select * from durabo_v1.configure_grants($1)', [JSON.stringify({ administrator: [roles.administrator] })]);
      const s = await db.session();
      await s.query(`set session authorization ${quoteIdent(roles.administrator ?? '')}`);
      const out: Verdict[] = [];
      for (const id of ids) out.push((await s.query<{ v: Verdict }>('select durabo_v1.explain($1) as v', [id])).rows[0]?.v as Verdict);
      await s.query('reset session authorization');
      return out;
    });
    for (const v of verdicts) {
      expect(JSON.stringify(v), v.reason).not.toContain(SECRET);
      expect(v.message.length, v.message).toBeLessThan(120);
    }
    for (const v of verdicts.slice(0, 4)) {
      expect(v).toMatchObject({ reason: 'failed.deadline', facts: { deadline: null }, message: expect.stringContaining('its unknown deadline') });
    }
    expect(verdicts[4]).toMatchObject({ reason: 'failed.deadline', facts: { deadline: 'run' }, message: expect.stringContaining('its run deadline') });
    expect(verdicts[5]).toMatchObject({ reason: 'cancelled.cascade', facts: { reason: null } });
  });

  test('B2: 51 audit rows from 26 cancels and 25 resumes: the current event decides (the last cancel, no stale resume), read as one audit entry; task_detail still lists 50', async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {});
    const cancel = async (who: string) => (await e.one<{ s: string }>('select durabo_v1.cancel($1, $2) as s', [id, JSON.stringify({ on_behalf_of: who })])).s;
    const resume = async () => (await e.one<{ s: string }>('select durabo_v1.resume($1) as s', [id])).s;
    expect(await cancel('first-actor')).toBe('cancelled');
    for (let i = 0; i < 25; i++) {
      await e.advance(1);
      expect(await resume()).toBe('resumed');
      await e.advance(1);
      expect(await cancel(`actor-${i}`)).toBe('cancelled');
    }
    expect(await e.one('select count(*)::int as n from durabo.audit where task_id = $1', [id])).toEqual({ n: 51 });
    const v = await explain(e, id);
    expect(v, JSON.stringify(v)).toMatchObject({
      reason: 'cancelled.requested',
      facts: { on_behalf_of: 'actor-24', at: '2030-01-01T00:00:00.050000Z' },
      message: expect.stringContaining('2030-01-01T00:00:00.050000Z'),
    });
    expect(v.facts).not.toHaveProperty('resumed');
    // The call's reads (round 5), first as the suite runs it: a horizon held anywhere (another
    // worker's open transaction id) keeps the index entries of the task row's 51 transitions from
    // being marked dead, and every lookup of the row passes over them (contract "Operator reads
    // (E19)": uncounted until vacuum). So the bound is read against the row's own versions, V; then,
    // vacuumed, V is 1 and the original 10 holds as before. The held cases are measured below.
    const sql = `select durabo_v1.explain('${id}')`;
    const asRun = await pointRead(e.client, id, sql);
    console.log(`explain: B2 reads as run ${JSON.stringify(asRun)}`);
    expectPointBound(asRun, 'as run');
    await e.query(VACUUM_BOTH);
    expect(await explain(e, id)).toMatchObject({ reason: 'cancelled.requested', facts: { on_behalf_of: 'actor-24' } });
    const vacuumed = await pointRead(e.client, id, sql);
    expectPointBound(vacuumed, 'vacuumed');
    expect(vacuumed.v, JSON.stringify(vacuumed)).toBe(1);
    expect(await entriesRead(e.client, sql)).toBeLessThanOrEqual(10);
    expect((await e.one<{ d: { audit: unknown[] } }>('select durabo_v1.task_detail($1) as d', [id])).d.audit).toHaveLength(50);

    // Resumed once more: the newest row is that resume.
    await e.advance(1);
    expect(await resume()).toBe('resumed');
    await register(e, WORKER_A);
    expect(await explain(e, id)).toMatchObject({ reason: 'ready.next', facts: { resumed: { at: '2030-01-01T00:00:00.051000Z' } } });
    // Claimed, a request, acknowledged: the request is the current one, not an older cycle's.
    const l = await e.claimOne();
    await e.advance(1);
    expect(await cancel('final-request')).toBe('cancel_requested');
    expect(await e.acknowledgeCancel(l)).toBe('cancelled');
    const acknowledged = await explain(e, id);
    expect(acknowledged, JSON.stringify(acknowledged)).toMatchObject({
      reason: 'cancelled.acknowledged',
      facts: { request: { on_behalf_of: 'final-request', at: '2030-01-01T00:00:00.052000Z' } },
    });
    expect(acknowledged.facts).not.toHaveProperty('resumed');
  });

  test('S1: a sleep for 0 at seq 10, then one for an hour at seq 5: the facts name the current sleep, its step and its wake time', async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {});
    expect((await e.sleep(await e.claimOne(), 10, 'old-high-sequence', { delayMs: 0 })).status).toBe('suspended');
    expect((await e.sleep(await e.claimOne(), 5, 'current-sleep', { delayMs: HOUR })).status).toBe('suspended');
    const v = await explain(e, id);
    expect(v, JSON.stringify(v)).toMatchObject({
      reason: 'scheduled.sleep',
      facts: { step: 'current-sleep', seq: 5, wake_at: '2030-01-01T01:00:00.000000Z' },
      next: { at: '2030-01-01T01:00:00.000000Z' },
      message: 'It sleeps until 2030-01-01T01:00:00.000000Z.',
    });
    // task_detail keeps its own sleep, the highest checkpoint.
    expect((await e.one<{ d: { sleep: unknown } }>('select durabo_v1.task_detail($1) as d', [id])).d.sleep).toMatchObject({ name: 'old-high-sequence', seq: 10 });
  });

  test("S1: a sleep replayed by a later attempt, and one below 1,000 of an earlier attempt's checkpoints: the step is unknown, the wake time still the task's, in a bounded read", { timeout: 120_000 }, async ({ db }) => {
    const e = await Engine.open(db);
    // Cancelled in its sleep (the checkpoint stays), resumed, and the sleep replayed: it suspends
    // again on the stored wake time, but this attempt wrote no checkpoint of its own.
    const replayed = await e.enqueue('q', 'job', {});
    const first = await e.claimOne();
    await e.putCheckpoint(first, 1, 'step', 'a', { ok: null });
    expect(await e.cancel(replayed)).toBe('cancel_requested');
    expect((await e.sleep(first, 2, 'nap', { delayMs: HOUR })).status).toBe('cancelled');
    await e.advance(1);
    expect((await e.one<{ s: string }>('select durabo_v1.resume($1) as s', [replayed])).s).toBe('resumed');
    expect((await e.sleep(await e.claimOne(), 2, 'nap', { delayMs: HOUR })).status).toBe('suspended');
    const v = await explain(e, replayed);
    expect(v, JSON.stringify(v)).toMatchObject({
      reason: 'scheduled.sleep',
      facts: { step: null, seq: null, wake_at: '2030-01-01T01:00:00.000000Z' },
      message: 'It sleeps until 2030-01-01T01:00:00.000000Z; which of its sleeps is unknown.',
    });

    // 1,001 checkpoints of an earlier attempt above the current sleep: the walk stops at 1,000.
    const deep = await e.enqueue('d', 'job', {});
    const l = await e.claimOne('d');
    await e.query("select durabo_v1.put_checkpoint($1, $2, $3, g, 'step', 's' || g, '{\"ok\": null}') from generate_series(2, 1002) as g", [deep, l.epoch, l.lease_token]);
    expect(await e.release(l)).toBe('ok');
    expect((await e.sleep(await e.claimOne('d'), 1, 'low', { delayMs: HOUR })).status).toBe('suspended');
    const capped = await explain(e, deep);
    expect(capped).toMatchObject({ reason: 'scheduled.sleep', facts: { step: null, seq: null, wake_at: expect.stringMatching(/^2030-01-01T01:00:00/) } });
    const reads = await entriesRead(e.client, `select durabo_v1.explain('${deep}')`);
    expect(reads).toBeGreaterThanOrEqual(1_000);
    expect(reads).toBeLessThanOrEqual(1_100);
    expect(planProblems(await statementPlans(e.client, `select durabo_v1.explain('${deep}')`), 1_001)).toEqual([]);
  });

  test("B2 round 2: a cancel queued on the task's row lock behind a resume is the current event, though its audit row's time is the earlier", async ({ db }) => {
    // The database's real clock: an audit row's at is its statement's start, which the queued
    // cancel takes before the resume it then follows.
    const holder = await Engine.openRealClock(db);
    const waiter = await Engine.openRealClock(db);
    const watcher = await Engine.openRealClock(db);
    await waiter.query('set session characteristics as transaction isolation level read committed');
    // A quarantined task: resumable, and in the live table. (A cancelled one is finished, and since
    // the history layout a cancel of a finished task answers from its finished row without a lock
    // (E17, P1, LeaseCall), so nothing can queue behind its resume; the trap needs a live row.)
    const id = await holder.enqueue('q', 'job', {});
    expect(await holder.quarantine(await holder.claimOne(), { type: 'nondeterminism', message: 'diverged' })).toBe('quarantined');
    // The holder takes the row lock through the public API (a producer's send to the quarantined task
    // locks its row, queues the message and audits nothing), the waiter's cancel queues on it, then
    // the holder resumes and commits.
    await holder.query('begin isolation level read committed');
    let pending: Promise<{ s: string }> | undefined;
    try {
      expect(await holder.one<{ status: string }>('select status from durabo_v1.send($1::jsonb, $2, $3::jsonb)', [JSON.stringify({ task_id: id }), 'hold', '1'])).toEqual({ status: 'queued' });
      const pid = await waiter.pid();
      pending = waiter.one<{ s: string }>('select durabo_v1.cancel($1, $2) as s', [id, JSON.stringify({ on_behalf_of: 'queued-canceller' })]);
      let blocked = false;
      for (let i = 0; i < 2_000 && !blocked; i++) {
        blocked = (await watcher.one<{ b: boolean }>('select cardinality(pg_blocking_pids($1)) > 0 as b', [pid])).b;
      }
      expect(blocked, 'the cancel waits on the held row').toBe(true);
      expect((await holder.one<{ s: string }>('select durabo_v1.resume($1) as s', [id])).s).toBe('resumed');
      await holder.query('commit');
    } finally {
      await holder.query('rollback').catch(() => undefined);
    }
    expect((await pending).s).toBe('cancelled');
    // The trap: by the audit's times the resume is the newer row.
    const audit = await watcher.query<{ action: string; on_behalf_of: string | null }>(
      'select action, on_behalf_of from durabo.audit where task_id = $1 order by at, id', [id]);
    expect(audit.map((a) => a.action)).toEqual(['cancel', 'resume']);
    expect(audit[0]?.on_behalf_of).toBe('queued-canceller');
    const v = await explain(watcher, id);
    expect(v, JSON.stringify(v)).toMatchObject({ state: 'cancelled', reason: 'cancelled.requested', facts: { on_behalf_of: 'queued-canceller' } });
    expect(v.facts).not.toHaveProperty('resumed');
    // The other half (coordinator, E17 B3): the cancelled task is now finished, and P1's LeaseCall
    // answers a cancel of a finished task from its finished row without a lock, so a cancel returns
    // at once while a resume of it is in flight (any wait would last until the resume ends, past the
    // lock_timeout).
    expect((await watcher.one<{ place: string }>('select place from durabo_test.tasks where id = $1', [id])).place).not.toBe('active');
    await holder.query('begin isolation level read committed');
    try {
      expect((await holder.one<{ s: string }>('select durabo_v1.resume($1) as s', [id])).s).toBe('resumed');
      await waiter.query("set lock_timeout = '2s'");
      expect((await waiter.one<{ s: string }>('select durabo_v1.cancel($1, $2) as s', [id, JSON.stringify({ on_behalf_of: 'late-canceller' })])).s).toBe('already_finished');
    } finally {
      await holder.query('rollback').catch(() => undefined);
      await waiter.query('reset lock_timeout').catch(() => undefined);
    }
  });

  test('B2 round 2: cancels and resumes in one statement (equal audit times, ids within a millisecond) and rolled-back ones: the last applied is the current event, read as one entry', async ({ db }) => {
    const e = await Engine.openRealClock(db);
    // 60 tasks, each cancelled, then resumed and cancelled 8 times, all in one statement.
    await e.query(`do $$
      declare t uuid; i int; j int;
      begin
        for i in 1 .. 60 loop
          select task_id into t from durabo_v1.enqueue('ties', 'job', '{}');
          perform durabo_v1.cancel(t, '{"on_behalf_of": "initial"}');
          for j in 1 .. 8 loop
            perform durabo_v1.resume(t);
            perform durabo_v1.cancel(t, jsonb_build_object('on_behalf_of', 'last-' || j));
          end loop;
        end loop;
      end $$`);
    const ids = (await e.query<{ id: string }>("select id from durabo_test.tasks where queue = 'ties' order by id")).map((r) => r.id);
    expect(ids).toHaveLength(60);
    const tied = await e.one<{ n: number }>("select count(distinct at)::int as n from durabo.audit where task_id = any ($1::uuid[])", [ids]);
    expect(tied.n).toBe(1);
    const wrong: Verdict[] = [];
    for (const id of ids) {
      const v = await explain(e, id);
      if (v.reason !== 'cancelled.requested' || v.facts.on_behalf_of !== 'last-8' || 'resumed' in v.facts) wrong.push(v);
    }
    expect(wrong, JSON.stringify(wrong[0])).toEqual([]);
    const [first] = ids as [string];
    // The audit read is one primary-key entry of the 17 rows (the task's row, rewritten 17 times in
    // one transaction, has its own index entries to step over, which no audit read adds to).
    const audit = `select coalesce(sum(pg_stat_get_xact_tuples_returned(c.oid)), 0)::bigint as n from pg_class as c
                   where c.oid in ('durabo.audit_pkey'::regclass, 'durabo.audit_task'::regclass)`;
    await e.query('begin');
    try {
      const before = Number((await e.one<{ n: string }>(audit)).n);
      await e.query('select durabo_v1.explain($1)', [first]);
      expect(Number((await e.one<{ n: string }>(audit)).n) - before).toBe(1);
    } finally {
      await e.query('rollback');
    }
    expect(await entriesRead(e.client, `select durabo_v1.explain('${first}')`)).toBeLessThanOrEqual(40);

    // Rolled back, to a savepoint or whole, a resume or cancel changes nothing; a resume then a
    // cancel in one committed transaction leave the cancel; a call that changes nothing audits
    // nothing and leaves the event.
    await e.query('begin');
    await e.query('select durabo_v1.resume($1)', [first]);
    await e.query('savepoint s');
    await e.query("select durabo_v1.cancel($1, '{\"on_behalf_of\": \"rolled-back\"}')", [first]);
    await e.query('rollback to savepoint s');
    expect(await explain(e, first)).toMatchObject({ state: 'ready', facts: { resumed: { actor: expect.any(String) } } });
    await e.query('rollback');
    expect(await explain(e, first)).toMatchObject({ reason: 'cancelled.requested', facts: { on_behalf_of: 'last-8' } });
    expect(await e.cancel(first)).toBe('already_finished');
    expect(await e.one('select durabo_v1.resume($1) as s', [first])).toEqual({ s: 'resumed' });
    expect(await e.one('select durabo_v1.resume($1) as s', [first])).toEqual({ s: 'not_resumable' });
    const resumed = await explain(e, first);
    expect(resumed.facts).toHaveProperty('resumed');
    await e.query('begin');
    await e.query("select durabo_v1.cancel($1, '{\"on_behalf_of\": \"after-resume\"}')", [first]);
    await e.query('commit');
    expect(await explain(e, first)).toMatchObject({ reason: 'cancelled.requested', facts: { on_behalf_of: 'after-resume' } });
  });

  test('B2 round 3: a hot task (5,001 audit rows) among 15,000 unrelated ones, stale then fresh statistics: the current event is one audit_pkey entry, never a walk of audit_task, and only the task\'s own', { timeout: 300_000 }, async ({ db }) => {
    const e = await Engine.open(db);
    const s = e.client;
    const hot = await e.enqueue('hot', 'job', {});
    await e.query("select durabo_v1.cancel($1, '{\"on_behalf_of\": \"initial\"}')", [hot]);
    const AUDIT = `select coalesce(sum(pg_stat_get_xact_tuples_returned(c.oid)), 0)::bigint as n from pg_class as c
                   where c.oid in ('durabo.audit_pkey'::regclass, 'durabo.audit_task'::regclass)`;
    const auditRead = async (sql: string, args: unknown[] = []): Promise<number> => {
      await s.query('begin');
      try {
        const before = Number((await s.query<{ n: string }>(AUDIT)).rows[0]?.n);
        await s.query(sql, args);
        return Number((await s.query<{ n: string }>(AUDIT)).rows[0]?.n) - before;
      } finally {
        await s.query('rollback');
      }
    };
    const reads: Array<{ stage: string; audit: number; full: number; versions: number }> = [];
    const measure = async (stage: string, actor: string) => {
      const v = await explain(e, hot);
      expect(v, `${stage}: ${JSON.stringify(v)}`).toMatchObject({ reason: 'cancelled.requested', facts: { on_behalf_of: actor } });
      expect(v.facts, stage).not.toHaveProperty('resumed');
      const sql = `select durabo_v1.explain('${hot}')`;
      // Another database's open XID can keep all 5,001 transitions in the task indexes.
      // Bound those entries by an exact-id lookup in the same snapshot, count its one
      // visible row, and charge every other index entry. Plans catch heap scans too.
      const m = await pointRead(s, hot, sql);
      expectPointBound(m, stage);
      reads.push({ stage, audit: m.by.audit_pkey ?? 0, full: m.other + m.taskRows, versions: m.v });
      expect(planProblems(await statementPlans(s, sql), 40), stage).toEqual([]);
    };
    await measure('one row', 'initial');
    // 5,000 more of the task's own rows, all through the API: the hot task, stale statistics.
    await s.query(`do $$ declare i int; begin for i in 1 .. 2500 loop
      perform durabo_v1.resume('${hot}');
      perform durabo_v1.cancel('${hot}', jsonb_build_object('on_behalf_of', 'last-' || i));
    end loop; end $$`);
    await measure('5,001 hot rows, stale statistics', 'last-2500');
    // 15,000 other tasks' rows (each enqueued and cancelled), still stale.
    await s.query(`do $$ declare t uuid; i int; begin for i in 1 .. 15000 loop
      select task_id into t from durabo_v1.enqueue('other', 'job', '{}');
      perform durabo_v1.cancel(t);
    end loop; end $$`);
    // The template's install row (migrate_install) aside.
    expect((await e.one<{ n: number }>("select count(*)::int as n from durabo.audit where action <> 'migrate_install'")).n).toBe(20_001);
    await measure('+15,000 unrelated rows, stale statistics', 'last-2500');
    // Fresh statistics see the skew: the hot task is a quarter of the audit, and a generic plan's
    // estimates for task_id and id tie, which is what once took the read down audit_task.
    await s.query('analyze durabo.audit, durabo.tasks');
    const skew = await e.one<{ f: number }>("select most_common_freqs[1]::float8 as f from pg_stats where schemaname = 'durabo' and tablename = 'audit' and attname = 'task_id'");
    expect(skew.f).toBeGreaterThan(0.2);
    await measure('fresh statistics', 'last-2500');
    await measure('fresh statistics, repeated', 'last-2500');
    const limit = (await e.one<{ n: number }>('select durabo.cli_scan_rows() as n')).n;
    console.log(`explain: hot audit reads ${JSON.stringify(reads)}`);
    expect(reads.filter((r) => r.audit !== 1 || r.full > 40 || r.full > limit), JSON.stringify(reads)).toEqual([]);
    // The ownership guard stays: another task's pointer read for the hot task is no event (still
    // one entry), and the hot task's own pointer is its last cancel.
    // Cancelled, both tasks are finished: their pointers moved with their rows (both places).
    const own = (await e.one<{ a: string }>('select audit_id as a from durabo_test.tasks where id = $1', [hot])).a;
    const foreign = (await e.one<{ a: string }>("select audit_id as a from durabo_test.tasks where queue = 'other' and audit_id is not null limit 1")).a;
    expect(await e.one('select durabo.explain_audit($1, $2) as v', [foreign, hot])).toEqual({ v: null });
    expect(await e.one("select durabo.explain_audit($1, $2) ->> 'on_behalf_of' as v", [own, hot])).toEqual({ v: 'last-2500' });
    expect(await auditRead('select durabo.explain_audit($1, $2)', [foreign, hot])).toBe(1);
    expect(await auditRead('select durabo.explain_audit($1, $2)', [own, hot])).toBe(1);
  });
});

/**
 * B2's bound under a held horizon (round 5): the reviewer's focused run read 54 entries for B2's
 * call, 52 of them tasks_pkey entries of the task row's own versions, kept by a horizon held while
 * the 51 transitions ran (the holder wasn't captured). Held here on purpose, before the transitions:
 * a REPEATABLE READ snapshot in the test's database (it holds nothing elsewhere), and an open
 * transaction id in another database, which every snapshot in the cluster has to step over. The
 * call reads the audit's one entry whatever is held, and of the task's row only what an exact-id
 * read of it reads in the same snapshot; vacuumed after the hold, V is 1 and the original 10 holds.
 */
test.describe('explain: B2 under a held horizon (round 5)', () => {
  const ARMS = [
    ['a snapshot held in the same database, 25 cycles', 'snapshot', 25],
    ["another database's open transaction id, 25 cycles", 'xid', 25],
    ['a snapshot held in the same database, 2,200 cycles', 'snapshot', 2_200],
  ] as const;
  for (const [name, kind, cycles] of ARMS) {
    test(`${name}: one audit_pkey entry, no audit_task entry, the task row's own versions and at most 9 more; vacuumed, at most 10`, { timeout: 300_000 }, async ({ db }) => {
      const e = await Engine.open(db);
      const id = await e.enqueue('q', 'job', {});
      const sql = `select durabo_v1.explain('${id}')`;
      const holder = kind === 'snapshot' ? await db.session() : new pg.Client({ connectionString: ADMIN_URL, application_name: 'durabo-e2e-explain-horizon' });
      try {
        if (kind === 'xid') {
          await holder.connect();
          await holder.query('begin');
          await holder.query('select pg_current_xact_id()');
        } else {
          await holder.query('begin isolation level repeatable read');
          await holder.query('select count(*) from pg_class');
        }
        const cancel = async (who: string) => (await e.one<{ s: string }>('select durabo_v1.cancel($1, $2) as s', [id, JSON.stringify({ on_behalf_of: who })])).s;
        expect(await cancel('first-actor')).toBe('cancelled');
        for (let i = 0; i < cycles; i++) {
          expect((await e.one<{ s: string }>('select durabo_v1.resume($1) as s', [id])).s).toBe('resumed');
          expect(await cancel(`actor-${i}`)).toBe('cancelled');
        }
        const v = await explain(e, id);
        expect(v, JSON.stringify(v)).toMatchObject({ reason: 'cancelled.requested', facts: { on_behalf_of: `actor-${cycles - 1}` } });
        expect(v.facts).not.toHaveProperty('resumed');
        const held = await pointRead(e.client, id, sql);
        console.log(`explain: B2 held (${name}) ${JSON.stringify(held)}`);
        expectPointBound(held, 'held');
        // The hold took: more of the row's versions than cycles, none marked dead during the read.
        expect(held.v, JSON.stringify(held)).toBeGreaterThan(cycles);
        expect(held.vAfter, JSON.stringify(held)).toBe(held.v);
      } finally {
        await holder.query('rollback').catch(() => undefined);
        if (kind === 'xid') await holder.end().catch(() => undefined);
      }
      await e.query(VACUUM_BOTH);
      expect(await explain(e, id)).toMatchObject({ reason: 'cancelled.requested', facts: { on_behalf_of: `actor-${cycles - 1}` } });
      const vacuumed = await pointRead(e.client, id, sql);
      console.log(`explain: B2 vacuumed (${name}) ${JSON.stringify(vacuumed)}`);
      expectPointBound(vacuumed, 'vacuumed');
      expect(vacuumed.v, JSON.stringify(vacuumed)).toBe(1);
      expect(vacuumed.reach, JSON.stringify(vacuumed)).toBe(1);
      expect(await entriesRead(e.client, sql)).toBeLessThanOrEqual(10);
    });
  }
});

test.describe("explain: Astra's journal fixtures", () => {
  test('a sleep for 0 then a one-hour retry is the retry, though the last checkpoint is the sleep', async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {}, { max_attempts: 3, retry: { kind: 'fixed', delay_ms: HOUR } });
    await e.sleep(await e.claimOne(), 1, 'nap', { delayMs: 0 });
    await e.fail(await e.claimOne());
    expect((await e.one<{ d: { sleep: unknown } }>('select durabo_v1.task_detail($1) as d', [id])).d.sleep).toMatchObject({ name: 'nap' });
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
    const ids = (await e.query<{ id: string }>("select id from durabo.tasks where state = 'ready' order by id")).map((r) => r.id);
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
  expect((await e.one<{ s: string }>('select durabo_v1.resume($1) as s', [id])).s).toBe('resumed');
  expect((await e.task(id)).error).toMatchObject({ type: 'cancel_enforced' });
  await register(e, WORKER_A);
  const resumed = await explain(e, id);
  expect(resumed).toMatchObject({ reason: 'ready.next', facts: { entered_by: 'resume', resumed: { at: '2030-01-01T00:00:10.002000Z' } } });
  await e.advance(1);
  expect(await e.cancel(id)).toBe('cancelled');
  expect(await explain(e, id)).toMatchObject({ reason: 'cancelled.requested' });
  // Resumed again, claimed, and cancelled at the request: its worker acknowledged it.
  await e.advance(1);
  await e.one('select durabo_v1.resume($1)', [id]);
  const again = await e.claimOne();
  await e.cancel(id);
  await e.acknowledgeCancel(again);
  expect((await e.task(id)).error).toMatchObject({ type: 'cancel_enforced' });
  expect(await explain(e, id)).toMatchObject({ reason: 'cancelled.acknowledged' });
});

/** Vacuums the task's row over both places: the live table, the finished table's partitions and the overflow table. */
const VACUUM_BOTH = 'vacuum (index_cleanup on) durabo.tasks, durabo.finished, durabo.finished_overflow';

const RETURNED = `select coalesce(sum(pg_stat_get_xact_tuples_returned(c.oid)), 0)::bigint as n
                    from pg_class as c where c.relnamespace = 'durabo'::regnamespace and c.relkind = 'i'`;

/** The index entries one call returns from durabo's indexes, nested statements included (cli/budget.e2e.ts). */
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

/** Each of durabo's indexes: the entries this backend's scans returned from it, and the visible heap rows they fetched through it. */
const BY_INDEX = `select c.relname::text as index, pg_stat_get_xact_tuples_returned(c.oid)::bigint as returned,
                         pg_stat_get_xact_tuples_fetched(c.oid)::bigint as fetched
                    from pg_class as c where c.relnamespace = 'durabo'::regnamespace and c.relkind = 'i'`;

/**
 * The exact-id read of a task's row over both places (E17, P1, Read), under the operator reads'
 * planner settings (set by pointRead): durabo_v1.task's own read path, a tasks_pkey probe, then on a
 * miss the finished table's id probe through its partitions, then the overflow table's primary key
 * (contract "The history layout": a finished task's lookup follows the layout's read formula).
 */
const OWN_ROW = 'select t.state from durabo_v1.task($1) as t';

/**
 * The indexes that lookup may read: tasks_pkey, and every index of the finished partitions and the
 * overflow table (their id and parent_id indexes: on a table of a few rows the planner can take the
 * parent_id index, whose entries also hold the id, for the id probe; a call reading by the same
 * path reads the same entries).
 */
const OWN_INDEXES = `select c.relname::text as index from pg_class as c
                      where c.oid = 'durabo.tasks_pkey'::regclass
                         or c.oid in (select i.indexrelid from pg_index as i where i.indrelid = 'durabo.finished_overflow'::regclass)
                         or c.oid in (select x.indexrelid from pg_index as x join pg_inherits as h on h.inhrelid = x.indrelid
                                      where h.inhparent = 'durabo.finished'::regclass)`;

interface PointRead {
  /** The entries the exact-id read of the task's row over both places returns from its id indexes in the call's snapshot, just before the call. */
  v: number;
  /** The same, just after the call. */
  vAfter: number;
  /** The entries the call returned, by index (those it read). */
  by: Record<string, number>;
  /** The entries the call returned from those id indexes: its reach of the task's row. */
  reach: number;
  /** The visible task rows the call fetched through those id indexes: one per lookup of the task's row. */
  taskRows: number;
  total: number;
  /** total less reach. */
  other: number;
}

/**
 * One call's reads against its task's own row versions (B2 round 5), in one REPEATABLE READ
 * snapshot with the operator reads' planner settings: an exact-id read of the task's row (to mark
 * dead what can be, so that V isn't inflated by what the call would no longer read), then V (the
 * same read), the call, and the read again. Each exact-id read must be one lookup over both places
 * that finds the row, reading the id indexes of OWN_INDEXES and nothing else.
 */
async function pointRead(s: pg.Client, id: string, sql: string): Promise<PointRead> {
  type Counters = Map<string, { returned: number; fetched: number }>;
  const counters = async (): Promise<Counters> =>
    new Map((await s.query<{ index: string; returned: string; fetched: string }>(BY_INDEX)).rows.map((r) => [r.index, { returned: Number(r.returned), fetched: Number(r.fetched) }]));
  const step = async (text: string, args: unknown[] = []) => {
    const before = await counters();
    const rows = (await s.query(text, args)).rowCount;
    const after = await counters();
    const returned: Record<string, number> = {};
    const fetched: Record<string, number> = {};
    for (const [index, n] of after) {
      const was = before.get(index) ?? { returned: 0, fetched: 0 };
      if (n.returned !== was.returned) returned[index] = n.returned - was.returned;
      if (n.fetched !== was.fetched) fetched[index] = n.fetched - was.fetched;
    }
    return { rows, returned, fetched };
  };
  const ownIndexes = new Set((await s.query<{ index: string }>(OWN_INDEXES)).rows.map((r) => r.index));
  const ownSum = (by: Record<string, number>): number => Object.entries(by).reduce((a, [index, n]) => a + (ownIndexes.has(index) ? n : 0), 0);
  const own = async (): Promise<number> => {
    const r = await step(OWN_ROW, [id]);
    if (r.rows !== 1 || ownSum(r.fetched) !== 1 || Object.keys(r.returned).some((index) => !ownIndexes.has(index))) {
      throw new Error(`the exact-id read of ${id} is not one lookup over both places by id: ${JSON.stringify(r)}`);
    }
    return ownSum(r.returned);
  };
  await s.query('begin isolation level repeatable read');
  try {
    await s.query('set local jit = off; set local enable_seqscan = off; set local enable_bitmapscan = off; set local enable_sort = off; set local enable_incremental_sort = off; set local plan_cache_mode = force_generic_plan');
    await own();
    const v = await own();
    const call = await step(sql);
    const vAfter = await own();
    const total = Object.values(call.returned).reduce((a, b) => a + b, 0);
    const reach = ownSum(call.returned);
    return { v, vAfter, by: call.returned, reach, taskRows: ownSum(call.fetched), total, other: total - reach };
  } finally {
    await s.query('rollback');
  }
}

/**
 * B2's bound on one call, read against the task's own row versions. The contract counts the entries
 * a call sees: an entry of a dead row version is passed over uncounted until vacuum removes it, and
 * a horizon held anywhere keeps the task row's from being marked dead ("Operator reads (E19)", and
 * the claims' MVCC and vacuum envelope). The defect's kill stays whatever is held: no audit_task
 * entry, at most one of audit_pkey. Of the task's row, one visible lookup (two would fetch it twice),
 * reading at most the V entries an exact-id read of it over both places reads in the same snapshot
 * (a finished task: the tasks_pkey miss over the live row's dead versions, then its finished row's
 * id probe, each partition's and the overflow's entries counted); of everything else, at most 9, the
 * original 10 less that lookup's one entry. Vacuumed, V is 1 and this is the original 10.
 */
function expectPointBound(m: PointRead, stage: string): void {
  const raw = `${stage}: ${JSON.stringify(m)}`;
  expect(m.by.audit_task ?? 0, raw).toBe(0);
  expect(m.by.audit_pkey ?? 0, raw).toBeLessThanOrEqual(1);
  expect(m.taskRows, raw).toBe(1);
  expect(m.reach, raw).toBeLessThanOrEqual(m.v);
  expect(m.other, raw).toBeLessThanOrEqual(9);
  expect(m.total, raw).toBeLessThanOrEqual(9 + m.v);
}

test('the budget: every probe bounded, within cli_scan_rows() on a large database (1,000 registrations, 1,001 tasks ahead, 1,001 open children, 1,001 held, 1,001 running), each statement by index', { timeout: 300_000 }, async ({ db }) => {
  const e = await Engine.open(db);
  const s = e.client;
  // 999 live registrations of the queue that don't serve it, then the one that does, seen last.
  await s.query(`select durabo_v1.register_worker(gen_random_uuid(), '{"queues": ["q"], "capabilities": [{"task": "job", "version": 9}]}') from generate_series(1, 999)`);
  await e.advance(1);
  await register(e, WORKER_A, [...CAPS, { task: 'parent', version: 1 }], ['q', 'p', 'h', 'r']);
  // A ready task behind 1,001 others.
  await enqueueAt(e, 1001);
  await e.advance(1);
  const behind = await e.enqueue('q', 'job', {});
  // A parent waiting for 1,000 of its 1,001 open children.
  await e.enqueue('p', 'parent', {});
  const p = await e.claimOne('p', { caps: [{ task: 'parent', version: 1 }], leaseMs: HOUR });
  await s.query(`select durabo_v1.spawn($1, $2, $3, g, 'c' || g, 'job', '{}', '{"queue": "c"}') from generate_series(1, 1001) as g`, [p.task_id, p.epoch, p.lease_token]);
  const children = (await e.query<{ id: string }>('select id from durabo.tasks where parent_id = $1 order by id limit 1000', [p.task_id])).map((r) => r.id);
  expect((await waitTasks(e, p, 1002, 'w', children, 'all')).status).toBe('waiting');
  // 1,001 tasks held behind a queue's limit of one.
  await e.putQueue('h', { max_running: 1 });
  await e.enqueue('h', 'job', {});
  await e.claimOne('h');
  await e.query("select durabo_v1.enqueue('h', 'job', '{}') from generate_series(1, 1001)");
  const [heldOne] = await e.query<{ id: string }>("select id from durabo.tasks where state = 'held' limit 1");
  // 1,001 tasks held by a queue's rate of one a day: the claim parks the second, and every task
  // enqueued while the bucket holds tasks is held at once.
  await e.putQueue('b', { rate_limit: 1, rate_interval_ms: 86_400_000, rate_burst: 1 });
  await e.query("select durabo_v1.enqueue('b', 'job', '{}') from generate_series(1, 2)");
  expect(await e.claim('b', { limit: 2 })).toHaveLength(1);
  await e.query("select durabo_v1.enqueue('b', 'job', '{}') from generate_series(1, 1000)");
  const [rateOne] = await e.query<{ id: string }>("select id from durabo.tasks where state = 'held' and queue = 'b' limit 1");
  // 1,001 running tasks past their run deadline, for the running job's probe.
  await e.query(`select durabo_v1.enqueue('r', 'job', '{}', '{"deadlines": {"run_ms": 1000}}') from generate_series(1, 1001)`);
  await e.claim('r', { limit: 1000 });
  await e.claim('r', { limit: 1 });
  const [running] = await e.query<{ id: string }>("select id from durabo.tasks where state = 'running' and queue = 'r' limit 1");
  await e.advance(1_001);

  const calls: Array<[string, string]> = [
    [behind, 'ready.behind'], [p.task_id, 'waiting.children'], [heldOne?.id ?? '', 'held.concurrency'], [rateOne?.id ?? '', 'held.rate_limit'],
    [running?.id ?? '', 'running.past_deadline'],
  ];
  const reads: Record<string, number[]> = {};
  for (const stats of ['stale', 'fresh']) {
    if (stats === 'fresh') await s.query('analyze durabo.tasks, durabo.workers, durabo.leases, durabo.waits, durabo.flow_slots, durabo.flow_rates, durabo.audit, durabo.attempts');
    for (const [id, reason] of calls) {
      const v = await explain(e, id);
      expect(v.reason, JSON.stringify(v)).toBe(reason);
      const sql = `select durabo_v1.explain('${id}')`;
      (reads[reason] ??= []).push(await entriesRead(s, sql));
      const plans = await statementPlans(s, sql);
      expect(planProblems(plans, 1_001).map((x) => `${reason}, ${stats} statistics: ${x}`)).toEqual([]);
    }
  }
  console.log(`explain: index entries read a call, stale then fresh statistics: ${JSON.stringify(reads)}`);
  expect((await explain(e, behind)).facts).toMatchObject({ ahead: { count: 1000, capped: true }, live_workers: 1000 });
  expect((await explain(e, p.task_id)).facts).toMatchObject({ open: { count: 1000, capped: true }, children: 1000 });
  expect((await explain(e, heldOne?.id ?? '')).facts).toMatchObject({ held: { count: 1000, capped: true } });
  expect((await explain(e, rateOne?.id ?? '')).facts).toMatchObject({ limit: 'queue', tokens: 0, held: { count: 1000, capped: true } });
  expect((await explain(e, running?.id ?? '')).facts).toMatchObject({ lag: { job: 'running', capped: true } });
  const limit = (await e.one<{ n: number }>('select durabo.cli_scan_rows() as n')).n;
  for (const [reason, n] of Object.entries(reads)) for (const x of n) expect(x, reason).toBeLessThanOrEqual(limit);
  // The registration cap itself: 1,000 non-serving live registrations newer than the serving one.
  await e.advance(1);
  await s.query(`select durabo_v1.register_worker(gen_random_uuid(), '{"queues": ["q"], "capabilities": [{"task": "job", "version": 9}]}') from generate_series(1, 1000)`);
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
  await e.query("select durabo_v1.send($1::jsonb, 'other', $2::jsonb)", [JSON.stringify({ task_id: l.task_id }), JSON.stringify({ v: CANARY })]);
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
    await db.query('select * from durabo_v1.configure_grants($1)', [
      JSON.stringify({ producer: [roles.producer], worker: [roles.worker], observer: [roles.observer], administrator: [roles.administrator] }),
    ]);
    const s = await db.session();
    for (const role of ['producer', 'worker', 'observer', 'administrator'] as const) {
      await s.query(`set session authorization ${quoteIdent(roles[role] ?? '')}`);
      const error = await sqlError(s.query('select durabo_v1.explain($1) as v', [id]));
      expect({ role, code: error?.code ?? null }).toEqual({ role, code: role === 'producer' || role === 'worker' ? '42501' : null });
      if (!error) expect((await s.query<{ v: Verdict }>('select durabo_v1.explain($1) as v', [id])).rows[0]?.v.reason).toBe('ready.no_worker');
      await s.query('reset session authorization');
    }
    expect(await db.query("select role from durabo.role_functions where signature = 'explain(uuid)' order by role")).toEqual([
      { role: 'administrator' }, { role: 'observer' },
    ]);
  });
});
