// Helpers for the E06 tests: typed calls to the wait, mailbox and child-workflow functions of
// ripresa_v1, and a small replaying worker that runs workflow code the way an SDK would: it loads
// the checkpoints, numbers durable operations in program order, and stops at a suspension.

import type pg from 'pg';

import { expect } from '../../fixtures/index.ts';
import type { Session, Sessions, TestDb } from '../../fixtures/index.ts';
import { type Claimed, type Engine, type Lease, T0, pause, sqlError } from '../engine/helpers.ts';

/** A tick's report: one object per job. */
export type TickReport = Record<string, Record<string, unknown>>;

/**
 * Runs a tick on `e` with no lock_timeout, watching its backend from another connection: if it ever
 * waits on a heavyweight lock, the wait event is recorded and the tick cancelled, so a regression
 * fails here instead of hanging. Returns the wait event (null when it never waited) and the report.
 */
export async function tickWatched(db: TestDb, e: Engine): Promise<{ blocked: string | null; report: TickReport | null }> {
  await e.query('set lock_timeout = 0');
  expect((await e.one<{ v: string }>("select current_setting('lock_timeout') as v")).v).toBe('0');
  const pid = await e.pid();
  let settled = false;
  const pending = e.tick(60_000).then(
    (t) => t.report as TickReport,
    () => null,
  );
  void pending.finally(() => {
    settled = true;
  });
  let blocked: string | null = null;
  while (!settled) {
    const [row] = await db.query<{ type: string | null; event: string | null }>(
      'select wait_event_type as type, wait_event as event from pg_stat_activity where pid = $1',
      [pid],
    );
    if (row?.type === 'Lock') {
      blocked = row.event;
      await db.query('select pg_cancel_backend($1)', [pid]);
      break;
    }
    await pause(5);
  }
  return { blocked, report: await pending };
}

/** The isolation levels a session may default to: engine calls can't choose theirs. */
export const LEVELS = ['read committed', 'repeatable read', 'serializable'] as const;
export type Level = (typeof LEVELS)[number];

/** A session on the engine's virtual clock whose transactions default to `level`. */
export async function sessionAt(sessions: Sessions, label: string, level: Level): Promise<Session> {
  const s = await sessions.open(label);
  await s.query("select set_config('ripresa.fake_now', $1, false), set_config('default_transaction_isolation', $2, false)", [T0, level]);
  return s;
}

/**
 * Settles a call `s` started in its open transaction, after the transaction it was blocked by (or
 * whose write its snapshot predates) committed: under READ COMMITTED it succeeds and commits; under
 * REPEATABLE READ and SERIALIZABLE it fails with 40001 and is retried in a new transaction, as SDKs
 * do. Returns the rows that took effect.
 */
export async function settle<R>(level: Level, s: Session, pending: PromiseLike<R[]>, sql: string, params: unknown[]): Promise<R[]> {
  if (level === 'read committed') {
    const rows = await pending;
    await s.commit();
    return rows;
  }
  expect((await sqlError(Promise.resolve(pending)))?.code).toBe('40001');
  await s.rollback();
  return s.query(sql, params) as Promise<R[]>;
}

/** Anything that runs a statement and returns one row: an Engine or a Session. */
export interface Runner {
  one<R extends pg.QueryResultRow = Record<string, unknown>>(sql: string, params?: unknown[]): Promise<R>;
  query<R extends pg.QueryResultRow = Record<string, unknown>>(sql: string, params?: unknown[]): Promise<R[]>;
}

export type Outcome = { outcome: 'value'; value: unknown } | { outcome: 'timeout' } | { outcome: 'cancelled' };

export interface WaitCall {
  status: string;
  outcome: Outcome | null;
  deadline_at: Date | null;
}

export type Target = string | { task_id: string } | { queue: string; idempotency_key: string };

export interface ChildResult {
  task_id: string;
  state: string;
  result: unknown;
  error: unknown;
  index?: number;
}

function target(t: Target): string {
  return JSON.stringify(typeof t === 'string' ? { task_id: t } : t);
}

export const RECEIVE_SQL = 'select * from ripresa_v1.receive($1, $2, $3, $4, $5, $6, $7)';
export const SEND_SQL = 'select * from ripresa_v1.send($1::jsonb, $2, $3::jsonb)';

export function receive(r: Runner, l: Lease, seq: number, name: string, topic: string, timeoutMs: number | null = null) {
  return r.one<WaitCall>(RECEIVE_SQL, [l.task_id, l.epoch, l.lease_token, seq, name, topic, timeoutMs]);
}

export function send(r: Runner, to: Target, topic: string, payload: unknown) {
  return r.one<{ status: string; task_id: string | null }>(SEND_SQL, [target(to), topic, JSON.stringify(payload)]);
}

export function sendDurable(r: Runner, l: Lease, seq: number, name: string, to: Target, topic: string, payload: unknown) {
  return r.one<{ status: string; value: { task_id: string | null; delivery: string } | null }>(
    'select * from ripresa_v1.send($1, $2, $3, $4, $5, $6::jsonb, $7, $8::jsonb)',
    [l.task_id, l.epoch, l.lease_token, seq, name, target(to), topic, JSON.stringify(payload)],
  );
}

export function spawn(r: Runner, l: Lease, seq: number, name: string, task: string, payload: unknown, options: Record<string, unknown> = {}) {
  return r.one<{ status: string; child_id: string | null; created: boolean | null }>(
    'select * from ripresa_v1.spawn($1, $2, $3, $4, $5, $6, $7, $8)',
    [l.task_id, l.epoch, l.lease_token, seq, name, task, JSON.stringify(payload), JSON.stringify(options)],
  );
}

export function waitTasks(
  r: Runner,
  l: Lease,
  seq: number,
  name: string,
  children: string[],
  mode: 'all' | 'first' = 'all',
  timeoutMs: number | null = null,
  options: Record<string, unknown> = {},
) {
  return r.one<WaitCall>('select * from ripresa_v1.wait_tasks($1, $2, $3, $4, $5, $6::uuid[], $7, $8, $9)', [
    l.task_id,
    l.epoch,
    l.lease_token,
    seq,
    name,
    children,
    mode,
    timeoutMs,
    JSON.stringify(options),
  ]);
}

export function continueAsNew(r: Runner, l: Lease, payload: unknown, options: Record<string, unknown> = {}) {
  return r.one<{ status: string; run_at: Date | null }>('select * from ripresa_v1.continue_as_new($1, $2, $3, $4, $5)', [
    l.task_id,
    l.epoch,
    l.lease_token,
    JSON.stringify(payload),
    JSON.stringify(options),
  ]);
}

/**
 * Deletes a task the way retention does, every row that names it first: nothing cascades from the
 * task row (430_tick_retention.sql), so a plain delete of a task with history fails with 23503.
 * The retention guard still decides whether the task row goes.
 */
export async function deleteTask(r: Runner, taskId: string): Promise<void> {
  // A finished task has moved to its bucket (E17's history layout): purge deletes it there with its
  // history, under the same keep rule and guard.
  if ((await r.query('select 1 from ripresa.tasks where id = $1', [taskId])).length === 0) {
    await r.query("select * from ripresa_v1.purge(array[$1]::uuid[], 'test')", [taskId]);
    return;
  }
  for (const table of ['checkpoints', 'attempts', 'messages', 'wait_results']) {
    await r.query(`delete from ripresa.${table} where task_id = $1`, [taskId]);
  }
  await r.query('delete from ripresa.tasks where id = $1', [taskId]);
}

/** The checkpoint stored for seq, or undefined. */
export async function checkpointAt(r: Runner, taskId: string, seq: number) {
  const rows = await r.query<{ kind: string; name: string; value: unknown }>(
    'select kind, name, value from ripresa_test.checkpoints where task_id = $1 and seq = $2',
    [taskId, seq],
  );
  return rows[0];
}

/** The rows a child wait recorded, read in pages as an SDK does. */
export async function waitResults(r: Runner, taskId: string, seq: number, pageSize = 1000): Promise<Array<ChildResult & { idx: number }>> {
  const rows: Array<ChildResult & { idx: number }> = [];
  for (let after = -1; ; ) {
    const page = await r.query<ChildResult & { idx: number }>(
      'select idx, task_id, state, result, error from ripresa_v1.wait_results($1, $2, $3, $4)',
      [taskId, seq, after, pageSize],
    );
    rows.push(...page);
    if (page.length < pageSize) return rows;
    after = page[page.length - 1]!.idx;
  }
}

/**
 * What a child wait resolved with, the way an SDK presents it: for mode all, every child's
 * {task_id, state, result, error} in the caller's order; for first, the winner with its index.
 * Other outcomes as stored.
 */
export async function childOutcome(r: Runner, taskId: string, seq: number, stored: unknown): Promise<Outcome> {
  const o = stored as { outcome: string; value?: { mode: 'all' | 'first'; count: number; index?: number } };
  if (o.outcome !== 'value') return o as Outcome;
  const rows = (await waitResults(r, taskId, seq)).map(({ idx, ...row }) => (o.value!.mode === 'first' ? { index: idx, ...row } : row));
  expect(rows.length).toBe(o.value!.count);
  return { outcome: 'value', value: o.value!.mode === 'first' ? rows[0] : rows };
}

/** The child wait at seq, as an SDK presents its outcome (see childOutcome). */
export async function childWaitAt(r: Runner, taskId: string, seq: number): Promise<Outcome | undefined> {
  const cp = await checkpointAt(r, taskId, seq);
  return cp && childOutcome(r, taskId, seq, cp.value);
}

/** The task's wait row, or undefined. */
export async function waitRow(r: Runner, taskId: string) {
  const rows = await r.query<{ seq: number; kind: string; topic: string | null; deadline_at: Date | null }>(
    'select seq, kind, topic, deadline_at from ripresa.waits where task_id = $1',
    [taskId],
  );
  return rows[0];
}

/** Payloads still queued in a task's mailbox, oldest first. */
export async function mailbox(r: Runner, taskId: string, topic?: string) {
  const rows = await r.query<{ payload: unknown }>(
    'select payload from ripresa_test.messages where task_id = $1 and ($2::text is null or topic = $2) order by topic, position',
    [taskId, topic ?? null],
  );
  return rows.map((row) => row.payload);
}

/** Thrown inside workflow code when a durable operation suspended the run (or lost its lease). */
export class Suspended extends Error {
  constructor(readonly status: string) {
    super(`run suspended: ${status}`);
  }
}

/** The context a workflow function gets: durable operations, numbered in program order. */
export class Ctx {
  seq = 0;

  constructor(
    readonly e: Engine,
    readonly lease: Claimed,
    readonly stored: Map<number, { kind: string; name: string; value: unknown }>,
  ) {}

  get payload(): Record<string, unknown> {
    return this.lease.payload as Record<string, unknown>;
  }

  #replayed(seq: number, kind: string, name: string): { value: unknown } | undefined {
    const cp = this.stored.get(seq);
    if (!cp) return undefined;
    if (cp.kind !== kind || cp.name !== name) throw new Error(`nondeterminism at seq ${seq}: ${cp.kind}/${cp.name} vs ${kind}/${name}`);
    return cp;
  }

  async step<T>(name: string, fn: () => Promise<T>): Promise<T> {
    const seq = this.seq++;
    const cp = this.#replayed(seq, 'step', name);
    if (cp) return (cp.value as { ok: T }).ok;
    const value = await fn();
    // A step's checkpoint is the envelope {"ok": value} (contract section 5).
    const r = await this.e.putCheckpoint(this.lease, seq, 'step', name, { ok: value ?? null });
    if (r.status === 'lease_lost') throw new Suspended('lease_lost');
    return (r.value as { ok: T }).ok;
  }

  async receive(name: string, topic: string, timeoutMs: number | null = null): Promise<Outcome> {
    const seq = this.seq++;
    const cp = this.#replayed(seq, 'receive', name);
    if (cp) return cp.value as Outcome;
    const r = await receive(this.e, this.lease, seq, name, topic, timeoutMs);
    if (r.status === 'resolved' || r.status === 'exists') return r.outcome as Outcome;
    throw new Suspended(r.status);
  }

  async sleep(name: string, delayMs: number): Promise<void> {
    const seq = this.seq++;
    const cp = this.#replayed(seq, 'sleep', name) as { value: { wake_at: string } } | undefined;
    if (cp && Date.parse(cp.value.wake_at) <= this.e.now.getTime()) return;
    const r = await this.e.sleep(this.lease, seq, name, { delayMs });
    // A replayed sleep whose stored wake time has come is over: the engine answers elapsed.
    if (r.status === 'elapsed') return;
    throw new Suspended(r.status);
  }

  async spawn(name: string, task: string, payload: unknown, options: Record<string, unknown> = {}): Promise<string> {
    const seq = this.seq++;
    const cp = this.#replayed(seq, 'spawn', name) as { value: { task_id: string } } | undefined;
    if (cp) return cp.value.task_id;
    const r = await spawn(this.e, this.lease, seq, name, task, payload, options);
    if (r.status !== 'stored' && r.status !== 'exists') throw new Suspended(r.status);
    return r.child_id as string;
  }

  async waitTasks(
    name: string,
    children: string[],
    mode: 'all' | 'first' = 'all',
    timeoutMs: number | null = null,
    options: Record<string, unknown> = {},
  ): Promise<Outcome> {
    const seq = this.seq++;
    const cp = this.#replayed(seq, 'wait', name);
    if (cp) return childOutcome(this.e, this.lease.task_id, seq, cp.value);
    const r = await waitTasks(this.e, this.lease, seq, name, children, mode, timeoutMs, options);
    if (r.status === 'resolved' || r.status === 'exists') return childOutcome(this.e, this.lease.task_id, seq, r.outcome);
    throw new Suspended(r.status);
  }
}

export type Workflow = (ctx: Ctx) => Promise<unknown>;

/**
 * Runs one claimed task the way an SDK worker does: replays it from its checkpoints, then
 * completes it, fails it, or leaves it suspended. Returns what happened.
 */
export async function runClaimed(e: Engine, c: Claimed, workflow: Workflow): Promise<string> {
  const stored = new Map<number, { kind: string; name: string; value: unknown }>();
  for (const cp of await e.checkpoints(c.task_id)) stored.set(cp.seq, cp);
  const ctx = new Ctx(e, c, stored);
  let result: unknown;
  try {
    result = await workflow(ctx);
  } catch (err) {
    if (err instanceof Suspended) return err.status;
    const fail = await e.fail(c, { type: 'Error', message: (err as Error).message });
    return `fail:${fail.status}`;
  }
  return `complete:${await e.complete(c, result ?? null)}`;
}

/** Claims and runs tasks of `queue` until none is claimable; returns how each run ended. */
export async function drain(
  e: Engine,
  workflows: Record<string, Workflow>,
  queue = 'q',
  limit = 1,
): Promise<string[]> {
  const caps = Object.keys(workflows).map((task) => ({ task, version: 1 }));
  const ends: string[] = [];
  for (;;) {
    const claimed = await e.claim(queue, { caps, limit });
    if (claimed.length === 0) return ends;
    for (const c of claimed) ends.push(await runClaimed(e, c, workflows[c.task] as Workflow));
  }
}
