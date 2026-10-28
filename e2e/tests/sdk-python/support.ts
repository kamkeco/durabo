// Helpers for the Python SDK tests: the fx side-effect table the workers write to, and enqueueing
// through ripresa_v1 the way any producer would.

import type { TestDb } from '../../fixtures/index.ts';

export interface Fx {
  readonly id: string;
  readonly task_id: string;
  readonly step: string;
  readonly what: string;
  readonly epoch: number;
  readonly pid: number;
  readonly value: unknown;
  readonly t: Date;
}

export interface TaskRow {
  readonly task_id: string;
  readonly state: string;
  readonly result: unknown;
  readonly error: { type?: string; message?: string } | null;
  readonly epoch: string;
  readonly failures: number;
  readonly max_attempts: number;
  readonly cancel_requested: boolean;
}

/** Side effects recorded by e2e/workers/python/tasks.py, on the worker's own connection. */
export async function createFx(db: TestDb): Promise<void> {
  await db.query(`create table fx (
    id bigserial primary key, task_id uuid, step text, what text, epoch int, pid int, value jsonb,
    t timestamptz not null default clock_timestamp())`);
}

export async function fxRows(db: TestDb, taskId: string): Promise<Fx[]> {
  return db.query<Fx>('select * from fx where task_id = $1 order by id', [taskId]);
}

/** Counts of `step/what@epoch` for compact exactly-once assertions. */
export async function fxSummary(db: TestDb, taskId: string): Promise<Record<string, number>> {
  const out: Record<string, number> = {};
  for (const row of await fxRows(db, taskId)) {
    const key = `${row.step}/${row.what}@${row.epoch}`;
    out[key] = (out[key] ?? 0) + 1;
  }
  return out;
}

/** Retries at once after a lost lease, so recovery time measures the engine and the SDK. */
export const RETRY_AT_ONCE = { max_attempts: 5, retry: { kind: 'fixed', delay_ms: 0 } };

export async function enqueue(
  db: TestDb,
  queue: string,
  task: string,
  payload: unknown,
  options: Record<string, unknown> = RETRY_AT_ONCE,
): Promise<string> {
  const row = await db.one<{ task_id: string }>(
    'select task_id from ripresa_v1.enqueue($1, $2, $3::jsonb, $4::jsonb)',
    [queue, task, JSON.stringify(payload), JSON.stringify(options)],
  );
  return row.task_id;
}

export async function taskRow(db: TestDb, taskId: string): Promise<TaskRow> {
  return db.one<TaskRow>('select * from ripresa_v1.task($1)', [taskId]);
}

export async function taskState(db: TestDb, taskId: string): Promise<string> {
  return (await taskRow(db, taskId)).state;
}

/** Polls until fx has a row matching `match`, and returns it. */
export async function waitForFx(
  db: TestDb,
  taskId: string,
  match: Partial<Pick<Fx, 'step' | 'what' | 'epoch'>>,
  timeoutMs = 15_000,
): Promise<Fx> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const row = (await fxRows(db, taskId)).find(
      (r) =>
        (match.step === undefined || r.step === match.step) &&
        (match.what === undefined || r.what === match.what) &&
        (match.epoch === undefined || r.epoch === match.epoch),
    );
    if (row) return row;
    if (Date.now() > deadline) throw new Error(`no fx row like ${JSON.stringify(match)} within ${timeoutMs} ms`);
    await sleep(50);
  }
}

export async function dbNow(db: TestDb): Promise<Date> {
  return (await db.one<{ now: Date }>('select clock_timestamp() as now')).now;
}

export function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export function seconds(from: Date, to: Date): number {
  return (to.getTime() - from.getTime()) / 1000;
}
