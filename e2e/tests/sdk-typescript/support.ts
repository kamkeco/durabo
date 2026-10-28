// Helpers for the TypeScript SDK tests: reading the e2e ledger the way e2e/workers/typescript/tasks.ts
// records into it (effect `<task_id>/<step>`, attempt = epoch), and enqueueing through ripresa_v1
// the way any producer would, SQL included.

import type { FxEntry, Ledger, TestDb } from '../../fixtures/index.ts';
import { waitUntil } from '../../support/wait.ts';

export interface TaskRow {
  readonly task_id: string;
  readonly state: string;
  readonly result: unknown;
  readonly error: { type?: string; message?: string; [key: string]: unknown } | null;
  readonly epoch: string;
  readonly failures: number;
  readonly max_attempts: number;
  readonly cancel_requested: boolean;
}

/** Every effect a task recorded, in recording order, in every phase. */
export function taskEffects(fx: Ledger, taskId: string): Promise<FxEntry[]> {
  return fx.entries(undefined, { taskId, phase: '*' });
}

/** Counts of `<step>/<phase>@<attempt>`, for compact exactly-once assertions. */
export async function fxSummary(fx: Ledger, taskId: string): Promise<Record<string, number>> {
  const out: Record<string, number> = {};
  for (const entry of await taskEffects(fx, taskId)) {
    const key = `${entry.effect.slice(taskId.length + 1)}/${entry.phase}@${entry.attempt}`;
    out[key] = (out[key] ?? 0) + 1;
  }
  return out;
}

/** Waits for a task's step effect in a phase (default `done`), optionally from one attempt. */
export function waitForEffect(
  fx: Ledger,
  taskId: string,
  step: string,
  options: { phase?: string; attempt?: number; timeoutMs?: number } = {},
): Promise<FxEntry> {
  const effect = `${taskId}/${step}`;
  const phase = options.phase ?? 'done';
  const which = options.attempt === undefined ? '' : `, attempt ${options.attempt}`;
  return waitUntil(
    async () => (await fx.entries(effect, { phase })).find((e) => options.attempt === undefined || e.attempt === options.attempt),
    `effect ${effect} (phase ${phase}${which})`,
    { timeoutMs: options.timeoutMs ?? 15_000, intervalMs: 50 },
  );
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

export function taskRow(db: TestDb, taskId: string): Promise<TaskRow> {
  return db.one<TaskRow>('select * from ripresa_v1.task($1)', [taskId]);
}

export async function taskState(db: TestDb, taskId: string): Promise<string> {
  return (await taskRow(db, taskId)).state;
}

/** Attempts of a task in epoch order: outcome and epoch. */
export async function attempts(db: TestDb, taskId: string): Promise<Array<{ epoch: number; outcome: string }>> {
  return db.query<{ epoch: number; outcome: string }>(
    'select epoch::int as epoch, outcome from ripresa.attempts where task_id = $1 order by epoch',
    [taskId],
  );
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
