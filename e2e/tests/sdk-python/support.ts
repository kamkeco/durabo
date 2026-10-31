// Helpers for the Python SDK tests: reading the e2e ledger the way e2e/workers/python/tasks.py
// records into it (effect `<task_id>/<step>`, attempt = epoch), and enqueueing through ripresa_v1
// the way any producer would.

import type { FxEntry, Ledger, TestDb } from '../../fixtures/index.ts';
import { waitUntil } from '../../support/wait.ts';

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

/** A task's attempts, in epoch order, with how each ended. */
export function attempts(db: TestDb, taskId: string): Promise<Array<{ epoch: number; outcome: string }>> {
  return db.query<{ epoch: number; outcome: string }>(
    'select epoch::int as epoch, outcome from ripresa.attempts where task_id = $1 order by epoch',
    [taskId],
  );
}

/**
 * Wraps ripresa_v1.claim in a function that leaves the columns `drop` names out of its result, as
 * an older engine's claim would. The signature and the result's columns come from the catalog.
 */
export async function wrapClaimDropping(db: TestDb, drop: readonly string[]): Promise<void> {
  const sig = await db.one<{ args: string; result: string }>(
    "select pg_get_function_identity_arguments(p.oid) as args, pg_get_function_result(p.oid) as result from pg_proc p where p.oid = 'ripresa_v1.claim'::regproc",
  );
  const names = sig.args.split(',').map((a) => a.trim().split(' ')[0]).join(', ');
  const all = (/^TABLE\((.*)\)$/s.exec(sig.result)?.[1] ?? '').split(',').map((c) => {
    const [name = '', ...type] = c.trim().split(' ');
    return { name, type: type.join(' ') };
  });
  for (const name of drop) if (!all.some((c) => c.name === name)) throw new Error(`claim has no column ${name} to drop: ${sig.result}`);
  const kept = all.filter((c) => !drop.includes(c.name));
  await db.query(`alter function ripresa_v1.claim(${sig.args}) rename to claim_unwrapped`);
  await db.query(
    `create function ripresa_v1.claim(${sig.args}) returns table (${kept.map((c) => `${c.name} ${c.type}`).join(', ')})
     language sql security definer set search_path = pg_catalog, ripresa, pg_temp
     as $$ select ${kept.map((c) => `c.${c.name}`).join(', ')} from ripresa_v1.claim_unwrapped(${names}) c $$`,
  );
}

/** Undoes wrapClaimDropping: drops the wrapper and gives the engine's claim its name back. */
export async function unwrapClaim(db: TestDb): Promise<void> {
  const { args } = await db.one<{ args: string }>("select pg_get_function_identity_arguments('ripresa_v1.claim_unwrapped'::regproc) as args");
  await db.query(`drop function ripresa_v1.claim(${args})`);
  await db.query(`alter function ripresa_v1.claim_unwrapped(${args}) rename to claim`);
}

/**
 * Wraps ripresa_v1.claim in a function that logs each call's worker (its first argument) and time,
 * by the database's clock, in `public.claim_log`, then claims as the engine's does.
 */
export async function logClaims(db: TestDb): Promise<void> {
  const sig = await db.one<{ args: string; result: string }>(
    "select pg_get_function_identity_arguments(p.oid) as args, pg_get_function_result(p.oid) as result from pg_proc p where p.oid = 'ripresa_v1.claim'::regproc",
  );
  const names = sig.args.split(',').map((a) => a.trim().split(' ')[0]);
  await db.query('create table public.claim_log (worker uuid not null, at timestamptz not null)');
  await db.query(`alter function ripresa_v1.claim(${sig.args}) rename to claim_unlogged`);
  await db.query(
    `create function ripresa_v1.claim(${sig.args}) returns ${sig.result}
     language sql security definer set search_path = pg_catalog, ripresa, pg_temp
     as $$ with logged as (insert into public.claim_log values (${names[0]}, clock_timestamp()))
           select * from ripresa_v1.claim_unlogged(${names.join(', ')}) $$`,
  );
}

/**
 * Wraps ripresa_v1.claim in a function that raises (SQLSTATE 55000) for a claim on `queue` (its
 * second argument), and claims as the engine's does on any other.
 */
export async function failClaimsOn(db: TestDb, queue: string): Promise<void> {
  const sig = await db.one<{ args: string; result: string }>(
    "select pg_get_function_identity_arguments(p.oid) as args, pg_get_function_result(p.oid) as result from pg_proc p where p.oid = 'ripresa_v1.claim'::regproc",
  );
  const names = sig.args.split(',').map((a) => a.trim().split(' ')[0]);
  await db.query(`alter function ripresa_v1.claim(${sig.args}) rename to claim_unfailed`);
  await db.query(
    `create function ripresa_v1.claim(${sig.args}) returns ${sig.result}
     language plpgsql security definer set search_path = pg_catalog, ripresa, pg_temp as $$
     begin
       if ${names[1]} = '${queue.replaceAll("'", "''")}' then
         raise exception 'the test fails every claim on this queue' using errcode = '55000';
       end if;
       return query select * from ripresa_v1.claim_unfailed(${names.join(', ')});
     end $$`,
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
