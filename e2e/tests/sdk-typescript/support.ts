// Helpers for the TypeScript SDK tests: reading the e2e ledger the way e2e/workers/typescript/tasks.ts
// records into it (effect `<task_id>/<step>`, attempt = epoch), and enqueueing through ripresa_v1
// the way any producer would, SQL included. The SDK's tests take `test` from here.

import { appendFileSync, mkdirSync } from 'node:fs';
import { join } from 'node:path';

import type { TestAPI, TestCase, TestFn, TestOptions } from 'e2e';

import { test as base, expect, type FxEntry, type Ledger, type Processes, type TestDb } from '../../fixtures/index.ts';
import { LOG_DIR } from '../../support/paths.ts';
import type { ExitStatus } from '../../support/processes.ts';
import { waitUntil } from '../../support/wait.ts';

type Fixtures = typeof base extends TestAPI<infer F> ? F : never;

const TIMED_OUT = /Connection terminated due to connection timeout|timeout expired|Query read timeout|canceling statement due to statement timeout|SQLSTATE 57014|lease renewal hung/;
const LOST = /lost the lease of task|lease not renewed for \S+ s \(2\/3 of the lease\)|found the lease lost|the lease was lost before the outcome was recorded|abandoned after losing its lease|(its|the) lease will (expire|run out)/;

/**
 * The workers whose log shows a lost lease after a connection or statement timeout ('' if none): on
 * the shared machine, load takes leases that way (STATUS, lease lengths in tests), which a test that
 * doesn't cut the network itself doesn't check.
 */
export function leaseTimeouts(procs: Processes): string {
  const notes: string[] = [];
  for (const proc of procs.list()) {
    const out = proc.output();
    const lost = LOST.exec(out);
    const timedOut = lost === null ? null : TIMED_OUT.exec(out.slice(0, lost.index));
    if (lost !== null && timedOut !== null) notes.push(`${proc.name} lost a lease ("${lost[0]}") after a connection or statement timeout ("${timedOut[0]}")`);
  }
  return notes.length === 0 ? '' : `${notes.join('; ')}: unless this test cuts the network itself, that's the load on the machine, not what it checks`;
}

/** The fixtures' `test`, whose failures also name the workers that lost a lease to a timeout (leaseTimeouts). */
export const test = Object.assign(
  (title: string, options: TestOptions, fn: TestFn<Fixtures>): TestCase =>
    base(title, options, async (fixtures) => {
      try {
        await fn(fixtures);
      } catch (error) {
        const note = leaseTimeouts(fixtures.procs);
        if (note !== '' && typeof error === 'object' && error !== null && typeof (error as Error).message === 'string') {
          try {
            (error as Error).message += `\n\n${note}`;
          } catch {
            // a frozen error keeps its message
          }
        }
        throw error;
      }
    }),
  { describe: base.describe },
);

/**
 * Replaces ripresa_v1.claim with a wrapper around the original (renamed claim_unwrapped): `now`, an
 * SQL expression, replaces the claimed rows' `now` (the engine's claim reports it since the hot
 * path), and `log`, a table this creates, gets a row per call with the number of rows it returned.
 * With `giveUp`, the first `giveUp` calls take nothing and return what a claim that stopped at its
 * bound of heads not taken does (STATUS, a claim reports work it couldn't take): one row whose
 * task_id is null, with `more` true and `now` (ripresa.now()), logged with `gave_up`. The calls are
 * counted in the log (public.claim_calls unless `log` names another): emptying it gives up again.
 * With `failAt`, call number `failAt` raises an error instead, once (calls are counted by the
 * sequence public.claim_seq, which a failure doesn't roll back), and logs nothing.
 */
export async function wrapClaim(db: TestDb, options: { now?: string; log?: string; giveUp?: number; failAt?: number }): Promise<void> {
  const sig = await db.one<{ args: string; result: string }>(
    "select pg_get_function_identity_arguments(p.oid) as args, pg_get_function_result(p.oid) as result from pg_proc p where p.oid = 'ripresa_v1.claim'::regproc",
  );
  const names = sig.args.split(',').map((a) => a.trim().split(' ')[0]).join(', ');
  const typed = (/^TABLE\((.*)\)$/s.exec(sig.result)?.[1] ?? '').split(',').map((c) => {
    const [name = '', ...type] = c.trim().split(' ');
    return { name, type: type.join(' ') };
  });
  const columns = typed.map((c) => c.name);
  if ((options.now !== undefined || options.giveUp !== undefined) && !columns.includes('now')) throw new Error(`claim reports no now: ${sig.result}`);
  if (options.giveUp !== undefined && !columns.includes('more')) throw new Error(`claim reports no more: ${sig.result}`);
  const select = columns.map((c) => (c === 'now' && options.now !== undefined ? options.now : `c.${c}`)).join(', ');
  await db.query(`alter function ripresa_v1.claim(${sig.args}) rename to claim_unwrapped`);
  const settings = 'security definer set search_path = pg_catalog, ripresa, pg_temp';
  let body = `language sql ${settings} as $$ select ${select} from ripresa_v1.claim_unwrapped(${names}) c $$`;
  const log = options.log ?? (options.giveUp === undefined && options.failAt === undefined ? undefined : 'public.claim_calls');
  if (log !== undefined) {
    let fail = '';
    if (options.failAt !== undefined) {
      await db.query('create sequence public.claim_seq');
      fail = `if nextval('public.claim_seq') = ${options.failAt} then raise exception 'claim failed for the test'; end if; `;
    }
    await db.query(`create table ${log} (at timestamptz not null default clock_timestamp(), n int not null, gave_up boolean not null default false)`);
    const gaveUpRow = typed.map((c) => (c.name === 'more' ? 'true' : c.name === 'now' ? (options.now ?? 'ripresa.now()') : `null::${c.type}`)).join(', ');
    const giveUp = options.giveUp === undefined ? '' :
      `if (select count(*) from ${log}) < ${options.giveUp} then insert into ${log} (n, gave_up) values (1, true); return query select ${gaveUpRow}; return; end if; `;
    body = `language plpgsql ${settings} as $$ declare k int; begin ${fail}${giveUp}return query select ${select} from ripresa_v1.claim_unwrapped(${names}) c; ` +
      `get diagnostics k = row_count; insert into ${log} (n) values (k); end $$`;
  }
  await db.query(`create function ripresa_v1.claim(${sig.args}) returns ${sig.result} ${body}`);
}

/** Where expectStuckExit records every SIGKILL fallback it tolerated, one line each, across runs. */
export const FALLBACK_LOG = join(LOG_DIR, 'sigkill-fallbacks.log');

/**
 * Waits for an exit the lease thread makes (status 70 for a stuck handler, 71 when it failed) and
 * checks what's guaranteed, the line `why` first: that status, or SIGKILL as the fallback the lease
 * thread logs when the process didn't exit in the time left before its deadline (a loaded machine
 * may not schedule the main thread in time). The process is gone by the deadline either way.
 *
 * A fallback isn't silent: it prints a line in the test's output and appends one to FALLBACK_LOG,
 * so a regression that turns every exit into the fallback shows (re-review 5, N5-1). `strict`
 * refuses it: for a main thread that's free to exit, with a lease whose exit margin leaves it time
 * on a loaded machine, so the suite fails if both normal exits break.
 */
export async function expectStuckExit(
  proc: { waitForExit(options?: { timeoutMs?: number }): Promise<ExitStatus>; output(): string; readonly name?: string; readonly pid?: number },
  why: RegExp,
  options: { code?: number; timeoutMs?: number; strict?: boolean } = {},
): Promise<ExitStatus> {
  const code = options.code ?? 70;
  const exit = await proc.waitForExit({ timeoutMs: options.timeoutMs ?? 15_000 });
  expect(proc.output()).toMatch(why);
  const fallback = new RegExp(`the process didn't exit with status ${code} within \\d+ ms; killing it with SIGKILL, (-?\\d+) ms before its deadline`);
  if (exit.signal !== 'SIGKILL' || options.strict === true) {
    expect(exit, `the exit status (the lease thread's fallback: ${fallback.exec(proc.output())?.[0] ?? 'none logged'})`).toEqual({ code, signal: null });
    return exit;
  }
  const line = fallback.exec(proc.output());
  expect(line, 'a SIGKILL from the lease thread says so first').not.toBeNull();
  const who = `${proc.name ?? 'the worker'} (pid ${proc.pid ?? '?'})`;
  const note = `SIGKILL fallback: ${who} was to exit with status ${code} (${why.exec(proc.output())?.[0] ?? why.source}); ${line?.[0] ?? ''}` +
    (Number(line?.[1]) < 0 ? ' (after its deadline)' : '');
  console.error(note);
  try {
    mkdirSync(LOG_DIR, { recursive: true });
    appendFileSync(FALLBACK_LOG, `${new Date().toISOString()} ${note}\n`);
  } catch {
    // the printed line is enough
  }
  return exit;
}

export interface TaskRow {
  readonly task_id: string;
  readonly state: string;
  readonly result: unknown;
  readonly error: { type?: string; message?: string; [key: string]: unknown } | null;
  readonly epoch: string;
  readonly failures: number;
  readonly max_attempts: number;
  readonly cancel_requested: boolean;
  /** Lost leases, the recovery budget (revised OI-14): never counted in failures. */
  readonly losses: number;
  readonly max_losses: number;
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
    'select epoch::int as epoch, outcome from ripresa_test.attempts where task_id = $1 order by epoch',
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
