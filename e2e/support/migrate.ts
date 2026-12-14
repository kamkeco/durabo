// The reference migration client (E17): the loop of the contract's section "Upgrades and history
// (E17)", as the SDKs and the CLI implement it. The engine (sql/ripresa/970 to 974) decides what
// runs next; this client runs the statement it is handed under the timeouts it is handed, reports
// what happened, and decides nothing. It never parses the bundle or builds SQL from it: it passes
// the bundle's text to the engine as is, and runs the statements migrate_next returns. It runs as
// the owner, on one connection that holds the migration lock for its whole run, directly or
// through a pooler in session mode: a session it opens for the run and closes on every exit, or one
// the caller owns, on which every exit runs the loop's finalizer instead (contract, "The loop").

import pg from 'pg';

import { closeConnection } from './backends.ts';

export type Kind = 'tx' | 'batch' | 'check' | 'nontx';
export type Phase = 'run' | 'cleanup';

/** A row of ripresa.migrate_next(). */
export interface NextRow {
  readonly version: number;
  readonly step: number;
  readonly kind: Kind;
  readonly phase: Phase;
  readonly statement: string;
  readonly lock_timeout_ms: number;
  readonly statement_timeout_ms: number;
}

/** A row of ripresa.migrate_load(): installed, adopted, applied, in progress, registered or newer. */
export interface LoadRow {
  readonly version: number;
  readonly name: string;
  readonly status: string;
}

/** A row of ripresa.migrate_lock(). */
export interface LockRow {
  readonly status: 'acquired' | 'held' | 'takeover' | 'taken over' | 'held by your login role';
  readonly pid: number | null;
  readonly holder: string | null;
  readonly application: string | null;
  readonly advice: string | null;
}

/** A row of ripresa.migrate_plan(), the dry run. */
export interface PlanRow {
  readonly version: number;
  readonly step: number;
  readonly kind: Kind;
  readonly next: 'run' | 'cleanup' | 'done';
  readonly locks: string;
  readonly lock_budget_ms: number | null;
  readonly lock_timeout_ms: number;
  readonly statement_timeout_ms: number;
  readonly estimate_ms: string;
  readonly attempts: number;
  readonly cleanups: number;
  readonly last_error: string | null;
  readonly statement: string;
}

/** What happened to one statement: the engine's answer, or the SQLSTATE it failed with. */
export interface StepEvent {
  readonly version: number;
  readonly step: number;
  readonly kind: Kind;
  readonly phase: Phase;
  readonly status: string;
  /** The whole step, from BEGIN or migrate_started to its report or COMMIT. */
  readonly ms: number;
  /**
   * A step sent in one message (its lock blocks writes): that message's round trip alone, the
   * statement's wait for its lock, its work, its report and COMMIT. The longest the step can have
   * held its lock (review N1).
   */
  readonly messageMs?: number;
}

/** Where a test can stop the client as a crash would: before each call and each statement. */
export type HookPoint = 'lock' | 'adopt' | 'load' | 'next' | 'started' | 'statement' | 'report' | 'failed';

export interface MigrateOptions {
  /** The owner's connection URL, or a member's with `role`. */
  readonly url: string;
  /** SET ROLE to this role (the owner) after connecting, for an owner that can't log in. */
  readonly role?: string;
  /** The bundle file's text, passed to the engine as is. */
  readonly bundle: string;
  /** Load the bundle and list the plan in a transaction that is rolled back. */
  readonly dryRun?: boolean;
  /**
   * The install files this client carries, their texts in order (every file of sql/ripresa, by
   * name): on `3F000` at call 1, nothing is installed, so the client installs them as the owner in
   * one transaction, which records the bundle's base migration, and starts again at call 1. A dry
   * run never installs. Without them, `3F000` stops the run.
   */
  readonly install?: readonly string[];
  /**
   * The deadline of the whole lock acquisition, on a monotonic clock: every `held` retry, the
   * own-login takeover's wait for the old session to end, and the calls after it, each under
   * statement_timeout set to the time left (a call it cancels, 57014, ends the run with 55P03 once
   * migrate_unlock() released what was taken). Default 60 s.
   */
  readonly lockWaitMs?: number;
  /**
   * End a session of the owner that holds the lock (a stuck client), or one of this client's own
   * login role that set its role to the owner, and take its place.
   */
  readonly takeover?: boolean;
  /**
   * The run stops once this many attempts in a row have failed with a retryable error (55P03,
   * 40001, 40P01). Every committed report (`migrate_done`, a batch's `again` included, or
   * `migrate_cleaned`) resets the count and its back-off. Default 20.
   */
  readonly maxRetries?: number;
  /** The first back-off, doubled after each retryable error in a row, up to 5 s, jittered. Default 200 ms. */
  readonly backoffMs?: number;
  /**
   * A session the caller owns (a pooled or caller-owned connection), connected as `url` would be.
   * The loop runs on it, and every exit runs the loop's finalizer instead of closing it: `ROLLBACK`,
   * `migrate_unlock()` once the lock was asked for, and the settings the loop changes (the role,
   * both timeouts, client_connection_check_interval, default_transaction_isolation) set back as they were. When any of that fails,
   * the session is closed, and must not go back to a pool. Without it the client opens a session
   * for the run and closes it on every exit, which releases the lock with the session.
   */
  readonly session?: pg.Client;
  /**
   * Test seam (contract, "The loop", call 2): whether session `pid` is still in pg_stat_activity,
   * in place of the client's own lookup, since the server can't keep a terminated backend alive.
   */
  readonly sessionAlive?: (client: pg.Client, pid: number) => Promise<boolean>;
  readonly applicationName?: string;
  readonly log?: (line: string) => void;
  readonly hook?: (point: HookPoint, client: pg.Client, row?: NextRow) => void | Promise<void>;
}

export interface MigrateResult {
  readonly adopt: string;
  readonly loaded: readonly LoadRow[];
  readonly plan: readonly PlanRow[];
  readonly events: readonly StepEvent[];
  readonly schemaVersion: number;
}

/** The run stopped: a step failed for good, the lock stayed held, or the database can't migrate. */
export class MigrationError extends Error {
  /** The SQLSTATE it stopped on, if any. */
  readonly code: string | undefined;
  /** The step it stopped at, if any. */
  readonly row: NextRow | undefined;
  /** A cleanup error added to the error that ended the run, if cleaning up failed too. */
  cleanup?: unknown;

  constructor(message: string, code: string | undefined, row?: NextRow) {
    super(message);
    this.name = 'MigrationError';
    this.code = code;
    this.row = row;
  }
}

const RETRYABLE = new Set(['55P03', '40001', '40P01']);
const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));
/** A monotonic clock, in ms: deadlines never move with the wall clock. */
const monotonic = (): number => performance.now();
const sqlstate = (error: unknown): string | undefined => {
  const code = (error as { code?: unknown } | null)?.code;
  return typeof code === 'string' && /^[0-9A-Z]{5}$/.test(code) ? code : undefined;
};

/**
 * One of the loop's calls outside a step: a failure with a SQLSTATE stops the run, naming the call,
 * the SQLSTATE and the message (contract, "The loop", call 6); without one the connection is gone.
 */
async function call<T>(name: string, run: () => Promise<T>): Promise<T> {
  try {
    return await run();
  } catch (error) {
    const code = sqlstate(error);
    if (error instanceof MigrationError || code === undefined) throw error;
    throw new MigrationError(`${name} failed: ${code}: ${(error as Error).message}`, code);
  }
}

async function status(client: pg.Client, sql: string, values: readonly unknown[]): Promise<string> {
  return (await client.query<{ status: string }>(sql, [...values])).rows[0]!.status;
}

/** The machinery's version; explains a database that can't migrate. */
async function machinery(client: pg.Client): Promise<number> {
  try {
    return (await client.query<{ v: number }>('select ripresa.machinery_version() as v')).rows[0]!.v;
  } catch (error) {
    const code = sqlstate(error);
    const why =
      code === '3F000'
        ? 'this database has no Ripresa install: install the engine first'
        : code === '42883'
          ? 'this install predates migrations (E17): run sql/ripresa/970 to 974 on it once, as the owner, in one transaction; the next run adopts it'
          : code === '42501'
            ? `only the owner of Ripresa's schemas migrates: ${(error as Error).message}`
            : undefined;
    if (why === undefined) throw error;
    throw new MigrationError(why, code);
  }
}

/**
 * Call 1 (contract, "The loop"). On `3F000`, a client that carries the install files installs
 * them, as the owner, in one transaction, which records the bundle's base migration, and starts
 * again at call 1; a dry run, which writes nothing, says what a run would do instead.
 */
async function machineryOrInstall(client: pg.Client, options: MigrateOptions, log: (line: string) => void): Promise<number> {
  try {
    return await machinery(client);
  } catch (error) {
    if (!(error instanceof MigrationError) || error.code !== '3F000' || options.install === undefined) throw error;
    if (options.dryRun) throw new MigrationError(`${error.message}; a run would install it from the files this client carries`, error.code);
    const files = options.install;
    await call('the install', async () => {
      await client.query('begin');
      try {
        for (const text of files) await client.query(text);
        await client.query('commit');
      } catch (failure) {
        await client.query('rollback').catch(() => {});
        throw failure;
      }
    });
    log('installed the engine, which recorded the bundle\'s base migration');
    return machinery(client);
  }
}

/** A call the acquisition's deadline cut: no time was left to make it, or statement_timeout canceled it. */
const LATE = Symbol('late');

/** The acquisition's one deadline, on the monotonic clock, and the session's own statement_timeout. */
interface Deadline {
  readonly at: number;
  readonly sessionTimeout: string;
}

/**
 * One acquisition call under the deadline (contract, "The loop", call 2; the CLI's slice 5, S7):
 * statement_timeout set to the time left, as a statement of its own, and the session's value set
 * back after it, so no call runs past the deadline on the server. No call once no time is left; a
 * call that timeout cancels (57014) means the deadline passed. Either way: LATE.
 */
async function bounded<T>(client: pg.Client, deadline: Deadline, run: () => Promise<T>): Promise<T | typeof LATE> {
  const left = Math.floor(deadline.at - monotonic());
  if (left < 1) return LATE;
  const restore = async (): Promise<void> => {
    await client.query("select set_config('statement_timeout', $1, false)", [deadline.sessionTimeout]);
  };
  await client.query(`set statement_timeout = ${left}`);
  if (Math.floor(deadline.at - monotonic()) < 1) {
    await restore();
    return LATE;
  }
  let result: T | typeof LATE;
  try {
    result = await run();
  } catch (error) {
    if (sqlstate(error) !== '57014') {
      await restore().catch(() => {});
      throw error;
    }
    result = LATE;
  }
  await restore();
  return result;
}

/**
 * The deadline passed: releases whatever the session took (a canceled migrate_lock may hold key 70
 * without 71), then stops with 55P03.
 */
async function lateStop(client: pg.Client, message: string): Promise<never> {
  await client.query('select ripresa.migrate_unlock()');
  throw new MigrationError(message, '55P03');
}

/**
 * Ends a session of this client's own login role that holds the lock with its role set to the
 * owner: only a role with the login role's privileges may end it, so as the login role (SET ROLE
 * NONE), and only while that pid is still a session of it; then sets the role back. Each call runs
 * under the deadline: past it, the run stops with 55P03 naming the session.
 */
async function endOwnSession(client: pg.Client, pid: number, before: string, deadline: Deadline, options: MigrateOptions): Promise<boolean> {
  const { role, space, key } = (await client.query<{ role: string; space: number; key: number }>(`
    select current_user as role, ripresa.lock_space() as space,
           case when ripresa.migration_locks_mine() = 0 then ripresa.migration_lock_key()
                else ripresa.maintenance_lock_key() end as key`)).rows[0]!;
  const alive =
    options.sessionAlive ?? (async (c: pg.Client, p: number): Promise<boolean> => (await c.query('select 1 from pg_stat_activity where pid = $1', [p])).rows.length > 0);
  let sent = false;
  let late = false;
  await client.query('set role none');
  try {
    // Retry the missing key after the handoff. Signal only the same session still holding it.
    const check = await bounded(client, deadline, () => client.query<{ acquired: boolean; started: string | null }>(`
      select pg_try_advisory_lock($1, $2) as acquired,
             (select backend_start::text from pg_catalog.pg_stat_activity
               where pid = $3 and usename = session_user and backend_start < $4::timestamptz) as started`, [space, key, pid, before]));
    if (check === LATE) late = true;
    else {
      const { acquired, started } = check.rows[0]!;
      if (!acquired && started !== null) {
        const signal = await bounded(client, deadline, () => client.query(`
          select pg_terminate_backend(a.pid) from pg_catalog.pg_stat_activity a join pg_catalog.pg_locks l on l.pid = a.pid
         where a.pid = $1 and a.usename = session_user and a.backend_start = $2::timestamptz
           and l.locktype = 'advisory' and l.granted and l.objsubid = 2
           and l.database = (select oid from pg_catalog.pg_database where datname = current_database())
           and l.classid = $3::oid and l.objid = $4::oid limit 1`, [pid, started, space, key]));
        if (signal === LATE) late = true;
        else sent = signal.rows.length > 0;
      }
    }
    while (sent && !late) {
      const there = await bounded(client, deadline, () => alive(client, pid));
      if (there === false) break;
      late = there === LATE || monotonic() >= deadline.at;
      if (!late) await sleep(Math.min(50, Math.max(0, deadline.at - monotonic())));
    }
  } finally {
    await client.query("select set_config('role', $1, false)", [role]);
  }
  if (late) await lateStop(client, `session ${pid}, which holds the migration lock, didn't end before the lock's deadline`);
  return sent;
}

async function takeLock(client: pg.Client, options: MigrateOptions, log: (line: string) => void): Promise<LockRow> {
  if (options.takeover) {
    await client.query(`set local role none;
      select pg_catalog.set_config('ripresa.migrate_caller_start', backend_start::text, false)
      from pg_catalog.pg_stat_activity where pid = pg_catalog.pg_backend_pid()`);
  }
  const at = monotonic() + (options.lockWaitMs ?? 60_000);
  const deadline: Deadline = { at, sessionTimeout: (await client.query<{ t: string }>("select current_setting('statement_timeout') as t")).rows[0]!.t };
  let said = '';
  let ended: number | null = null;
  let last: LockRow | undefined;
  const heldStop = (): Promise<never> =>
    lateStop(client, last === undefined ? "the lock's deadline passed before migrate_lock answered" : `the migration lock is held: ${last.advice}`);
  // Each holder's takeover answer, when the engine audited it (statement_timestamp of that call).
  const audited = new Map<number, string>();
  let again: number | null = null;
  let asked = '';
  for (;;) {
    const lock = await bounded(client, deadline, async () => {
      const { asked: at, ...row } = (await client.query<LockRow & { asked: string }>('select *, statement_timestamp()::text as asked from ripresa.migrate_lock($1)', [options.takeover ?? false])).rows[0]!;
      asked = at;
      return row as LockRow;
    });
    if (lock === LATE) return heldStop();
    if (lock.status === 'takeover') {
      // The engine audited the takeover (migrate_takeover) in a call of its own, which committed,
      // without signalling this holder. Ask again at once to end only a holder so audited.
      const pid = lock.pid!;
      if (again === pid) await sleep(Math.min(50, Math.max(0, deadline.at - monotonic())));
      else if (!audited.has(pid)) log(`taking the migration lock over from session ${pid}: audited (migrate_takeover) before it is ended`);
      if (!audited.has(pid)) audited.set(pid, asked);
      again = pid;
      continue;
    }
    again = null;
    // An answer that came back within its timeout is accepted, the deadline passed meanwhile or not.
    if (lock.status === 'acquired' || lock.status === 'taken over') {
      const from = lock.status === 'taken over' ? lock.pid : ended;
      if (from !== null) log(`took the migration lock over from session ${from}`);
      return lock;
    }
    last = lock;
    if (lock.status === 'held by your login role') {
      log(`ending session ${lock.pid} of this client's login role, which holds the migration lock with its role set to the owner`);
      if (await endOwnSession(client, lock.pid!, audited.get(lock.pid!) ?? asked, deadline, options)) ended = lock.pid;
      continue;
    }
    if (lock.advice !== said) log(`waiting for the migration lock: ${(said = lock.advice ?? '')}`);
    if (monotonic() >= deadline.at) return heldStop();
    await sleep(Math.min(1_000, Math.max(0, deadline.at - monotonic())));
  }
}

function int(n: number): string {
  if (!Number.isSafeInteger(n)) throw new Error(`not an integer: ${n}`);
  return String(n);
}

function rowCount(result: pg.QueryResult | pg.QueryResult[]): number {
  const last = Array.isArray(result) ? result[result.length - 1] : result;
  return last?.rowCount ?? 0;
}

/** Runs one row of migrate_next and reports it; returns the engine's last answer. */
async function runStep(
  client: pg.Client,
  row: NextRow,
  hook: MigrateOptions['hook'] & {},
  committed: () => void,
): Promise<{ answer: string; messageMs?: number }> {
  const ms = (n: number): number => Math.max(0, Math.trunc(n));
  if (row.phase === 'run' && row.kind !== 'nontx') {
    // tx, batch, check: the statement and its report commit together, in a transaction that
    // migrate_begin marks as the step's; a batch runs again while the engine answers again.
    // migrate_begin also sets standard_conforming_strings on for the transaction, and the server
    // lexes a message whole when it arrives, so the call goes in a message before the statement's
    // (review 3, N1): the statement is lexed as format 1 read it, whatever the session's setting.
    for (;;) {
      await client.query('begin');
      try {
        await client.query('select ripresa.migrate_begin($1, $2)', [row.version, row.step]);
        await client.query(`set local lock_timeout = ${ms(row.lock_timeout_ms)}`);
        await client.query(`set local statement_timeout = ${ms(row.statement_timeout_ms)}`);
        await hook('statement', client, row);
        if (row.lock_timeout_ms > 0) {
          // Its lock blocks writes (such a step is a tx step, a catalog-only change): the
          // statement, its report and COMMIT in one message, so the step holds its lock across no
          // round trip. The newline ends a trailing line comment; version and step are integers.
          const t0 = performance.now();
          const results = (await client.query(
            `${row.statement}\n;\nselect ripresa.migrate_done(${int(row.version)}, ${int(row.step)}) as status;\ncommit`,
          )) as unknown as pg.QueryResult<{ status: string }>[];
          committed();
          return { answer: results.at(-2)!.rows[0]!.status, messageMs: performance.now() - t0 };
        }
        const rows = rowCount((await client.query(row.statement)) as pg.QueryResult | pg.QueryResult[]);
        await hook('report', client, row);
        const answer = await status(client, 'select ripresa.migrate_done($1, $2, $3) as status', [row.version, row.step, rows]);
        await client.query('commit');
        // A committed report, a batch's again included: the errors in a row start again from none.
        committed();
        if (answer !== 'again') return { answer };
      } catch (error) {
        await client.query('rollback').catch(() => {});
        throw error;
      }
    }
  }
  // nontx, outside any transaction: started first, so an interruption leaves a trace; a cleanup
  // is reported once it has run to its end.
  if (row.phase === 'run') {
    await hook('started', client, row);
    await status(client, 'select ripresa.migrate_started($1, $2) as status', [row.version, row.step]);
  }
  await client.query(`set lock_timeout = ${ms(row.lock_timeout_ms)}`);
  await client.query(`set statement_timeout = ${ms(row.statement_timeout_ms)}`);
  try {
    await hook('statement', client, row);
    await client.query(row.statement);
  } catch (error) {
    await client.query('reset lock_timeout').catch(() => {});
    await client.query('reset statement_timeout').catch(() => {});
    throw error;
  }
  await client.query('reset lock_timeout');
  await client.query('reset statement_timeout');
  await hook('report', client, row);
  const answer =
    row.phase === 'run'
      ? await status(client, 'select ripresa.migrate_done($1, $2) as status', [row.version, row.step])
      : await status(client, 'select ripresa.migrate_cleaned($1, $2) as status', [row.version, row.step]);
  committed();
  return { answer };
}

/** What the loop changes in a session: saved from a caller's session, set back by the finalizer. */
interface Saved {
  readonly role: string;
  readonly lock_timeout: string;
  readonly statement_timeout: string;
  readonly caller_start: string | null;
  readonly check_interval: string;
  readonly isolation: string;
}

/** Adds a cleanup error to the error that ended the run, never in its place. */
function addCleanup(error: unknown, cleanup: unknown): void {
  if (!(error instanceof Error)) return;
  const code = sqlstate(cleanup);
  (error as Error & { cleanup?: unknown }).cleanup = cleanup;
  error.message += `; cleaning up the session failed too${code === undefined ? '' : ` (${code})`}: ${(cleanup as Error)?.message ?? String(cleanup)}, so it was closed`;
}

/**
 * The finalizer every exit runs on a session the caller owns (contract, "The loop"): ROLLBACK
 * (a warning when no transaction is open), migrate_unlock() once the lock was asked for, which
 * releases whichever of its keys the session holds, then the settings the loop changed, the role
 * last, since migrate_unlock runs as the owner. When any of it fails, the session is closed, and
 * the error is returned to be added to the run's.
 */
async function finalize(client: pg.Client, saved: Saved | undefined, asked: boolean): Promise<unknown> {
  try {
    await client.query('rollback');
    if (asked) await client.query('select ripresa.migrate_unlock()');
    if (saved !== undefined) {
      await client.query(
        "select set_config('lock_timeout', $1, false), set_config('statement_timeout', $2, false), set_config('client_connection_check_interval', $3, false), set_config('default_transaction_isolation', $4, false), set_config('ripresa.migrate_caller_start', $5, false)",
        [saved.lock_timeout, saved.statement_timeout, saved.check_interval, saved.isolation, saved.caller_start],
      );
      await client.query("select set_config('role', $1, false)", [saved.role]);
    }
    return undefined;
  } catch (error) {
    await closeConnection(client);
    return error;
  }
}

/**
 * Runs every migration of the bundle this database hasn't applied, or lists them (dryRun). Every
 * exit cleans up (contract, "The loop"): success, a stop, an error before or during a step, a
 * failed dry run, a thrown hook (cancellation), the lock's deadline, and a lock taken only in part.
 * On a session it opened, by closing it, which ends the session and releases its advisory locks;
 * on a caller's session, by the finalizer. The error that ended the run is the one thrown, a cleanup
 * error added to it.
 */
export async function migrate(options: MigrateOptions): Promise<MigrateResult> {
  // A dry run changes nothing and ends no session: a takeover with it is refused before connecting.
  if (options.dryRun === true && options.takeover === true) throw new Error('a dry run changes nothing and ends no session: takeover is refused with dryRun');
  const owned = options.session === undefined;
  const client = options.session ?? new pg.Client({ connectionString: options.url, application_name: options.applicationName ?? 'ripresa-migrate' });
  const state: { saved?: Saved; asked: boolean } = { asked: false };
  let result: MigrateResult;
  try {
    if (owned) {
      await client.connect();
      client.on('error', () => {}); // a connection lost between queries fails the next query instead
    }
    result = await run(client, options, owned, state);
  } catch (error) {
    if (owned) await closeConnection(client);
    else {
      const cleanup = await finalize(client, state.saved, state.asked);
      if (cleanup !== undefined) addCleanup(error, cleanup);
    }
    throw error;
  }
  if (owned) await closeConnection(client);
  else {
    const cleanup = await finalize(client, state.saved, state.asked);
    if (cleanup !== undefined) {
      const code = sqlstate(cleanup);
      throw Object.assign(
        new MigrationError(`the run finished, but cleaning up its session failed: ${code ?? ''}${code === undefined ? '' : ': '}${(cleanup as Error)?.message ?? String(cleanup)}, so it was closed`, code),
        { cleanup },
      );
    }
  }
  return result;
}

async function run(client: pg.Client, options: MigrateOptions, owned: boolean, state: { saved?: Saved; asked: boolean }): Promise<MigrateResult> {
  const log = options.log ?? ((): void => {});
  const hook = options.hook ?? ((): void => {});
  const events: StepEvent[] = [];
  if (!owned) {
    state.saved = (
      await client.query<Saved>(
        "select current_setting('role') as role, current_setting('lock_timeout') as lock_timeout, current_setting('statement_timeout') as statement_timeout, current_setting('client_connection_check_interval') as check_interval, current_setting('default_transaction_isolation') as isolation, current_setting('ripresa.migrate_caller_start', true) as caller_start",
      )
    ).rows[0]!;
  }
  if (options.role !== undefined) await client.query("select set_config('role', $1, false)", [options.role]);
  // The server aborts a statement whose client has gone, so a killed client leaves no orphan; the
  // engine's calls are designed at READ COMMITTED, which the session runs at (STATUS.md's decision).
  await client.query("set client_connection_check_interval = '1s'");
  await client.query("set default_transaction_isolation = 'read committed'");
  log(`machinery ${await machineryOrInstall(client, options, log)}`);
  await hook('lock', client);
  state.asked = true;
  await call('migrate_lock', () => takeLock(client, options, log));
  if (options.dryRun) {
    await client.query('begin');
    // A dry run's transaction, which the engine audits nothing in (contract, "The loop").
    await client.query("select set_config('ripresa.migrate_dry_run', 'on', true)");
  }
  await hook('adopt', client);
  const adopt = await call('migrate_adopt', () => status(client, 'select ripresa.migrate_adopt($1::jsonb) as status', [options.bundle]));
  if (adopt === 'adopted') log('adopted the install as the bundle\'s base migration');
  await hook('load', client);
  const loaded = await call('migrate_load', async () => (await client.query<LoadRow>('select * from ripresa.migrate_load($1::jsonb)', [options.bundle])).rows);
  log(`bundle: ${loaded.map((m) => `${m.version} ${m.status}`).join(', ')}`);
  if (options.dryRun) {
    const plan = await call('migrate_plan', async () => (await client.query<PlanRow>('select * from ripresa.migrate_plan()')).rows);
    const version = await call('schema_version', async () => (await client.query<{ v: number }>('select ripresa.schema_version() as v')).rows[0]!.v);
    await client.query('rollback');
    // A ROLLBACK leaves session-level locks held: the lock goes now, not when the session ends.
    await call('migrate_unlock', () => client.query('select ripresa.migrate_unlock()'));
    return { adopt, loaded, plan, events, schemaVersion: version };
  }
  // Failed attempts in a row: every committed report sets it back to none, and the back-off with it.
  let failures = 0;
  const committed = (): void => {
    failures = 0;
  };
  const maxFailures = Math.max(1, options.maxRetries ?? 20);
  for (;;) {
    await hook('next', client);
    const row = await call('migrate_next', async () => (await client.query<NextRow>('select * from ripresa.migrate_next()')).rows[0]);
    if (row === undefined) break;
    const label = `${row.version}.${row.step} ${row.kind} ${row.phase}`;
    const t0 = performance.now();
    try {
      const { answer, messageMs } = await runStep(client, row, hook, committed);
      events.push({ ...pick(row), status: answer, ms: performance.now() - t0, ...(messageMs === undefined ? {} : { messageMs }) });
      log(`${label}: ${answer} in ${Math.round(performance.now() - t0)} ms`);
    } catch (error) {
      const code = sqlstate(error);
      if (code === undefined) throw error; // the connection is gone: nothing to report on
      const message = `${code}: ${(error as Error).message}`;
      events.push({ ...pick(row), status: code, ms: performance.now() - t0 });
      try {
        await hook('failed', client, row);
        await status(client, 'select ripresa.migrate_failed($1, $2, $3) as status', [row.version, row.step, message]);
      } catch (failure) {
        // migrate_failed itself failed: stop, naming it; the connection gone: nothing to report.
        const failed = sqlstate(failure);
        if (failed === undefined) throw error;
        throw new MigrationError(
          `migrate_failed failed: ${failed}: ${(failure as Error).message}, reporting migration ${row.version} step ${row.step} (${row.kind}, ${row.phase}): ${message}`,
          failed,
          row,
        );
      }
      const stopped = `migration ${row.version} step ${row.step} (${row.kind}, ${row.phase}) failed: ${message}`;
      if (!RETRYABLE.has(code)) throw new MigrationError(stopped, code, row);
      failures += 1;
      if (failures >= maxFailures) throw new MigrationError(`${stopped}, after ${failures} failed attempts in a row, so the run stops`, code, row);
      const pause = Math.min((options.backoffMs ?? 200) * 2 ** (failures - 1), 5_000) * (0.5 + Math.random());
      log(`${label}: ${code} after ${Math.round(performance.now() - t0)} ms, again in ${Math.round(pause)} ms`);
      await sleep(pause);
    }
  }
  const version = await call('schema_version', async () => (await client.query<{ v: number }>('select ripresa.schema_version() as v')).rows[0]!.v);
  await call('migrate_unlock', () => client.query('select ripresa.migrate_unlock()'));
  return { adopt, loaded, plan: [], events, schemaVersion: version };
}

function pick(row: NextRow): Pick<StepEvent, 'version' | 'step' | 'kind' | 'phase'> {
  return { version: row.version, step: row.step, kind: row.kind, phase: row.phase };
}
