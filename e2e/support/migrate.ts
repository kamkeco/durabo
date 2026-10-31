// The reference migration client (E17): the loop of the contract's section "Upgrades and history
// (E17)", as the SDKs and the CLI implement it. The engine (sql/ripresa/970 to 974) decides what
// runs next; this client runs the statement it is handed under the timeouts it is handed, reports
// what happened, and decides nothing. It never parses the bundle or builds SQL from it: it passes
// the bundle's text to the engine as is, and runs the statements migrate_next returns. It runs as
// the owner, on one connection that holds the migration lock for its whole run, directly or
// through a pooler in session mode.

import pg from 'pg';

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
  readonly status: 'acquired' | 'held' | 'taken over' | 'held by your login role';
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
  /** How long to wait for the migration lock. Default 60 s. */
  readonly lockWaitMs?: number;
  /**
   * End a session of the owner that holds the lock (a stuck client), or one of this client's own
   * login role that set its role to the owner, and take its place.
   */
  readonly takeover?: boolean;
  /** Retryable errors (55P03, 40001, 40P01) in a row before giving up. Default 20. */
  readonly maxRetries?: number;
  /** The first back-off, doubled after each retryable error, up to 5 s, jittered. Default 200 ms. */
  readonly backoffMs?: number;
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

  constructor(message: string, code: string | undefined, row?: NextRow) {
    super(message);
    this.name = 'MigrationError';
    this.code = code;
    this.row = row;
  }
}

const RETRYABLE = new Set(['55P03', '40001', '40P01']);
const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));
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
 * Ends a session of this client's own login role that holds the lock with its role set to the
 * owner: only a role with the login role's privileges may end it, so as the login role (SET ROLE
 * NONE), and only while that pid is still a session of it; then sets the role back.
 */
async function endOwnSession(client: pg.Client, pid: number, deadline: number): Promise<void> {
  const role = (await client.query<{ role: string }>('select current_user as role')).rows[0]!.role;
  await client.query('set role none');
  try {
    await client.query('select pg_terminate_backend(a.pid, 5000) from pg_stat_activity as a where a.pid = $1 and a.usename = session_user', [pid]);
    while ((await client.query('select 1 from pg_stat_activity where pid = $1', [pid])).rows.length > 0) {
      if (Date.now() >= deadline) throw new MigrationError(`session ${pid}, which holds the migration lock, didn't end`, '55P03');
      await sleep(50);
    }
  } finally {
    await client.query("select set_config('role', $1, false)", [role]);
  }
}

async function takeLock(client: pg.Client, options: MigrateOptions, log: (line: string) => void): Promise<LockRow> {
  const deadline = Date.now() + (options.lockWaitMs ?? 60_000);
  let said = '';
  let ended: number | null = null;
  for (;;) {
    const lock = (await client.query<LockRow>('select * from ripresa.migrate_lock($1)', [options.takeover ?? false])).rows[0]!;
    if (lock.status === 'held by your login role') {
      log(`ending session ${lock.pid} of this client's login role, which holds the migration lock with its role set to the owner`);
      await endOwnSession(client, lock.pid!, deadline);
      ended = lock.pid;
      continue;
    }
    if (lock.status !== 'held') {
      const from = lock.status === 'taken over' ? lock.pid : ended;
      if (from !== null) log(`took the migration lock over from session ${from}`);
      return lock;
    }
    if (lock.advice !== said) log(`waiting for the migration lock: ${(said = lock.advice ?? '')}`);
    if (Date.now() >= deadline) throw new MigrationError(`the migration lock is held: ${lock.advice}`, '55P03');
    await sleep(Math.min(1_000, Math.max(0, deadline - Date.now())));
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
async function runStep(client: pg.Client, row: NextRow, hook: MigrateOptions['hook'] & {}): Promise<{ answer: string; messageMs?: number }> {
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
          return { answer: results.at(-2)!.rows[0]!.status, messageMs: performance.now() - t0 };
        }
        const rows = rowCount((await client.query(row.statement)) as pg.QueryResult | pg.QueryResult[]);
        await hook('report', client, row);
        const answer = await status(client, 'select ripresa.migrate_done($1, $2, $3) as status', [row.version, row.step, rows]);
        await client.query('commit');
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
  return {
    answer:
      row.phase === 'run'
        ? await status(client, 'select ripresa.migrate_done($1, $2) as status', [row.version, row.step])
        : await status(client, 'select ripresa.migrate_cleaned($1, $2) as status', [row.version, row.step]),
  };
}

/** Runs every migration of the bundle this database hasn't applied, or lists them (dryRun). */
export async function migrate(options: MigrateOptions): Promise<MigrateResult> {
  const log = options.log ?? ((): void => {});
  const hook = options.hook ?? ((): void => {});
  const client = new pg.Client({ connectionString: options.url, application_name: options.applicationName ?? 'ripresa-migrate' });
  await client.connect();
  client.on('error', () => {}); // a connection lost between queries fails the next query instead
  const events: StepEvent[] = [];
  try {
    if (options.role !== undefined) await client.query("select set_config('role', $1, false)", [options.role]);
    // The server aborts a statement whose client has gone, so a killed client leaves no orphan.
    await client.query("set client_connection_check_interval = '1s'");
    log(`machinery ${await machinery(client)}`);
    await hook('lock', client);
    await call('migrate_lock', () => takeLock(client, options, log));
    if (options.dryRun) await client.query('begin');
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
      let retries = 0;
      for (;;) {
      await hook('next', client);
      const row = await call('migrate_next', async () => (await client.query<NextRow>('select * from ripresa.migrate_next()')).rows[0]);
      if (row === undefined) break;
      const label = `${row.version}.${row.step} ${row.kind} ${row.phase}`;
      const t0 = performance.now();
      try {
        const { answer, messageMs } = await runStep(client, row, hook);
        events.push({ ...pick(row), status: answer, ms: performance.now() - t0, ...(messageMs === undefined ? {} : { messageMs }) });
        log(`${label}: ${answer} in ${Math.round(performance.now() - t0)} ms`);
        retries = 0;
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
        if (RETRYABLE.has(code) && retries < (options.maxRetries ?? 20)) {
          const pause = Math.min((options.backoffMs ?? 200) * 2 ** retries, 5_000) * (0.5 + Math.random());
          retries += 1;
          log(`${label}: ${code} after ${Math.round(performance.now() - t0)} ms, again in ${Math.round(pause)} ms`);
          await sleep(pause);
          continue;
        }
        throw new MigrationError(`migration ${row.version} step ${row.step} (${row.kind}, ${row.phase}) failed: ${message}`, code, row);
      }
    }
    const version = await call('schema_version', async () => (await client.query<{ v: number }>('select ripresa.schema_version() as v')).rows[0]!.v);
    await call('migrate_unlock', () => client.query('select ripresa.migrate_unlock()'));
    return { adopt, loaded, plan: [], events, schemaVersion: version };
  } finally {
    await Promise.race([client.end().catch(() => {}), sleep(2_000)]);
  }
}

function pick(row: NextRow): Pick<StepEvent, 'version' | 'step' | 'kind' | 'phase'> {
  return { version: row.version, step: row.step, kind: row.kind, phase: row.phase };
}
