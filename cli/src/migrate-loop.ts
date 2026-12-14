// The client of E17's migration loop (contract, "Upgrades and history (E17)", "The loop"), as
// `ripresa migrate` runs it; e2e/support/migrate.ts is the reference client it follows call for
// call. The engine (sql/ripresa/970 to 974) plans and records every step: this runs the statement
// it is handed, under the timeouts it is handed, reports what happened, and decides nothing. It
// passes the bundle's text to the engine as is, never parsing it, and makes every call, statement
// and cleanup on the one session that holds the migration lock.

import { randomUUID } from 'node:crypto';

import type pg from 'pg';
import { sqlstate } from 'ripresa/admin';

import { CliError, type ErrorKind, type Target, toCliError } from './errors.ts';

export type Kind = 'tx' | 'batch' | 'check' | 'nontx';
export type Phase = 'run' | 'cleanup';

/** A row of ripresa.migrate_next(). */
export interface NextRow {
  readonly backend_pid: number;
  readonly version: number;
  readonly step: number;
  readonly kind: Kind;
  readonly phase: Phase;
  readonly statement: string;
  readonly lock_timeout_ms: number;
  readonly statement_timeout_ms: number;
}

/** A row of ripresa.migrate_load(): installed, adopted, applied, in progress, replaced, registered or newer. */
export interface LoadRow {
  readonly version: number;
  readonly name: string;
  readonly status: string;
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
  readonly estimate_ms: number;
  readonly attempts: number;
  readonly cleanups: number;
  readonly last_error: string | null;
  readonly statement: string;
}

/** What one statement came to: the engine's answer, or the SQLSTATE it failed with. */
export interface StepEvent {
  /** One ID per invocation. The PID identifies the backend in samples of other sessions blocked by it. */
  readonly run_id: string;
  readonly backend_pid: number;
  readonly version: number;
  readonly step: number;
  readonly kind: Kind;
  readonly phase: Phase;
  readonly status: string;
  /** The step's attempt in this run, from 1, which a step sent in one message names in its leading comment. */
  readonly attempt: number;
  /** The whole step, from BEGIN or migrate_started to its report or COMMIT. */
  readonly ms: number;
  /** A step sent in one message (its lock blocks writes): that message alone, to its COMMIT or, failed, its ROLLBACK, including time waiting for locks. */
  readonly message_ms?: number;
}

export interface LoopOptions {
  /** The caller keeps the timings even when a later step or report fails. */
  readonly events: StepEvent[];
  /** The bundle file's text. */
  readonly bundle: string;
  readonly dryRun: boolean;
  /** End a stuck session of the owner, or of this login role, that holds the lock. */
  readonly takeover: boolean;
  /** How long to wait for the lock while another session holds it. */
  readonly lockWaitMs: number;
  /** Progress, a line at a time. */
  readonly log: (line: string) => void;
  /** Failed attempts in a row that stop the run (default 20). */
  readonly maxFailures?: number;
  /** The first back-off after a retryable error, doubled after each one in a row up to 25 times it (default 200 ms, so 5 s). */
  readonly backoffMs?: number;
}

export interface LoopResult {
  /** acquired, or taken over from a session. */
  readonly lock: { readonly status: string; readonly from: number | null };
  readonly adopt: string;
  readonly loaded: readonly LoadRow[];
  /** The dry run's plan; empty otherwise. */
  readonly plan: readonly PlanRow[];
  readonly schemaVersion: number;
}

const RETRYABLE = new Set(['55P03', '40001', '40P01']);
const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));
/** A monotonic clock, in ms: a deadline never moves with the wall clock. */
const now = (): number => performance.now();
const RESUMES = 'run `ripresa migrate` again: the engine recorded every step that finished, and the next run resumes where this one stopped (a step that was interrupted outside a transaction gets its cleanup first)';

/** The connection is gone (no SQLSTATE): the run has ended, and the next one resumes. */
function lost(error: unknown, target: Target): CliError {
  const mapped = toCliError(error, target, 'command');
  return mapped.kind === 'connection' ? new CliError('connection', mapped.message, RESUMES) : mapped;
}

const REPLACE = 'its release is broken and needs one whose migration replaces this one (docs/cli.md, migrate)';

/**
 * E17's refusals that need advice of their own (CLI slice 6, item 9; contract, "Upgrades and
 * history (E17)", "Errors the calls raise"), known by SQLSTATE and the engine's message, which the
 * error shows as it is. Each comes from the owner's own session, so none gets the advice call 1's
 * 42501 gives a role that isn't the owner. 25000 and the 42501 of "the cluster's roles, role
 * settings, ..." are E17's round 7, as its contract text has them.
 */
function refusal(code: string, message: string): { kind: ErrorKind; fix: string } | undefined {
  if (code === '42501' && /belong to another role than their owner/.test(message)) {
    return {
      kind: 'refused',
      fix: `a report makes every privilege in Ripresa's schemas exactly what the role map says, which it can't while an object there belongs to another role, so nothing of the step committed: give each object the message names to the owner (ALTER ... OWNER TO) or drop it, then ${RESUMES}; if the step itself gave one away, ${REPLACE}`,
    };
  }
  if (code === '42501' && /migration step changed (role memberships|the cluster's roles)/.test(message)) {
    return {
      kind: 'refused',
      fix: `nothing of the step committed: a release never writes the cluster's roles, memberships, role settings, tablespaces, parameter privileges or databases, which are the operator's. If an event trigger or a function of this database wrote them during the step (select evtname, evtevent, evtfoid::regproc from pg_event_trigger), disable it for the migration, then ${RESUMES}; otherwise ${REPLACE}`,
    };
  }
  if (code === '55000' && /track_counts was turned off in the step's transaction/.test(message)) {
    return { kind: 'refused', fix: `the step's statement turned track_counts off in its own transaction, so its report couldn't tell what the step wrote, and nothing of it committed: a release's step never does that, so ${REPLACE}` };
  }
  if (code === '55000' && /track_counts is off/.test(message)) {
    return {
      kind: 'refused',
      fix: `the engine tells from a step's transaction's counts of rows written whether the step wrote the cluster's roles or memberships, so it runs no step while track_counts is off for this session: turn it back on (its default) where it was turned off (postgresql.conf or ALTER SYSTEM, ALTER DATABASE or ALTER ROLE ... SET, -c track_counts=off in PGOPTIONS or the URL's options), then run \`ripresa migrate\` again; nothing of the step ran`,
    };
  }
  if (code === '22023' && /a REINDEX \.\.\. CONCURRENTLY rebuilds indexes that exist/.test(message)) {
    return {
      kind: 'schema',
      fix: 'format 1 allows a REINDEX ... CONCURRENTLY only as a nontx step\'s cleanup: as a statement, its postcondition holds before it runs, so the step would be recorded done without running. Rebuild an index as two nontx steps instead, CREATE INDEX CONCURRENTLY of a new one and DROP INDEX CONCURRENTLY of the old; a release\'s bundle never has one, so run the bundle this CLI carries (unset RIPRESA_BUNDLE)',
    };
  }
  if (code === '25000' && /migration loop runs at READ COMMITTED/.test(message)) {
    return {
      kind: 'refused',
      fix: `the loop runs at READ COMMITTED, which the CLI asks for when it connects (-c default_transaction_isolation=read\\ committed), so something made this session's transactions REPEATABLE READ or SERIALIZABLE: a step's statement (SET default_transaction_isolation, SET SESSION CHARACTERISTICS), which a release never runs, or a pooler or proxy that drops the CLI's startup options in front of a server whose default is another level. Connected to PostgreSQL itself, ${RESUMES}`,
    };
  }
  return undefined;
}

/**
 * A call of the loop outside a step failed: stop, naming the call, the SQLSTATE and the message
 * (contract, "The loop", call 6), with the exit code of what the engine said.
 */
function callFailed(name: string, error: unknown, target: Target): CliError {
  const code = sqlstate(error);
  if (code === undefined) return lost(error, target);
  const message = `${name} failed at ${target.description}: ${code}: ${(error as Error).message}`;
  // E17's refusals with advice of their own come first: a report's 42501 never gets the owner's.
  const known = refusal(code, (error as Error).message);
  if (known !== undefined) return new CliError(known.kind, known.kind === 'schema' ? `the engine refused the bundle: ${message}` : message, known.fix);
  if (code === '42501') {
    return /\bCREATE\b/.test((error as Error).message)
      ? new CliError('permission', message, 'revoke CREATE on the ripresa and ripresa_v1 schemas from every role but the owner (`select * from ripresa_v1.configure_grants(\'{}\')` does), then run migrate again')
      : new CliError('permission', message, 'run migrate as the owner of Ripresa\'s schemas, or as a member of it with --role <owner>');
  }
  if (code === '22023') {
    return new CliError('schema', `the engine refused the bundle: ${message}`, /replaced/.test((error as Error).message)
      ? 'a later release replaced a migration of this bundle here: migrate with the CLI of that release or a newer one'
      : 'run the bundle this CLI carries, unchanged (unset RIPRESA_BUNDLE); a database installed or migrated from another release\'s bundle needs that release\'s CLI');
  }
  if (code === '55000') {
    return new CliError('schema', message, 'the message says what the database records that this bundle can\'t go on from: a migration a newer release registered goes on with that release\'s CLI');
  }
  const mapped = toCliError(error, target, 'command');
  return mapped.kind === 'internal' ? new CliError('internal', message, mapped.fix) : mapped;
}

async function call<T>(name: string, target: Target, run: () => Promise<T>): Promise<T> {
  try {
    return await run();
  } catch (error) {
    throw error instanceof CliError ? error : callFailed(name, error, target);
  }
}

async function status(client: pg.Client, sql: string, values: readonly unknown[]): Promise<string> {
  return ((await client.query<{ status: string }>(sql, [...values])).rows[0] as { status: string }).status;
}

/** Call 1: the machinery's version; explains a database this client can't migrate. */
async function machinery(client: pg.Client, target: Target): Promise<number> {
  try {
    return ((await client.query<{ v: number }>('select ripresa.machinery_version() as v')).rows[0] as { v: number }).v;
  } catch (error) {
    const code = sqlstate(error);
    if (code === '3F000') throw new CliError('schema', `no Ripresa install at ${target.description}: ${(error as Error).message}`, 'run `ripresa migrate` again: it installs the engine into a database without one');
    if (code === '42883') {
      throw new CliError('schema', `the install at ${target.description} predates migrations (E17): it has no ripresa.machinery_version()`,
        'adopt it: run this release\'s sql/ripresa/970 to 974 on it once, as the owner, in one transaction (psql -1 -f 970_migrations.sql -f 971_migrate_lock.sql ...); the next `ripresa migrate` adopts it');
    }
    if (code === '42501') {
      throw new CliError('permission', `only the owner of Ripresa's schemas migrates (${target.description}): ${(error as Error).message}`,
        'run migrate as the owner of the ripresa and ripresa_v1 schemas, or as a member of it with --role <owner>');
    }
    throw callFailed('machinery_version', error, target);
  }
}

/** The lock's one deadline has passed, during a call or before one: what to report, once the session released what it took. */
class Late extends Error {
  readonly error: CliError;

  constructor(error: CliError) {
    super(error.message);
    this.error = error;
  }
}

/**
 * The acquisition's one deadline, --lock-wait-ms from its start on a monotonic clock (STATUS, "One
 * deadline for the whole lock acquisition" and "Every acquisition call runs under statement_timeout
 * set to the time left"). Before each call, statement_timeout is set to the time left, as its own
 * statement, so a call the engine holds (the owner's takeover waits there for the session it ends)
 * is canceled at the deadline (57014); with no time left, no call is made. Either is `Late`. The
 * session's own value is put back once the acquisition is over.
 */
class LockDeadline {
  readonly #client: pg.Client;
  readonly #at: number;
  readonly #session: string;
  #changed = false;

  constructor(client: pg.Client, ms: number, session: string) {
    this.#client = client;
    this.#at = now() + ms;
    this.#session = session;
  }

  /** The whole milliseconds left, 0 once the deadline has passed. */
  left(): number {
    return Math.max(0, Math.floor(this.#at - now()));
  }

  /** One acquisition call under the time left; `late` says what to report when there is none, or none was enough. */
  async call<T>(run: () => Promise<T>, late: () => CliError): Promise<T> {
    const left = this.left();
    if (left < 1) throw new Late(late());
    await this.#client.query(`set statement_timeout = ${left}`);
    this.#changed = true;
    if (this.left() < 1) throw new Late(late());
    try {
      return await run();
    } catch (error) {
      if (sqlstate(error) === '57014') throw new Late(late());
      throw error;
    }
  }

  /** The session's own statement_timeout back, if a call changed it; a SET that the short timeout it replaces cancels is tried again. */
  async restore(): Promise<void> {
    for (let tries = 1; this.#changed; tries++) {
      try {
        await this.#client.query("select set_config('statement_timeout', $1, false)", [this.#session]);
        this.#changed = false;
      } catch (error) {
        if (sqlstate(error) !== '57014' || tries >= 5) throw error;
      }
    }
  }
}

/**
 * Ends a session of this client's own login role that holds the lock with its role set to the
 * owner: as the login role (SET ROLE NONE), only while that pid is still a session of it, then
 * the role set back (call 2, "held by your login role"). Every call is one of the acquisition's,
 * under its deadline. pg_terminate_backend is called without its timeout, so it doesn't wait, and
 * its answer, false or a warning included, proves nothing: the session is gone once
 * pg_stat_activity no longer shows it, looked for every 50 ms until the deadline.
 */
async function endOwnSession(client: pg.Client, pid: number, before: string, deadline: LockDeadline, waitMs: number, target: Target): Promise<boolean> {
  const late = (): CliError => new CliError('held', `session ${pid} at ${target.description}, which holds the migration lock, didn't end within --lock-wait-ms (${waitMs} ms)`,
    `see why it doesn't end (pg_stat_activity shows session ${pid}'s state and wait event: a backend blocked in a program or a write ends once that returns), then run \`ripresa migrate --takeover\` again`);
  // The owner takes 70 then 71, so the first missing key is the one just handed off.
  const { role, space, key } = (await deadline.call(() => client.query<{ role: string; space: number; key: number }>(`
    select current_user as role, ripresa.lock_space() as space,
           case when ripresa.migration_locks_mine() = 0 then ripresa.migration_lock_key()
                else ripresa.maintenance_lock_key() end as key`), late)).rows[0]!;
  await deadline.call(() => client.query('set role none'), late);
  let sent = false;
  try {
    // The holder may have unlocked between the answer and SET ROLE NONE. Only the login
    // can see its exact start. Check it again alongside the granted key at the signal.
    const { acquired, started } = (await deadline.call(() => client.query<{ acquired: boolean; started: string | null }>(`
      select pg_try_advisory_lock($1, $2) as acquired,
             (select backend_start::text from pg_catalog.pg_stat_activity
               where pid = $3 and usename = session_user and backend_start < $4::timestamptz) as started`, [space, key, pid, before]), late)).rows[0]!;
    if (!acquired && started !== null) {
      const signal = await deadline.call(() => client.query(`
        select pg_terminate_backend(a.pid) from pg_catalog.pg_stat_activity a join pg_catalog.pg_locks l on l.pid = a.pid
       where a.pid = $1 and a.usename = session_user and a.backend_start = $2::timestamptz
         and l.locktype = 'advisory' and l.granted and l.objsubid = 2
         and l.database = (select oid from pg_catalog.pg_database where datname = current_database())
         and l.classid = $3::oid and l.objid = $4::oid limit 1`, [pid, started, space, key]), late);
      sent = signal.rows.length > 0;
    }
    while (sent && (await deadline.call(() => client.query('select 1 from pg_stat_activity where pid = $1', [pid]), late)).rows.length > 0) {
      await sleep(Math.min(50, deadline.left()));
    }
    await deadline.call(() => client.query("select set_config('role', $1, false)", [role]), late);
    return sent;
  } catch (error) {
    // At the deadline, the role back (without the bound, which has passed), so the session can
    // release what it took (takeLock); any other failure closes the session anyway.
    if (error instanceof Late) {
      await deadline.restore().catch(() => undefined);
      await client.query("select set_config('role', $1, false)", [role]).catch(() => undefined);
    }
    throw error;
  }
}

interface LockRow {
  readonly status: 'acquired' | 'held' | 'takeover' | 'taken over' | 'held by your login role';
  readonly pid: number | null;
  readonly advice: string | null;
  /** The call's statement_timestamp(), as text: a takeover answer's is when the engine audited it. */
  readonly asked: string;
}

const HELD_FIX = 'run `ripresa migrate` again once that session is done; when it is a stuck client of the owner or of this login role, `ripresa migrate --takeover` ends it, and the message says who can end any other';

/**
 * Call 2: the migration lock, asked for about once a second, or taken over, under one deadline
 * (LockDeadline) that bounds every call: each `held` retry, the own-login takeover's calls and its
 * wait for the old session to end, and the calls after it. An answer the server gave within the
 * time left is taken as it is. At the deadline the session releases whatever it took (a key of
 * the two, or the lock a takeover got as it was canceled) and the run exits 6, naming the holder
 * from the last answer. --lock-wait-ms 0 is one try, which waits for nothing (migrate refuses
 * --takeover with it).
 */
async function takeLock(client: pg.Client, target: Target, o: LoopOptions): Promise<LoopResult['lock']> {
  // SET ROLE can hide our own start. Read it as the login in one implicit transaction.
  if (o.takeover) {
    await client.query(`set local role none;
      select pg_catalog.set_config('ripresa.migrate_caller_start', backend_start::text, false)
      from pg_catalog.pg_stat_activity where pid = pg_catalog.pg_backend_pid()`);
  }
  const session = ((await client.query<{ v: string }>("select current_setting('statement_timeout') as v")).rows[0] as { v: string }).v;
  const deadline = new LockDeadline(client, o.lockWaitMs, session);
  let last: LockRow | undefined;
  let said = '';
  let ended: number | null = null;
  const late = (): CliError => (last === undefined
    ? new CliError('held', `the migration lock at ${target.description} wasn't taken within --lock-wait-ms (${o.lockWaitMs} ms): migrate_lock hadn't answered by then${o.takeover ? ' (with --takeover the engine waits there for the session of the owner it ends)' : ''}, so it was canceled${ended === null ? '' : `; session ${ended}, which held it before, was ended`}`,
      'find the session that holds it (select pid, usename, application_name, state, wait_event, query from pg_stat_activity where pid in (select pid from pg_locks where locktype = \'advisory\' and granted and classid = ripresa.lock_space()::oid)): a backend blocked in a write or a program ends only once that returns; then run `ripresa migrate` again, with a longer --lock-wait-ms')
          // E17 round 7: the engine's takeover answers held when the owner's session it asked to end is
      // still there about 1 s later; a session of this login it ended before is said too.
      : new CliError('held', `the migration lock at ${target.description} is held: ${last.advice}${ended === null || ended === last.pid ? '' : `; session ${ended}, which held it before, was ended`}`, HELD_FIX));
  const ask = (): Promise<pg.QueryResult<LockRow>> => client.query<LockRow>('select status, pid, advice, statement_timestamp()::text as asked from ripresa.migrate_lock($1)', [o.takeover]);
  try {
    // Re-review D2b-1: each holder's takeover answer, when the engine audited it (migrate_takeover).
    const audited = new Map<number, string>();
    let again: number | null = null;
    for (;;) {
      const lock = (await (o.lockWaitMs === 0 ? ask() : deadline.call(ask, late))).rows[0] as LockRow;
      if (lock.status === 'takeover') {
        // The engine wrote the takeover's audit row in that call, which committed with it, and
        // did not signal that holder. The next call ends only a holder so audited. Asked again at once; the
        // same answer twice in a row (its row not yet seen committed) waits 50 ms.
        const pid = lock.pid as number;
        if (again === pid) await sleep(Math.min(50, deadline.left()));
        else if (!audited.has(pid)) o.log(`taking the migration lock over from session ${pid}: audited (migrate_takeover) before it is ended`);
        if (!audited.has(pid)) audited.set(pid, lock.asked);
        again = pid;
        continue;
      }
      again = null;
      if (lock.status === 'held by your login role') {
        last = lock;
        o.log(`ending session ${lock.pid} of this login role, which holds the migration lock with its role set to the owner`);
        if (await endOwnSession(client, lock.pid as number, audited.get(lock.pid as number) ?? lock.asked, deadline, o.lockWaitMs, target)) {
          ended = lock.pid;
        }
        last = undefined;
        continue;
      }
      if (lock.status !== 'held') {
        await deadline.restore();
        const from = lock.status === 'taken over' ? lock.pid : ended;
        if (from !== null) o.log(`took the migration lock over from session ${from}`);
        return { status: from === null ? 'acquired' : 'taken over', from };
      }
      last = lock;
      if (lock.advice !== said) o.log(`waiting for the migration lock: ${(said = lock.advice ?? '')}`);
      if (o.lockWaitMs === 0) throw new Late(late());
      await sleep(Math.min(1_000, deadline.left()));
    }
  } catch (error) {
    if (!(error instanceof Late)) throw error;
    await deadline.restore().catch(() => undefined);
    await client.query('select ripresa.migrate_unlock()').catch(() => undefined);
    throw error.error;
  }
}

function int(n: number): string {
  if (!Number.isSafeInteger(n)) throw new CliError('internal', `migrate_next returned ${n}, not an integer`);
  return String(n);
}

function rowCount(result: pg.QueryResult | pg.QueryResult[]): number {
  const last = Array.isArray(result) ? result[result.length - 1] : result;
  return last?.rowCount ?? 0;
}

/**
 * Runs one row of migrate_next and reports it (call 5); returns the engine's last answer. A batch
 * step's runs are logged at most every 10 s, so a long backfill shows it is going on. `committed`
 * runs after every report whose transaction committed, a batch's `again` included (call 6).
 */
async function runStep(client: pg.Client, row: NextRow, log: (line: string) => void, committed: () => void, runId: string, attempt: number, timing: { messageMs?: number }): Promise<{ answer: string; messageMs?: number }> {
  const ms = (n: number): number => Math.max(0, Math.trunc(n));
  if (row.phase === 'run' && row.kind !== 'nontx') {
    // tx, batch, check: migrate_begin first in the transaction, which it marks as the step's; the
    // statement and its report commit together; a batch runs again while the engine says again.
    let runs = 0;
    let changed = 0;
    let said = performance.now();
    for (;;) {
      await client.query('begin');
      let rolledBack = false;
      try {
        await client.query('select ripresa.migrate_begin($1, $2)', [row.version, row.step]);
        await client.query(`set local lock_timeout = ${ms(row.lock_timeout_ms)}`);
        await client.query(`set local statement_timeout = ${ms(row.statement_timeout_ms)}`);
        if (row.lock_timeout_ms > 0) {
          // Its lock blocks writes, so it is a tx step and a catalog-only change: the statement,
          // its report and COMMIT in one message, holding the lock across no round trip. The
          // newline ends a trailing line comment; version, step and attempt are integers. The
          // leading comment names the run, step and attempt (docs/cli.md, migrate), so
          // pg_stat_activity.query says from its first byte which attempt holds or waits for the
          // lock, and the upgrade job attributes each wait it samples to its attempt (re-review
          // D2b-3). The message is timed to its COMMIT, or for a failed attempt to its ROLLBACK,
          // which is when that attempt's lock goes (D2b-2).
          const t0 = performance.now();
          let results: Array<pg.QueryResult<{ status: string }>>;
          try {
            results = (await client.query(
              `/* ripresa-migrate ${int(row.version)}.${int(row.step)}#${int(attempt)} ${runId} */\n${row.statement}\n;\nselect ripresa.migrate_done(${int(row.version)}, ${int(row.step)}) as status;\ncommit`,
            )) as unknown as Array<pg.QueryResult<{ status: string }>>;
          } catch (error) {
            rolledBack = true;
            await client.query('rollback').catch(() => undefined);
            timing.messageMs = performance.now() - t0;
            throw error;
          }
          timing.messageMs = performance.now() - t0;
          committed();
          return { answer: (results.at(-2)?.rows[0] as { status: string }).status, messageMs: timing.messageMs };
        }
        const rows = rowCount((await client.query(row.statement)) as unknown as pg.QueryResult | pg.QueryResult[]);
        const answer = await status(client, 'select ripresa.migrate_done($1, $2, $3) as status', [row.version, row.step, rows]);
        await client.query('commit');
        // A committed report, a batch's again included: the errors in a row start again from none.
        committed();
        if (answer !== 'again') return { answer };
        runs += 1;
        changed += rows;
        if (runs === 1 || performance.now() - said >= 10_000) {
          said = performance.now();
          log(`${row.version}.${row.step} ${row.kind} ${row.phase}: again, ${int(runs)} run(s) so far, ${int(changed)} row(s) changed`);
        }
      } catch (error) {
        if (!rolledBack) await client.query('rollback').catch(() => undefined);
        throw error;
      }
    }
  }
  // nontx, outside any transaction: recorded started first, so an interruption leaves a trace; a
  // cleanup is reported once it has run to its end.
  if (row.phase === 'run') await status(client, 'select ripresa.migrate_started($1, $2) as status', [row.version, row.step]);
  await client.query(`set lock_timeout = ${ms(row.lock_timeout_ms)}`);
  await client.query(`set statement_timeout = ${ms(row.statement_timeout_ms)}`);
  try {
    await client.query(row.statement);
  } finally {
    await client.query('reset lock_timeout').catch(() => undefined);
    await client.query('reset statement_timeout').catch(() => undefined);
  }
  // Each report is its own autocommit statement: committed once it returns.
  const answer = row.phase === 'run'
    ? await status(client, 'select ripresa.migrate_done($1, $2) as status', [row.version, row.step])
    : await status(client, 'select ripresa.migrate_cleaned($1, $2) as status', [row.version, row.step]);
  committed();
  return { answer };
}

/** The loop on `client`, which connected as the owner (or set its role to it): every migration of the bundle not applied, or with dryRun the plan. */
export async function runLoop(client: pg.Client, target: Target, o: LoopOptions): Promise<LoopResult> {
  try {
    // The server ends a statement whose client has gone, so a killed client leaves no orphan.
    await client.query("set client_connection_check_interval = '1s'");
    o.log(`migration machinery ${await machinery(client, target)}`);
  } catch (error) {
    throw error instanceof CliError ? error : lost(error, target);
  }
  const lock = await call('migrate_lock', target, () => takeLock(client, target, o));
  if (o.dryRun) {
    await call('BEGIN', target, () => client.query('begin'));
    // The engine audits no registration, adoption or replacement in a dry run's transaction, so
    // the rolled-back run changes no sequence (contract, "The loop" and "The audit").
    await call('BEGIN', target, () => client.query("select set_config('ripresa.migrate_dry_run', 'on', true)"));
  }
  const adopt = await call('migrate_adopt', target, () => status(client, 'select ripresa.migrate_adopt($1::jsonb) as status', [o.bundle]));
  if (adopt === 'adopted') o.log('adopted the install as the bundle\'s base migration');
  const loaded = await call('migrate_load', target, async () => (await client.query<LoadRow>('select version, name, status from ripresa.migrate_load($1::jsonb)', [o.bundle])).rows);
  o.log(`migrations: ${loaded.map((m) => `${m.version} ${m.status}`).join(', ')}`);
  const schemaVersion = async () => call('schema_version', target, async () => ((await client.query<{ v: number }>('select ripresa.schema_version() as v')).rows[0] as { v: number }).v);
  if (o.dryRun) {
    const plan = await call('migrate_plan', target, async () => (await client.query<PlanRow>(
      'select version, step, kind, next, locks, lock_budget_ms, lock_timeout_ms, statement_timeout_ms, estimate_ms::float8 as estimate_ms, attempts, cleanups, last_error, statement from ripresa.migrate_plan()')).rows);
    const version = await schemaVersion();
    await call('ROLLBACK', target, () => client.query('rollback'));
    // A ROLLBACK leaves session-level locks held: released now, not when the session ends.
    await call('migrate_unlock', target, () => client.query('select ripresa.migrate_unlock()'));
    return { lock, adopt, loaded, plan, schemaVersion: version };
  }
  const runId = randomUUID();
  // Failed attempts in a row (call 6): every committed report sets it back to none, and the
  // back-off with it; the run stops when the 20th attempt in a row fails, after 19 back-offs.
  let failures = 0;
  const committed = (): void => {
    failures = 0;
  };
  const maxFailures = Math.max(1, o.maxFailures ?? 20);
  const attempts = new Map<string, number>();
  for (;;) {
    const row = await call('migrate_next', target, async () => (await client.query<NextRow>(
      'select pg_backend_pid() as backend_pid, version, step, kind, phase, statement, lock_timeout_ms, statement_timeout_ms from ripresa.migrate_next()')).rows[0]);
    if (row === undefined) break;
    const label = `${row.version}.${row.step} ${row.kind} ${row.phase}`;
    // The step's attempt in this run, from 1: each row migrate_next hands out for it, a batch's
    // agains within one attempt, whatever the phase.
    const attempt = (attempts.get(`${row.version}.${row.step}`) ?? 0) + 1;
    attempts.set(`${row.version}.${row.step}`, attempt);
    const event = { run_id: runId, backend_pid: row.backend_pid, version: row.version, step: row.step, kind: row.kind, phase: row.phase, attempt };
    const timing: { messageMs?: number } = {};
    const t0 = performance.now();
    try {
      const { answer, messageMs } = await runStep(client, row, o.log, committed, runId, attempt, timing);
      o.events.push({ ...event, status: answer, ms: performance.now() - t0, ...(messageMs === undefined ? {} : { message_ms: messageMs }) });
      const held = messageMs === undefined ? '' : ` (its statement, report and COMMIT in one message of ${Math.round(messageMs)} ms, the longest it held its lock)`;
      o.log(`${label}: ${answer} in ${Math.round(performance.now() - t0)} ms${held}`);
    } catch (error) {
      const code = sqlstate(error);
      if (code === undefined) throw lost(error, target);
      const message = `${code}: ${(error as Error).message}`;
      o.events.push({ ...event, status: code, ms: performance.now() - t0, ...(timing.messageMs === undefined ? {} : { message_ms: timing.messageMs }) });
      try {
        await status(client, 'select ripresa.migrate_failed($1, $2, $3) as status', [row.version, row.step, message]);
      } catch (failure) {
        if (sqlstate(failure) === undefined) throw lost(failure, target);
        throw callFailed(`migrate_failed (reporting migration ${row.version} step ${row.step}, ${row.kind}, ${row.phase}: ${message})`, failure, target);
      }
      const stopped = `migration ${row.version} step ${row.step} (${row.kind}, ${row.phase}) failed at ${target.description}: ${message}`;
      if (!RETRYABLE.has(code)) {
        // A refusal with advice of its own (a report's 42501, track_counts' 55000, ...), else the step's own failure.
        const known = refusal(code, (error as Error).message);
        throw new CliError(known?.kind ?? 'refused', stopped, known?.fix
          ?? `fix what the message names (the step's data or the objects it needs), then ${RESUMES}; a migration that can never complete here needs a release that replaces it (docs/cli.md, migrate)`);
      }
      failures += 1;
      if (failures >= maxFailures) {
        throw new CliError('refused', `${stopped}, after ${failures} failed attempts in a row, so the run stops`,
          `it failed ${failures} times in a row on a lock, a serialization failure or a deadlock: find what holds the tables it needs (pg_stat_activity), then ${RESUMES}`);
      }
      const first = o.backoffMs ?? 200;
      const pause = Math.min(first * 2 ** (failures - 1), first * 25) * (0.5 + Math.random());
      const held = timing.messageMs === undefined ? '' : ` (attempt ${attempt}: its message took ${Math.round(timing.messageMs)} ms through ROLLBACK, including lock waits)`;
      o.log(`${label}: ${code} after ${Math.round(performance.now() - t0)} ms${held}, again in ${Math.round(pause)} ms`);
      await sleep(pause);
    }
  }
  const version = await schemaVersion();
  await call('migrate_unlock', target, () => client.query('select ripresa.migrate_unlock()'));
  return { lock, adopt, loaded, plan: [], schemaVersion: version };
}
