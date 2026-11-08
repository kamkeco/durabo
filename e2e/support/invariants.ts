// Invariant checks: SQL predicates evaluated against a live database, during a scenario (in the
// background, while workers and faults run) or after it.
//
// An invariant is a query returning the rows that violate it: no rows, it holds. Every check of a
// set runs in one REPEATABLE READ, read-only transaction, so all of them judge the same snapshot,
// each under its own savepoint so a broken query doesn't hide the others. The registered set is
// the specification's catalog (support/invariant-catalog.ts re-exports docs/spec/invariant-catalog.ts);
// a test can add its own. At teardown the fixture checks every test's database against the catalog,
// less what the test opted out of, saying why (optOut).

import { appendFileSync } from 'node:fs';

import pg from 'pg';

import type { TestDb } from '../fixtures/db.ts';
import { backendPidOf, closeConnection, destroySocket, stopBackend } from './backends.ts';
import { EVIDENCE, type EvidenceSource } from './evidence.ts';
import { INVARIANTS } from './invariant-catalog.ts';
import { settlesWithin, sleep, within } from './wait.ts';

/** Each query's deadline in the fixture's checks and watches, unless `statementTimeoutMs` says otherwise. */
export const STATEMENT_TIMEOUT_MS = 30_000;
/**
 * How long each query of the teardown check waits for a lock: a db.session() the test left holding
 * one (a failed interleaving) is closed only after this fixture, so the check doesn't wait for it.
 */
export const TEARDOWN_LOCK_TIMEOUT_MS = 5_000;
/** Each query's deadline in the teardown check, cut to what is left of TEARDOWN_BUDGET_MS. */
export const TEARDOWN_STATEMENT_TIMEOUT_MS = 10_000;
/**
 * The teardown check's hard end, counted from the start of the fixture's teardown: no query runs
 * past it, so the check ends inside the framework's 30 s cleanup budget (one per teardown hook),
 * naming each invariant it couldn't check.
 */
export const TEARDOWN_BUDGET_MS = 25_000;
/** No query starts with less than this left of the check's budget. */
const MIN_QUERY_MS = 100;
/**
 * The client-side deadline, this long past the check's hard end (`budgetMs`): a query the server
 * hasn't ended by then (it acted late on its statement_timeout) is stopped from a control connection.
 */
export const HARD_END_MARGIN_MS = 1_000;
/**
 * How the client-side deadline stops it: a cancel, then a terminate, each from a control connection
 * with this deadline and followed by HARD_STOP_GRACE_MS for the query to end, then the socket
 * dropped on the client's side. At most about 2 × (1,000 + 500) ms, so the teardown check ends by
 * TEARDOWN_BUDGET_MS + HARD_END_MARGIN_MS + 3 s (29 s), inside the framework's 30 s.
 */
const HARD_STOP_SIGNAL_TIMEOUT_MS = 1_000;
const HARD_STOP_GRACE_MS = 500;
const OPT_OUT_HINT =
  "A test that leaves such data on purpose opts out of the teardown check, saying why: invariants.optOut('<why>', ['<id>']) (e2e/README.md, invariants).";
const CONNECT_TIMEOUT_MS = 10_000;
/** How long stop() gives a cancelled check, then a terminated backend, to wind down. */
const STOP_GRACE_MS = 1_000;
/** The client-side deadline of each control connection stop() opens to cancel or terminate the check. */
const STOP_SIGNAL_TIMEOUT_MS = 2_000;
/** The most stop() spends signalling the backend before it drops the connection on its side. */
const STOP_SIGNALLING_MS = 2 * (STOP_SIGNAL_TIMEOUT_MS + STOP_GRACE_MS) + 1_000;

export interface Invariant {
  /** A stable id, as in docs/spec/invariants.md. */
  readonly id: string;
  /** What must hold, in one sentence. */
  readonly title: string;
  /**
   * A SELECT returning the violating rows, or several (the spec states some invariants as more
   * than one check). A trailing semicolon and comments are fine.
   */
  readonly violations: string | readonly string[];
  /**
   * Relations the query reads (`schema.table`). While one is missing, a check during a test skips
   * the invariant (the spec names tables before the engine has them), and the teardown check
   * fails it as "could not be checked" (`unchecked`).
   */
  readonly requires?: readonly string[];
  /** Where the invariant is specified. */
  readonly source?: string;
}

export type InvariantStatus = 'holds' | 'violated' | 'skipped' | 'error';

/** One of an invariant's queries: the `check`th of `of`, counted from 1. */
export interface InvariantQuery {
  readonly check: number;
  readonly of: number;
  readonly sql: string;
}

export interface InvariantResult {
  readonly id: string;
  readonly title: string;
  readonly status: InvariantStatus;
  /** Up to `sampleRows` violating rows. */
  readonly rows: readonly Record<string, unknown>[];
  /** Why it was skipped, or the query's error. */
  readonly reason?: string;
  /** The queries that returned rows, or the one that failed. */
  readonly queries?: readonly InvariantQuery[];
  /** The invariant's `source`. */
  readonly source?: string;
}

export interface InvariantReport {
  readonly at: Date;
  readonly results: readonly InvariantResult[];
  /** The violated and broken (error) invariants. */
  readonly failures: readonly InvariantResult[];
  readonly ok: boolean;
  /**
   * How the client-side deadline (`controlUrl`) stopped a query the server ran past the hard end:
   * the client's connection may be gone then, so release it with an error.
   */
  readonly stopped?: string;
}

export interface CheckOptions {
  /** Only these ids. */
  readonly only?: readonly string[];
  /** Violating rows kept per invariant. Default 5. */
  readonly sampleRows?: number;
  /**
   * A deadline for each query (statement_timeout, local to the check's transaction): a query still
   * running after it, blocked on a lock say, makes its invariant 'error' instead of holding the
   * check up. The fixture's check() and watch() default to STATEMENT_TIMEOUT_MS (30 s);
   * checkInvariants on its own sets none.
   */
  readonly statementTimeoutMs?: number;
  /**
   * How long each query may wait for a lock (lock_timeout). The first that waits longer makes its
   * invariant 'error', and those after it go unchecked (`unchecked`): they would wait on the same
   * lock. Default: no limit but the deadline.
   */
  readonly lockTimeoutMs?: number;
  /**
   * The check's hard end, counted from its start. Before each query the check tests it: no query
   * starts with less than MIN_QUERY_MS (100 ms) of it left, and each query's deadline is
   * `statementTimeoutMs` cut to what is left, so the check ends within about this long whatever
   * its queries do. The invariant in progress then is 'error' (or 'violated', if a query of it
   * already returned rows), and those after it go unchecked (`unchecked`). Default: none.
   */
  readonly budgetMs?: number;
  /**
   * What an invariant the check couldn't run is, because a relation it `requires` is missing or the
   * check stopped before it: 'skipped' (the default, for checks during a test, where the spec may
   * name tables before the engine has them), or 'error', for the teardown check, which must not pass
   * what it didn't check.
   */
  readonly unchecked?: 'skipped' | 'error';
  /** Abandons the check: once it aborts no query starts, and the check rejects with no verdict. */
  readonly signal?: AbortSignal;
  /**
   * With `budgetMs`, the URL of the checked database for a client-side deadline at the hard end plus
   * HARD_END_MARGIN_MS (review 5 N1): a query the server still runs then, because it acted late on
   * its statement_timeout, is cancelled, then its backend terminated, each from a control connection
   * (stopBackend), then its socket dropped. Its invariant is 'error' (or 'violated', if a query of it
   * already returned rows), the rest go unchecked, and the client's connection is gone: release it
   * with an error. Default: no client-side deadline.
   */
  readonly controlUrl?: string;
}

/**
 * `sql` with every `ripresa.<name>` that has a `ripresa_test.<name>` view (in `views`) read through
 * it: ripresa.tasks and the history members (E17's history layout), so a check sees finished tasks
 * and their history in ripresa.finished, the overflow table and the twins as well as the live rows.
 * The views are the test install's (e2e/fixtures/db.ts, TEST_VIEWS); with none, `sql` unchanged.
 */
/** The ripresa_test views the database has (none on an engine without ripresa.finished). */
export async function testViews(client: pg.ClientBase | pg.Pool): Promise<string[]> {
  const { rows } = await client.query<{ relname: string }>(
    `select c.relname from pg_catalog.pg_class as c join pg_catalog.pg_namespace as n on n.oid = c.relnamespace
      where n.nspname = 'ripresa_test' and c.relkind = 'v'`,
  );
  return rows.map((row) => row.relname);
}

export function overBothPlaces(sql: string, views: readonly string[]): string {
  if (views.length === 0) return sql;
  const names = new Set(views);
  return sql.replace(/(?<![\w.$])ripresa\.([a-z_][a-z0-9_]*)\b/g, (whole, name: string) =>
    names.has(name) ? `ripresa_test.${name}` : whole);
}

/** Evaluates `invariants` against the database at `url`, on one snapshot. */
export async function checkInvariants(
  client: pg.ClientBase,
  invariants: readonly Invariant[],
  options: CheckOptions = {},
): Promise<InvariantReport> {
  const sampleRows = options.sampleRows ?? 5;
  const { signal, lockTimeoutMs, budgetMs } = options;
  const unchecked = options.unchecked ?? 'skipped';
  const timeoutMs = options.statementTimeoutMs === undefined ? undefined : Math.max(1, Math.ceil(options.statementTimeoutMs));
  const hardEnd = budgetMs === undefined ? undefined : Date.now() + budgetMs;
  const outOfBudget = `the check ran out of its ${budgetMs} ms budget`;
  const selected = options.only === undefined ? invariants : invariants.filter((inv) => options.only?.includes(inv.id));
  const results: InvariantResult[] = [];
  signal?.throwIfAborted();
  // The client-side deadline (`controlUrl`, review 5 N1): the violation query in flight at the hard
  // end plus HARD_END_MARGIN_MS is stopped from a control connection; `stopping` says how.
  let inFlight: Promise<unknown> | undefined;
  let stopping: Promise<string> | undefined;
  const controlUrl = options.controlUrl;
  const timer = hardEnd === undefined || controlUrl === undefined ? undefined : setTimeout(() => {
    const running = inFlight;
    if (running === undefined) return; // between queries: no query starts past the hard end anyway
    const pid = backendPidOf(client);
    stopping = (pid === undefined ? Promise.resolve('unresponsive' as const) : stopBackend(controlUrl, pid, running, HARD_STOP_GRACE_MS, { timeoutMs: HARD_STOP_SIGNAL_TIMEOUT_MS }))
      .catch(() => 'unresponsive' as const)
      .then((how) => {
        if (how === 'unresponsive') destroySocket(client);
        return how === 'cancelled' ? 'cancelled from a control connection'
          : how === 'terminated' ? 'cancelled, then its backend terminated, from a control connection'
          : 'cancelled and terminated in vain from a control connection, then its socket dropped';
      });
  }, hardEnd - Date.now() + HARD_END_MARGIN_MS);
  await client.query('begin isolation level repeatable read read only');
  try {
    if (lockTimeoutMs !== undefined) {
      await client.query(`set local lock_timeout = ${Math.max(1, Math.ceil(lockTimeoutMs))}`);
    }
    // The statement_timeout in force, and a query's deadline: `statementTimeoutMs`, cut to what is
    // left of the budget. Undefined once less than MIN_QUERY_MS is left: no query starts then.
    let inForce: number | undefined;
    const deadline = (): { ms: number | undefined; cut: boolean } | undefined => {
      const left = hardEnd === undefined ? undefined : Math.floor(hardEnd - Date.now());
      if (left === undefined) return { ms: timeoutMs, cut: false };
      if (left < MIN_QUERY_MS) return undefined;
      return timeoutMs !== undefined && timeoutMs <= left ? { ms: timeoutMs, cut: false } : { ms: left, cut: true };
    };
    const arm = async (ms: number | undefined): Promise<void> => {
      if (ms === undefined || ms === inForce) return;
      await client.query(`set local statement_timeout = ${ms}`);
      inForce = ms;
    };
    await arm(deadline()?.ms);
          const at = (await client.query<{ at: Date }>('select statement_timestamp() as at')).rows[0]?.at ?? new Date();
      // E17's history layout: a finished task and its history live in ripresa.finished and the
      // members' twins, so every query reads ripresa.tasks and each history member through its
      // ripresa_test view (both places), where the test install has them.
      const views = await testViews(client);
    // Why the invariants left aren't checked, once a query waited on a lock or the budget ran out.
    let halted: string | undefined;
    // The first invariant left unchecked is 'error' whatever `unchecked` says, so the check fails.
    let failed = false;
    for (const invariant of selected) {
      signal?.throwIfAborted();
      const about = { id: invariant.id, title: invariant.title, ...(invariant.source === undefined ? {} : { source: invariant.source }) };
      if (halted === undefined && deadline() === undefined) halted = outOfBudget;
      if (halted !== undefined) {
        results.push({ ...about, status: failed ? unchecked : 'error', rows: [], reason: `not checked: ${halted}` });
        failed = true;
        continue;
      }
      const required = invariant.requires ?? [];
      let missing: string[] = [];
      if (required.length > 0) {
        await arm(deadline()?.ms);
        missing = (
          await client.query<{ relation: string }>(
            'select relation from unnest($1::text[]) with ordinality as r(relation, n) where to_regclass(relation) is null order by n',
            [required],
          )
        ).rows.map((row) => row.relation);
      }
      if (missing.length > 0) {
        results.push({ ...about, status: unchecked, rows: [], reason: `missing ${missing.join(', ')}` });
        continue;
      }
      const queries = typeof invariant.violations === 'string' ? [invariant.violations] : invariant.violations;
      const rows: Record<string, unknown>[] = [];
      const violated: InvariantQuery[] = [];
      let failure: { reason: string; query?: InvariantQuery } | undefined;
      for (const [index, violations] of queries.entries()) {
        signal?.throwIfAborted();
        const named: InvariantQuery = { check: index + 1, of: queries.length, sql: overBothPlaces(violations, views) };
        const due = deadline();
        if (due === undefined) {
          halted = outOfBudget;
          failure = { reason: `not checked${index > 0 ? ` past check ${index} of ${queries.length}` : ''}: ${halted}` };
          break;
        }
        await arm(due.ms);
        // Newlines around the query, so a comment on its last line can't swallow the closing parenthesis.
        const query = named.sql.trim().replace(/;+\s*$/, '');
        await client.query('savepoint invariant');
        try {
          const running = client.query(`select * from (\n${query}\n) as violations limit ${sampleRows + 1}`);
          inFlight = running;
          const result = await running.finally(() => {
            inFlight = undefined;
          });
          if (stopping !== undefined) throw new Error('stopped from the client'); // its connection may be gone
          await client.query('release savepoint invariant');
          rows.push(...result.rows.map((row) => (queries.length > 1 ? { check: index + 1, ...row } : row)));
          if (result.rows.length > 0) violated.push(named);
        } catch (error) {
          // Cancelled because the check was abandoned: no verdict on this invariant.
          if (signal?.aborted) throw error;
          if (stopping !== undefined) {
            // The server ran it past the hard end: no verdict, and nothing more on this connection.
            const why = `did not finish ${HARD_END_MARGIN_MS} ms past the check's hard end (its ${budgetMs} ms budget), so it was ${await stopping}`;
            failure = { reason: `${queries.length > 1 ? `check ${index + 1}: ` : ''}${why}`, query: named };
            halted = `the check was stopped ${HARD_END_MARGIN_MS} ms past its ${budgetMs} ms budget`;
            break;
          }
          await client.query('rollback to savepoint invariant');
          const err = error as Error & { code?: string };
          const timedOut = err.code === '57014' && due.ms !== undefined && /statement timeout/.test(err.message);
          const lockWait = err.code === '55P03' && lockTimeoutMs !== undefined && /lock timeout/.test(err.message);
          const reason = timedOut
            ? due.cut
              ? `did not finish within the ${due.ms} ms left of the check's ${budgetMs} ms budget (${err.message})`
              : `did not finish within ${due.ms} ms (${err.message})`
            : lockWait
              ? `waited more than ${lockTimeoutMs} ms for a lock that a session still holds (${err.message})`
              : err.message;
          failure = { reason: `${queries.length > 1 ? `check ${index + 1}: ` : ''}${reason}`, query: named };
          if (lockWait) halted = `${invariant.id} waited on a lock`;
          if (timedOut && due.cut) halted = outOfBudget;
          break;
        }
      }
      if (halted !== undefined) failed = true;
      if (failure !== undefined && rows.length === 0) {
        results.push({ ...about, status: 'error', rows: [], reason: failure.reason, ...(failure.query === undefined ? {} : { queries: [failure.query] }) });
      } else {
        // A violation found before the budget ran out still counts, with what went unchecked.
        const reasons = [...(rows.length > sampleRows ? [`more than ${sampleRows} violating rows`] : []), ...(failure === undefined ? [] : [failure.reason])];
        results.push({
          ...about,
          status: rows.length === 0 ? 'holds' : 'violated',
          rows: rows.slice(0, sampleRows),
          ...(reasons.length > 0 ? { reason: reasons.join('; ') } : {}),
          ...(violated.length > 0 ? { queries: violated } : {}),
        });
      }
    }
    signal?.throwIfAborted();
    const failures = results.filter((r) => r.status === 'violated' || r.status === 'error');
    return { at, results, failures, ok: failures.length === 0, ...(stopping === undefined ? {} : { stopped: await stopping }) };
  } finally {
    clearTimeout(timer);
    // After the client-side deadline the connection may be gone (the report says why): the rollback
    // is tried, briefly.
    const rollback = client.query('rollback');
    if (stopping === undefined) await rollback;
    else await settlesWithin(rollback.catch(() => {}), HARD_STOP_GRACE_MS);
  }
}

/**
 * The teardown check's options, `spentMs` into the fixture's teardown: each query within
 * TEARDOWN_STATEMENT_TIMEOUT_MS and waiting at most TEARDOWN_LOCK_TIMEOUT_MS for a lock, none
 * running past what is left of TEARDOWN_BUDGET_MS, and every invariant it couldn't check (a
 * relation it requires is missing, or the check stopped before it) an error. With `controlUrl`, the
 * checked database's URL, a query the server runs past that hard end is stopped from the client
 * HARD_END_MARGIN_MS later (review 5 N1).
 */
export function teardownCheckOptions(spentMs = 0, controlUrl?: string): CheckOptions {
  return {
    statementTimeoutMs: TEARDOWN_STATEMENT_TIMEOUT_MS,
    lockTimeoutMs: TEARDOWN_LOCK_TIMEOUT_MS,
    budgetMs: Math.max(0, TEARDOWN_BUDGET_MS - spentMs),
    unchecked: 'error',
    ...(controlUrl === undefined ? {} : { controlUrl }),
  };
}

/** A query on one line, cut to `max` characters: enough to find it where it's written. */
function oneLine(sql: string, max = 320): string {
  const line = sql.replace(/\s+/g, ' ').trim();
  return line.length > max ? `${line.slice(0, max - 1)}…` : line;
}

/** A report's failures, readable: each invariant, the queries that returned rows (or failed), and the rows. */
export function formatFailures(report: InvariantReport): string {
  return report.failures
    .map((r) => {
      const head = `${r.id} ${r.status === 'error' ? 'could not be checked' : 'violated'}: ${r.title}${r.source === undefined ? '' : ` (${r.source})`}`;
      const queries = (r.queries ?? []).map((q) => `    ${q.of > 1 ? `check ${q.check} of ${q.of}` : 'query'}: ${oneLine(q.sql)}`);
      const rows = r.rows.map((row) => `    ${JSON.stringify(row)}`);
      return [head, ...queries, ...(r.reason === undefined ? [] : [`    ${r.reason}`]), ...rows].join('\n');
    })
    .join('\n');
}

export class InvariantViolation extends Error {
  readonly reports: readonly InvariantReport[];

  constructor(reports: readonly InvariantReport[], when: string, hint?: string) {
    const failing = reports.filter((report) => !report.ok);
    const first = failing[0];
    const text = first === undefined ? '' : formatFailures(first);
    super(`invariants failed ${when} (${failing.length} failing check(s); first at ${first?.at.toISOString()}):\n${text}${hint === undefined ? '' : `\n${hint}`}`);
    this.name = 'InvariantViolation';
    this.reports = reports;
  }
}

/** A test's opt-out of the catalog check at teardown: of the whole catalog, or of the invariants `ids` names. */
export interface OptOut {
  readonly reason: string;
  readonly ids?: readonly string[];
}

/**
 * A background check loop started by `invariants.watch()`, on its own connection (connect timeout
 * 10 s), each query under a statement deadline (`statementTimeoutMs`, default 30 s). stop() never
 * waits on a lock: it cancels the check in flight from a separate connection (pg_cancel_backend),
 * terminates the backend when that isn't enough, and drops the connection as a last resort.
 */
export class InvariantWatch {
  readonly #reports: InvariantReport[] = [];
  readonly #url: string;
  readonly #abort = new AbortController();
  #checks = 0;
  #loop: Promise<void>;
  #error: Error | undefined;
  #client: pg.Client | undefined;
  #halted: Promise<void> | undefined;

  constructor(url: string, invariants: () => readonly Invariant[], options: CheckOptions & { intervalMs?: number }) {
    this.#url = url;
    const intervalMs = options.intervalMs ?? 100;
    const signal = this.#abort.signal;
    const checkOptions: CheckOptions = { ...options, statementTimeoutMs: options.statementTimeoutMs ?? STATEMENT_TIMEOUT_MS, signal };
    this.#loop = (async () => {
      const client = new pg.Client({ connectionString: url, application_name: 'e2e:invariants', connectionTimeoutMillis: CONNECT_TIMEOUT_MS });
      client.on('error', () => {});
      this.#client = client;
      try {
        await client.connect();
        while (!signal.aborted) {
          const report = await checkInvariants(client, invariants(), checkOptions);
          this.#checks += 1;
          if (!report.ok) this.#reports.push(report);
          await sleep(intervalMs, signal);
        }
      } finally {
        await closeConnection(client);
      }
    })().catch((error: Error) => {
      // A check that failed because stop() cancelled it is no failure of the watch.
      if (!signal.aborted) this.#error = error;
    });
  }

  /** Checks completed so far. */
  get checks(): number {
    return this.#checks;
  }

  /** The failing reports seen so far. */
  get failures(): readonly InvariantReport[] {
    return this.#reports;
  }

  get stopped(): boolean {
    return this.#abort.signal.aborted;
  }

  /**
   * Stops the loop, within a few seconds whatever the check in flight is waiting for: a cancelled
   * check counts for nothing. Throws InvariantViolation if any check failed, unless
   * `throwOnFailure` is false.
   */
  async stop(options: { throwOnFailure?: boolean } = {}): Promise<readonly InvariantReport[]> {
    await this.#halt();
    if (this.#error !== undefined) throw new Error(`the invariant watch stopped with an error: ${this.#error.message}`);
    if (options.throwOnFailure !== false && this.#reports.length > 0) {
      throw new InvariantViolation(this.#reports, `during the scenario, ${this.#reports.length} of ${this.#checks} checks`);
    }
    return this.#reports;
  }

  /**
   * Ends the loop without waiting on any lock, or on the network: within about
   * STOP_SIGNALLING_MS + 2 × STOP_GRACE_MS (9 s), even when every connection has gone into a blackhole.
   */
  #halt(): Promise<void> {
    this.#halted ??= (async () => {
      this.#abort.abort();
      // Between checks, or in a quick one, the loop notices at once.
      if (await settlesWithin(this.#loop, 100)) return;
      // Stuck in a query: cancel it, then terminate the backend, each from a control connection with
      // a deadline of its own, so one that fails or hangs can't hold up the next step.
      const pid = this.#client === undefined ? undefined : backendPidOf(this.#client);
      if (pid !== undefined) {
        const stopping = stopBackend(this.#url, pid, this.#loop, STOP_GRACE_MS, { timeoutMs: STOP_SIGNAL_TIMEOUT_MS });
        const outcome = await within(stopping, STOP_SIGNALLING_MS, 'signalling the check').catch(() => 'unresponsive');
        if (outcome !== 'unresponsive') return;
      }
      // Still connecting, a backend that won't go, or one out of reach: drop the connection on our
      // side, destroying its socket if it doesn't close at once.
      if (this.#client !== undefined) await closeConnection(this.#client, STOP_GRACE_MS);
      await settlesWithin(this.#loop, STOP_GRACE_MS);
    })();
    return this.#halted;
  }
}

/**
 * The `invariants` fixture: the registered invariants plus the test's own, checked against the test
 * database on demand, and the catalog checked once more at teardown, less the test's opt-outs.
 */
export class InvariantChecks implements EvidenceSource {
  readonly #db: TestDb;
  readonly #own: Invariant[] = [];
  readonly #watches: InvariantWatch[] = [];
  readonly #optOuts: OptOut[] = [];
  #last: InvariantReport | undefined;

  constructor(db: TestDb) {
    this.#db = db;
  }

  /** Every invariant this fixture checks: the catalog, then the test's own. */
  get all(): readonly Invariant[] {
    return [...INVARIANTS, ...this.#own];
  }

  /** Adds invariants for this test only. */
  add(...invariants: Invariant[]): void {
    for (const invariant of invariants) {
      if (this.all.some((known) => known.id === invariant.id)) throw new Error(`invariant ${invariant.id} is already registered`);
      this.#own.push(invariant);
    }
  }

  /** Evaluates the invariants now, on one snapshot; each query has `statementTimeoutMs` (default 30 s). */
  async check(options: CheckOptions = {}): Promise<InvariantReport> {
    const client = await this.#db.pool.connect();
    try {
      this.#last = await checkInvariants(client, this.all, { ...options, statementTimeoutMs: options.statementTimeoutMs ?? STATEMENT_TIMEOUT_MS });
      return this.#last;
    } finally {
      client.release();
    }
  }

  /** Evaluates them now and throws InvariantViolation, listing the violating rows, unless all hold. */
  async expectHold(options: CheckOptions = {}): Promise<InvariantReport> {
    const report = await this.check(options);
    if (!report.ok) throw new InvariantViolation([report], 'after the scenario');
    return report;
  }

  /**
   * Checks in the background every `intervalMs` (default 100) until `stop()`, which throws if any
   * check failed. A watch the test didn't stop is stopped at teardown, and fails the test then.
   */
  watch(options: CheckOptions & { intervalMs?: number } = {}): InvariantWatch {
    const watch = new InvariantWatch(this.#db.directUrl, () => this.all, options);
    this.#watches.push(watch);
    return watch;
  }

  /**
   * Teardown: stops the watches still running, all at once and without waiting on any lock (a
   * failed scenario's sessions may still hold one: the db fixture ends them only later), then
   * throws if one saw a failure.
   */
  async dispose(): Promise<void> {
    const running = this.#watches.filter((watch) => !watch.stopped);
    const errors: string[] = [];
    await Promise.all(
      running.map((watch) =>
        watch.stop().catch((error: Error) => {
          errors.push(error.message);
        }),
      ),
    );
    if (errors.length > 0) throw new Error(errors.join('\n'));
  }

  /**
   * Opts this test out of the catalog check at teardown, saying why: of the catalog invariants `ids`
   * names, or of the whole catalog when it names none. For a test that leaves such data on purpose
   * (it writes corrupt rows to see them caught, say), never for one that merely fails the check.
   */
  optOut(reason: string, ids?: readonly string[]): void {
    if (reason.trim() === '') throw new Error('an opt-out of the teardown check says why');
    if (ids !== undefined) {
      const unknown = ids.filter((id) => !INVARIANTS.some((invariant) => invariant.id === id));
      if (ids.length === 0 || unknown.length > 0) throw new Error(`no catalog invariant ${unknown.join(', ') || '(none named)'} to opt out of`);
    }
    this.#optOuts.push(ids === undefined ? { reason } : { reason, ids: [...ids] });
  }

  /** The test's opt-outs of the teardown check, in order. */
  get optOuts(): readonly OptOut[] {
    return this.#optOuts;
  }

  /** What the teardown check runs: the catalog, less the invariants the test opted out of. */
  get atTeardown(): readonly Invariant[] {
    if (this.#optOuts.some((optOut) => optOut.ids === undefined)) return [];
    const out = new Set(this.#optOuts.flatMap((optOut) => optOut.ids ?? []));
    return INVARIANTS.filter((invariant) => !out.has(invariant.id));
  }

  /**
   * Checks the test's database against the catalog, less the opt-outs, on one snapshot, with
   * teardownCheckOptions(): no query runs past TEARDOWN_BUDGET_MS from `since` (the start of the
   * fixture's teardown; by default now), a query the server runs past it anyway is stopped from a
   * control connection HARD_END_MARGIN_MS later, and an invariant it couldn't check fails it. Throws
   * InvariantViolation, naming each failing invariant, its queries and their rows, unless all
   * hold. With RIPRESA_E2E_CATALOG_LOG set to a file, appends a JSON line with the check's time to it.
   */
  async verifyCatalog(since = Date.now()): Promise<InvariantReport | undefined> {
    const invariants = this.atTeardown;
    if (invariants.length === 0) return undefined;
    const started = performance.now();
    const client = await this.#db.pool.connect();
    let report: InvariantReport | undefined;
    try {
      report = await checkInvariants(client, invariants, teardownCheckOptions(Date.now() - since, this.#db.directUrl));
    } finally {
      // A connection the client-side deadline stopped may be gone: the pool drops it.
      client.release(report?.stopped === undefined ? undefined : new Error(`the teardown check's query was ${report.stopped}`));
    }
    const log = process.env['RIPRESA_E2E_CATALOG_LOG'];
    if (log !== undefined && log !== '') {
      const ms = Math.round(performance.now() - started);
      // `at`, when the check ended, finds its test in the run's report (each attempt's start and duration).
      const unchecked = report.results.filter((r) => r.status === 'error' && r.reason?.startsWith('not checked') === true).map((r) => r.id);
      appendFileSync(log, `${JSON.stringify({ db: this.#db.name, at: new Date().toISOString(), ms, invariants: invariants.length, ok: report.ok, ...(unchecked.length > 0 ? { unchecked } : {}) })}\n`);
    }
    if (!report.ok) throw new InvariantViolation([report], "at teardown, on the test's database", OPT_OUT_HINT);
    return report;
  }

  /**
   * The fixture's teardown: dispose(), then verifyCatalog(), even when a watch failed. Runs after
   * every fixture above it in fixtures/index.ts is torn down (processes stopped, sessions closed),
   * so it judges what the test left, not a scenario in flight.
   */
  async teardown(): Promise<void> {
    const since = Date.now();
    const watches = await this.dispose().then(
      () => undefined,
      (error: Error) => error,
    );
    const catalog = await this.verifyCatalog(since).then(
      () => undefined,
      (error: Error) => error,
    );
    if (watches !== undefined && catalog !== undefined) throw new Error(`${watches.message}\n${catalog.message}`);
    if (watches !== undefined || catalog !== undefined) throw watches ?? catalog;
  }

  [EVIDENCE](): string {
    const lines: string[] = [];
    if (this.#last !== undefined && !this.#last.ok) lines.push(`last invariant check failed:\n${formatFailures(this.#last)}`);
    for (const watch of this.#watches) {
      if (watch.failures.length > 0) lines.push(`invariant watch: ${watch.failures.length} of ${watch.checks} checks failed; first:\n${formatFailures(watch.failures[0] as InvariantReport)}`);
    }
    return lines.join('\n');
  }
}
