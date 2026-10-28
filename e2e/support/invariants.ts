// Invariant checks: SQL predicates evaluated against a live database, during a scenario (in the
// background, while workers and faults run) or after it.
//
// An invariant is a query returning the rows that violate it: no rows, it holds. Every check of a
// set runs in one REPEATABLE READ, read-only transaction, so all of them judge the same snapshot,
// each under its own savepoint so a broken query doesn't hide the others. The registered set is
// support/invariant-catalog.ts; a test can add its own.

import pg from 'pg';

import type { TestDb } from '../fixtures/db.ts';
import { backendPidOf, closeConnection, stopBackend } from './backends.ts';
import { EVIDENCE, type EvidenceSource } from './evidence.ts';
import { INVARIANTS } from './invariant-catalog.ts';
import { settlesWithin, sleep, within } from './wait.ts';

/** Each query's deadline in the fixture's checks and watches, unless `statementTimeoutMs` says otherwise. */
export const STATEMENT_TIMEOUT_MS = 30_000;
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
   * Relations the query reads (`schema.table`). While one is missing, the check is skipped
   * instead of failing: the spec names tables before the engine has them.
   */
  readonly requires?: readonly string[];
  /** Where the invariant is specified. */
  readonly source?: string;
}

export type InvariantStatus = 'holds' | 'violated' | 'skipped' | 'error';

export interface InvariantResult {
  readonly id: string;
  readonly title: string;
  readonly status: InvariantStatus;
  /** Up to `sampleRows` violating rows. */
  readonly rows: readonly Record<string, unknown>[];
  /** Why it was skipped, or the query's error. */
  readonly reason?: string;
}

export interface InvariantReport {
  readonly at: Date;
  readonly results: readonly InvariantResult[];
  /** The violated and broken (error) invariants. */
  readonly failures: readonly InvariantResult[];
  readonly ok: boolean;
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
  /** Abandons the check: once it aborts no query starts, and the check rejects with no verdict. */
  readonly signal?: AbortSignal;
}

/** Evaluates `invariants` against the database at `url`, on one snapshot. */
export async function checkInvariants(
  client: pg.ClientBase,
  invariants: readonly Invariant[],
  options: CheckOptions = {},
): Promise<InvariantReport> {
  const sampleRows = options.sampleRows ?? 5;
  const { signal, statementTimeoutMs } = options;
  const selected = options.only === undefined ? invariants : invariants.filter((inv) => options.only?.includes(inv.id));
  const results: InvariantResult[] = [];
  signal?.throwIfAborted();
  await client.query('begin isolation level repeatable read read only');
  try {
    if (statementTimeoutMs !== undefined) {
      await client.query(`set local statement_timeout = ${Math.max(1, Math.ceil(statementTimeoutMs))}`);
    }
    const at = (await client.query<{ at: Date }>('select statement_timestamp() as at')).rows[0]?.at ?? new Date();
    for (const invariant of selected) {
      signal?.throwIfAborted();
      const missing: string[] = [];
      for (const relation of invariant.requires ?? []) {
        const { rows } = await client.query<{ ok: boolean }>('select to_regclass($1) is not null as ok', [relation]);
        if (rows[0]?.ok !== true) missing.push(relation);
      }
      if (missing.length > 0) {
        results.push({ id: invariant.id, title: invariant.title, status: 'skipped', rows: [], reason: `missing ${missing.join(', ')}` });
        continue;
      }
      const queries = typeof invariant.violations === 'string' ? [invariant.violations] : invariant.violations;
      const rows: Record<string, unknown>[] = [];
      let failure: string | undefined;
      for (const [index, violations] of queries.entries()) {
        signal?.throwIfAborted();
        // Newlines around the query, so a comment on its last line can't swallow the closing parenthesis.
        const query = violations.trim().replace(/;+\s*$/, '');
        await client.query('savepoint invariant');
        try {
          const result = await client.query(`select * from (\n${query}\n) as violations limit ${sampleRows + 1}`);
          await client.query('release savepoint invariant');
          rows.push(...result.rows.map((row) => (queries.length > 1 ? { check: index + 1, ...row } : row)));
        } catch (error) {
          // Cancelled because the check was abandoned: no verdict on this invariant.
          if (signal?.aborted) throw error;
          await client.query('rollback to savepoint invariant');
          const err = error as Error & { code?: string };
          const timedOut = err.code === '57014' && statementTimeoutMs !== undefined && /statement timeout/.test(err.message);
          const reason = timedOut ? `did not finish within ${statementTimeoutMs} ms (${err.message})` : err.message;
          failure = `${queries.length > 1 ? `check ${index + 1}: ` : ''}${reason}`;
          break;
        }
      }
      if (failure !== undefined) {
        results.push({ id: invariant.id, title: invariant.title, status: 'error', rows: [], reason: failure });
      } else {
        results.push({
          id: invariant.id,
          title: invariant.title,
          status: rows.length === 0 ? 'holds' : 'violated',
          rows: rows.slice(0, sampleRows),
          ...(rows.length > sampleRows ? { reason: `more than ${sampleRows} violating rows` } : {}),
        });
      }
    }
    signal?.throwIfAborted();
    const failures = results.filter((r) => r.status === 'violated' || r.status === 'error');
    return { at, results, failures, ok: failures.length === 0 };
  } finally {
    await client.query('rollback');
  }
}

/** A report's failures, readable. */
export function formatFailures(report: InvariantReport): string {
  return report.failures
    .map((r) => {
      const head = `${r.id} ${r.status === 'error' ? 'could not be checked' : 'violated'}: ${r.title}`;
      const rows = r.rows.map((row) => `    ${JSON.stringify(row)}`);
      return [head, ...(r.reason === undefined ? [] : [`    ${r.reason}`]), ...rows].join('\n');
    })
    .join('\n');
}

export class InvariantViolation extends Error {
  readonly reports: readonly InvariantReport[];

  constructor(reports: readonly InvariantReport[], when: string) {
    const failing = reports.filter((report) => !report.ok);
    const first = failing[0];
    const text = first === undefined ? '' : formatFailures(first);
    super(`invariants failed ${when} (${failing.length} failing check(s); first at ${first?.at.toISOString()}):\n${text}`);
    this.name = 'InvariantViolation';
    this.reports = reports;
  }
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

/** The `invariants` fixture: the registered invariants plus the test's own, checked against the test database. */
export class InvariantChecks implements EvidenceSource {
  readonly #db: TestDb;
  readonly #own: Invariant[] = [];
  readonly #watches: InvariantWatch[] = [];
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

  [EVIDENCE](): string {
    const lines: string[] = [];
    if (this.#last !== undefined && !this.#last.ok) lines.push(`last invariant check failed:\n${formatFailures(this.#last)}`);
    for (const watch of this.#watches) {
      if (watch.failures.length > 0) lines.push(`invariant watch: ${watch.failures.length} of ${watch.checks} checks failed; first:\n${formatFailures(watch.failures[0] as InvariantReport)}`);
    }
    return lines.join('\n');
  }
}
