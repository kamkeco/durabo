// Invariant checks: SQL predicates evaluated against a live database, during a scenario (in the
// background, while workers and faults run) or after it.
//
// An invariant is a query returning the rows that violate it: no rows, it holds. Every check of a
// set runs in one REPEATABLE READ, read-only transaction, so all of them judge the same snapshot,
// each under its own savepoint so a broken query doesn't hide the others. The registered set is
// support/invariant-catalog.ts; a test can add its own.

import pg from 'pg';

import type { TestDb } from '../fixtures/db.ts';
import { EVIDENCE, type EvidenceSource } from './evidence.ts';
import { INVARIANTS } from './invariant-catalog.ts';
import { sleep } from './wait.ts';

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
}

/** Evaluates `invariants` against the database at `url`, on one snapshot. */
export async function checkInvariants(
  client: pg.ClientBase,
  invariants: readonly Invariant[],
  options: CheckOptions = {},
): Promise<InvariantReport> {
  const sampleRows = options.sampleRows ?? 5;
  const selected = options.only === undefined ? invariants : invariants.filter((inv) => options.only?.includes(inv.id));
  const results: InvariantResult[] = [];
  await client.query('begin isolation level repeatable read read only');
  try {
    const at = (await client.query<{ at: Date }>('select statement_timestamp() as at')).rows[0]?.at ?? new Date();
    for (const invariant of selected) {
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
        // Newlines around the query, so a comment on its last line can't swallow the closing parenthesis.
        const query = violations.trim().replace(/;+\s*$/, '');
        await client.query('savepoint invariant');
        try {
          const result = await client.query(`select * from (\n${query}\n) as violations limit ${sampleRows + 1}`);
          await client.query('release savepoint invariant');
          rows.push(...result.rows.map((row) => (queries.length > 1 ? { check: index + 1, ...row } : row)));
        } catch (error) {
          await client.query('rollback to savepoint invariant');
          failure = `${queries.length > 1 ? `check ${index + 1}: ` : ''}${(error as Error).message}`;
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

/** A background check loop started by `invariants.watch()`. */
export class InvariantWatch {
  readonly #reports: InvariantReport[] = [];
  #checks = 0;
  #stopped = false;
  #loop: Promise<void>;
  #error: Error | undefined;

  constructor(url: string, invariants: () => readonly Invariant[], options: CheckOptions & { intervalMs?: number }) {
    const intervalMs = options.intervalMs ?? 100;
    this.#loop = (async () => {
      const client = new pg.Client({ connectionString: url, application_name: 'e2e:invariants' });
      client.on('error', () => {});
      await client.connect();
      try {
        while (!this.#stopped) {
          const report = await checkInvariants(client, invariants(), options);
          this.#checks += 1;
          if (!report.ok) this.#reports.push(report);
          await sleep(intervalMs);
        }
      } finally {
        await client.end().catch(() => {});
      }
    })().catch((error: Error) => {
      this.#error = error;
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
    return this.#stopped;
  }

  /** Stops the loop. Throws InvariantViolation if any check failed, unless `throwOnFailure` is false. */
  async stop(options: { throwOnFailure?: boolean } = {}): Promise<readonly InvariantReport[]> {
    this.#stopped = true;
    await this.#loop;
    if (this.#error !== undefined) throw new Error(`the invariant watch stopped with an error: ${this.#error.message}`);
    if (options.throwOnFailure !== false && this.#reports.length > 0) {
      throw new InvariantViolation(this.#reports, `during the scenario, ${this.#reports.length} of ${this.#checks} checks`);
    }
    return this.#reports;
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

  /** Evaluates the invariants now, on one snapshot. */
  async check(options: CheckOptions = {}): Promise<InvariantReport> {
    const client = await this.#db.pool.connect();
    try {
      this.#last = await checkInvariants(client, this.all, options);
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

  /** Teardown: stops the watches still running and throws if one saw a failure. */
  async dispose(): Promise<void> {
    const running = this.#watches.filter((watch) => !watch.stopped);
    const errors: string[] = [];
    for (const watch of running) {
      await watch.stop().catch((error: Error) => errors.push(error.message));
    }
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
