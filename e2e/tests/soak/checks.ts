// The soak's continuous checks, each on its own cadence while the soak runs and once more at its
// end. A failure is a violation, which stops the soak at once (journal.ts).
//
//   catalog   the specification's invariant catalog (docs/spec/invariant-catalog.ts) on one snapshot,
//             each query bounded (the catalog at a million tasks outruns 10 s: the soak's population
//             stays bounded by retention, and the report says how big it got). A check that couldn't
//             run (a timeout under load) is counted; three in a row are a violation.
//   ledger    every effect a committed step made is in the ledger once: incrementally, the effects
//             recorded since the last run (workload.ts's AT_MOST_ONCE, restricted to them); and no
//             transactional write twice (soak.tx).
//   metrics   recount_metrics finds the live gauges equal to the tasks, per soak queue.
//   bounds    the engine keeps its documented bounds: no running task whose lease ended more than
//             `overdueMs` ago (the reaper recovers it at its next tick), no scheduled task more than
//             `overdueMs` past its run_at (promotion), no maintenance error (design rule 6), and
//             connections under `maxConnections`. The workload judges each task's own deadline.
//   sizes     every table of the engine's schema, its dead tuples, deferrals, connections: sampled,
//             and at the end judged for growth over the steady phase (after a quarter of the run,
//             before the quiet period): a table whose smallest size in the phase's last quarter is
//             more than 1.25 times its largest in the second quarter, plus a floor, keeps growing
//             (a bounded population plateaus; a linear growth is 1.5 times there). Tables the engine
//             keeps growing by design are left out of the judgement, with why.
//   logs      no record at ERROR in any process's log but those the plan or a fault explains
//             (EXPECTED_ERRORS, each with its reason); every exit status a fault explains (fleet.ts).

import type { TestDb } from '../../fixtures/db.ts';
import type { InvariantChecks } from '../../fixtures/invariants.ts';
import { formatFailures } from '../../support/invariants.ts';
import { sleep } from '../../support/wait.ts';
import type { FaultKind } from './faults.ts';
import type { ErrorLine, Fleet } from './fleet.ts';
import type { Journal } from './journal.ts';

export interface ChecksOptions {
  readonly catalogEveryMs: number;
  /** Each catalog query's deadline, and the whole check's. */
  readonly catalogBudgetMs: number;
  readonly ledgerEveryMs: number;
  readonly metricsEveryMs: number;
  readonly boundsEveryMs: number;
  readonly sizesEveryMs: number;
  readonly logsEveryMs: number;
  /** A running task's lease, or a scheduled task's run_at, this far past is overdue. */
  readonly overdueMs: number;
  readonly maxConnections: number;
  /** The workers' lease: a fault explains a record up to two leases after it. */
  readonly leaseMs: number;
  /** Catalog invariants left out while the soak runs (I2 and I4 under clock jumps), with why. */
  readonly skipInvariants?: { readonly ids: readonly string[]; readonly why: string };
  /** The soak's queues, for recount_metrics. */
  readonly queues: readonly string[];
}

export const DEFAULT_CHECKS: Omit<ChecksOptions, 'queues'> = {
  catalogEveryMs: 30_000,
  catalogBudgetMs: 10_000,
  ledgerEveryMs: 15_000,
  metricsEveryMs: 60_000,
  boundsEveryMs: 15_000,
  sizesEveryMs: 60_000,
  logsEveryMs: 5_000,
  overdueMs: 60_000,
  maxConnections: 150,
  leaseMs: 10_000,
};

/** Fault kinds that hold up a worker's renewals: its process stopped, its connections cut, or task rows it renews held by another session. */
const RENEWAL_FAULTS: readonly FaultKind[] = ['stop', 'blackhole', 'reset', 'locks'];

export interface ExpectedError {
  readonly pattern: RegExp;
  readonly why: string;
  /** Expected only when one of these faults struck the process within two leases before the record; always when absent. */
  readonly faults?: readonly FaultKind[];
}

/** Records at ERROR the plan or a fault explains: anything else in a log is a violation. */
export const EXPECTED_ERRORS: readonly ExpectedError[] = [
  { pattern: /the program fails here/, why: "a program's `fail` operation (NonRetryable), or a kid planned to fail: the task fails for good, which both SDKs log at ERROR" },
  { pattern: /wait_cancelled|WaitCancelled/, why: 'a task resumed after a cancellation replays the wait that recorded it and fails for good (wait_cancelled), as the SDKs document' },
  {
    // "(2/3 of the lease); aborting its handler", then "and its handler still runs after the abort;
    // exiting the process with status 70" (sdk/typescript/src/lease.ts).
    pattern: /lease not renewed for [\d.]+ s/,
    faults: RENEWAL_FAULTS,
    why: "TypeScript's watchdog aborting a handler whose lease a fault kept from being renewed for 2/3 of the lease (a stop, a partition, a reset, rows held), or ending the process (70) when the handler still runs: the fencing working",
  },
  {
    pattern: /the process didn't exit with status 7[01] within \d+ ms; killing it with SIGKILL/,
    faults: RENEWAL_FAULTS,
    why: "TypeScript's lease thread killing its own process (SIGKILL) when the exit it asked for hadn't happened by the lease deadline: after a stop past the deadline it wakes late, as the SDK's README says (Workers, exit statuses)",
  },
  {
    // Its outcome, its step failures or a call of the attempt (a page of history, say) failed on a
    // connection the fault cut: "...; its lease will expire" (sdk/typescript/src/worker.ts).
    pattern: /^\S+Z ERROR ripresa\.worker: task \S+(:| failed \(| \().*(the|its) lease will (expire|run out)/s,
    faults: RENEWAL_FAULTS,
    why: "TypeScript's worker unable to write an attempt's outcome, or to make a call of it, over connections a fault cut or held up: it lets the lease run out and the task is recovered (sdk/typescript/src/worker.ts)",
  },
  {
    pattern: /ending the process \(exit status 70\)/,
    faults: RENEWAL_FAULTS,
    why: "the Python SDK's watchdog ending a worker whose user code still ran at its local lease deadline after a fault held its renewals up: the fencing working",
  },
];

/** Tables left out of the growth judgement: they grow by design, with the run. */
export const GROWS_BY_DESIGN: Readonly<Record<string, string>> = {
  audit: "one row for every administrative call (the soak's cancels, resumes, drains and recounts), kept",
  workers: 'one registration for every worker start, kept a week after its last heartbeat (retention_worker_ms)',
  schema_migrations: 'install history',
};

export interface SizeSample {
  readonly at: number;
  /** Bytes of each table of the engine's schema, indexes and TOAST included. */
  readonly bytes: Readonly<Record<string, number>>;
  readonly dead: Readonly<Record<string, number>>;
  readonly live: Readonly<Record<string, number>>;
  readonly connections: number;
  readonly deferrals: number;
  readonly maintenanceErrors: number;
  readonly ledgerBytes: number;
  /**
   * E17's history layout (ripresa_v1.history_status() and the cursor's tables): buckets attached and
   * the cap, the overflow table's rows (to 1,000), buckets due for a maintainer's detach, tasks the
   * row-delete cursor set aside (retention_deferred) and finished tasks with history still to move.
   */
  readonly history?: {
    readonly attached: number;
    readonly cap: number;
    readonly overflowRows: number;
    readonly due: number;
    readonly retentionDeferred: number;
    readonly pendingMoves: number;
  };
}

export interface CheckRun {
  readonly at: number;
  readonly ms: number;
  readonly ok: boolean;
}

/**
 * Growth in the steady phase: a table's smallest value in the last quarter of the phase's samples
 * above 1.25 times its largest in the second quarter, plus a floor. Needs 8 samples.
 */
export function judgeGrowth(
  samples: readonly SizeSample[],
  steady: { from: number; to: number },
  floors: { bytes: number; dead: number } = { bytes: 8 * 1024 * 1024, dead: 50_000 },
): { relation: string; metric: 'bytes' | 'dead'; first: number; second: number }[] {
  const window = samples.filter((s) => s.at >= steady.from && s.at <= steady.to);
  if (window.length < 8) return [];
  const quarter = Math.floor(window.length / 4);
  const [a, b] = [window.slice(quarter, 2 * quarter), window.slice(window.length - quarter)];
  const out: { relation: string; metric: 'bytes' | 'dead'; first: number; second: number }[] = [];
  for (const metric of ['bytes', 'dead'] as const) {
    const relations = new Set(window.flatMap((s) => Object.keys(s[metric])));
    for (const relation of relations) {
      if (relation in GROWS_BY_DESIGN) continue;
      const first = Math.max(...a.map((s) => s[metric][relation] ?? 0));
      const second = Math.min(...b.map((s) => s[metric][relation] ?? 0));
      if (second > 1.25 * first + floors[metric]) out.push({ relation, metric, first, second });
    }
  }
  return out;
}

/** The incremental ledger check: AT_MOST_ONCE over the effects recorded in (after, upTo]. */
export const LEDGER_SINCE = `
  with touched as (
    select distinct effect from e2e.fx where id > $1 and id <= $2 and phase in ('done', 'ack')),
  acks as (
    select f.effect, min((f.detail ->> 'by')::bigint) as lo, max((f.detail ->> 'by')::bigint) as hi
      from e2e.fx f join touched t using (effect) where f.phase = 'ack' and f.id <= $2 group by f.effect),
  dones as (
    select f.effect, f.attempt, count(*) as n
      from e2e.fx f join touched t using (effect) where f.phase = 'done' and f.id <= $2 group by f.effect, f.attempt)
  select a.effect, a.lo, a.hi, (select jsonb_object_agg(d.attempt, d.n) from dones d where d.effect = a.effect) as dones
    from acks a
   where a.lo <> a.hi
      or exists (select 1 from dones d where d.effect = a.effect and (d.attempt > a.hi or (d.attempt = a.hi and d.n <> 1)))
      or not exists (select 1 from dones d where d.effect = a.effect and d.attempt = a.hi)
   limit 50`;

export class Checks {
  readonly #db: TestDb;
  readonly #invariants: InvariantChecks;
  readonly #fleet: Fleet;
  readonly #journal: Journal;
  readonly #options: ChecksOptions;
  /** Whether a fault of these kinds struck the process in the window (the fault scheduler's `struck`); none without one. */
  readonly #struck: (process: string, at: number, kinds: readonly FaultKind[], lookbackMs: number) => boolean;
  readonly #stop = new AbortController();
  readonly #loops: Promise<void>[] = [];
  readonly runs: Record<string, CheckRun[]> = {};
  readonly samples: SizeSample[] = [];
  readonly expected = new Map<string, number>();
  #ledgerAfter = 0;
  #txAfter = 0;
  #catalogErrors = 0;

  constructor(
    deps: { db: TestDb; invariants: InvariantChecks; fleet: Fleet; journal: Journal; struck?: (process: string, at: number, kinds: readonly FaultKind[], lookbackMs: number) => boolean },
    options: ChecksOptions,
  ) {
    this.#db = deps.db;
    this.#struck = deps.struck ?? (() => false);
    this.#invariants = deps.invariants;
    this.#fleet = deps.fleet;
    this.#journal = deps.journal;
    this.#options = options;
    deps.fleet.onError = (line) => this.#errorLine(line);
  }

  start(): void {
    const o = this.#options;
    this.#every('catalog', o.catalogEveryMs, () => this.catalog());
    this.#every('ledger', o.ledgerEveryMs, () => this.ledger());
    this.#every('metrics', o.metricsEveryMs, () => this.metrics());
    this.#every('bounds', o.boundsEveryMs, () => this.bounds());
    this.#every('sizes', o.sizesEveryMs, () => this.sizes());
    this.#every('logs', o.logsEveryMs, () => this.logs());
  }

  async stop(): Promise<void> {
    this.#stop.abort();
    await Promise.allSettled(this.#loops);
  }

  /** Every check once, at the end: the catalog with no skip but those the faults need. */
  async final(): Promise<void> {
    for (const [name, fn] of [
      ['logs', () => this.logs()],
      ['ledger', () => this.ledger()],
      ['catalog', () => this.catalog()],
      ['metrics', () => this.metrics()],
      ['bounds', () => this.bounds()],
      ['sizes', () => this.sizes()],
    ] as const) {
      if (this.#journal.signal.aborted) return;
      await this.#timed(name, fn);
    }
  }

  async catalog(): Promise<boolean> {
    const skip = new Set(this.#options.skipInvariants?.ids ?? []);
    const only = this.#invariants.all.map((i) => i.id).filter((id) => !skip.has(id));
    const report = await this.#invariants.check({
      only,
      statementTimeoutMs: this.#options.catalogBudgetMs,
      budgetMs: this.#options.catalogBudgetMs,
      controlUrl: this.#db.directUrl,
    });
    const violated = report.failures.filter((f) => f.status === 'violated');
    if (violated.length > 0) {
      this.#journal.violate('catalog', `${violated.map((f) => f.id).join(', ')} violated`, formatFailures({ ...report, failures: violated }));
      return false;
    }
    if (report.failures.length > 0) {
      this.#catalogErrors += 1;
      this.#journal.count('check:catalog-unchecked');
      this.#journal.note(`catalog: ${report.failures.map((f) => `${f.id} ${f.reason ?? ''}`).join('; ')}`);
      if (this.#catalogErrors >= 3) this.#journal.violate('catalog', `the catalog could not be checked 3 times in a row`, formatFailures(report));
      return false;
    }
    this.#catalogErrors = 0;
    return true;
  }

  async ledger(): Promise<boolean> {
    const [{ hi }] = (await this.#db.query<{ hi: string | null }>('select max(id) as hi from e2e.fx')) as [{ hi: string | null }];
    const upTo = Number(hi ?? 0);
    if (upTo > this.#ledgerAfter) {
      const rows = await this.#db.query(LEDGER_SINCE, [this.#ledgerAfter, upTo]);
      if (rows.length > 0) {
        this.#journal.violate('ledger', `${rows.length} effect(s) not once per committed step`, rows);
        return false;
      }
      this.#ledgerAfter = upTo;
    }
    const [{ txhi }] = (await this.#db.query<{ txhi: string | null }>('select max(id) as txhi from soak.tx')) as [{ txhi: string | null }];
    const txUpTo = Number(txhi ?? 0);
    if (txUpTo > this.#txAfter) {
      const twice = await this.#db.query(
        `select key, array_agg(epoch order by id) as epochs from soak.tx
          where key in (select key from soak.tx where id > $1 and id <= $2) group by key having count(*) > 1 limit 50`,
        [this.#txAfter, txUpTo],
      );
      if (twice.length > 0) {
        this.#journal.violate('ledger', `${twice.length} transactional write(s) committed more than once`, twice);
        return false;
      }
      this.#txAfter = txUpTo;
    }
    return true;
  }

  async metrics(): Promise<boolean> {
    for (const queue of this.#options.queues) {
      const corrections = await this.#db.query(`select * from ripresa_v1.recount_metrics($1, '{"reason": "soak"}')`, [queue]);
      if (corrections.length > 0) {
        this.#journal.violate('metrics', `recount_metrics corrected queue ${queue}'s gauges`, corrections);
        return false;
      }
    }
    return true;
  }

  async bounds(): Promise<boolean> {
    const overdue = await this.#db.query(
      `select t.id, t.queue, t.task, t.state, l.expires_at, t.run_at, t.epoch
         from ripresa.tasks t join ripresa.leases l on l.task_id = t.id
        where t.state = 'running' and l.expires_at < clock_timestamp() - $1::int * interval '1 millisecond'
       union all
       select t.id, t.queue, t.task, t.state, null, t.run_at, t.epoch
         from ripresa.tasks t
        where t.state = 'scheduled' and t.run_at < clock_timestamp() - $1::int * interval '1 millisecond'
       limit 20`,
      [this.#options.overdueMs],
    );
    if (overdue.length > 0) {
      this.#journal.violate('bounds', `${overdue.length} task(s) more than ${this.#options.overdueMs} ms past their lease or run_at`, overdue);
      return false;
    }
    const errors = await this.#db.query<{ id: string; at: Date; job: string; task_id: string | null; sqlstate: string | null; message: string | null }>(
      'select id, at, job, task_id, sqlstate, message from ripresa.maintenance_errors order by at limit 20',
    );
    if (errors.length > 0) {
      this.#journal.violate('bounds', `${errors.length} maintenance error(s)`, errors);
      return false;
    }
    const [{ n }] = (await this.#db.query<{ n: number }>('select count(*)::int as n from pg_stat_activity where datname = current_database()')) as [{ n: number }];
    if (n > this.#options.maxConnections) {
      const who = await this.#db.query(
        `select application_name, state, count(*)::int as n from pg_stat_activity where datname = current_database() group by 1, 2 order by 3 desc`,
      );
      this.#journal.violate('bounds', `${n} connections to the database, more than ${this.#options.maxConnections}`, who);
      return false;
    }
    return true;
  }

  async sizes(): Promise<boolean> {
      // E17's history layout: a finished task's row and history live in bucket partitions of
      // ripresa.finished and of each member's twin, created and dropped with their buckets; each
      // partition counts toward its tree's root, so the judgement sees ripresa.finished, not a bucket.
      const rows = await this.#db.query<{ relname: string; bytes: string; live: string | null; dead: string | null }>(
        `select coalesce(r.relname, c.relname) as relname, sum(pg_total_relation_size(c.oid))::bigint as bytes,
          sum(s.n_live_tup)::bigint as live, sum(s.n_dead_tup)::bigint as dead
     from pg_class c join pg_namespace n on n.oid = c.relnamespace
     left join pg_stat_user_tables s on s.relid = c.oid
     left join pg_class r on r.oid = pg_partition_root(c.oid)
    where n.nspname = 'ripresa' and c.relkind in ('r', 'p')
    group by 1`,
      );
      const [extra] = await this.#db.query<{ connections: number; deferrals: number; errors: number; ledger: string; status: Record<string, unknown>; deferred: number; moves: number }>(
        `select (select count(*)::int from pg_stat_activity where datname = current_database()) as connections,
          (select count(*)::int from ripresa.tick_deferrals) as deferrals,
          (select count(*)::int from ripresa.maintenance_errors) as errors,
          pg_total_relation_size('e2e.fx') as ledger,
          ripresa_v1.history_status() as status,
          (select count(*)::int from ripresa.retention_deferred) as deferred,
          (select count(*)::int from ripresa.history_moves) as moves`,
      );
      const status = extra?.status ?? {};
      const sample: SizeSample = {
        at: Date.now(),
        bytes: Object.fromEntries(rows.map((r) => [r.relname, Number(r.bytes)])),
        dead: Object.fromEntries(rows.map((r) => [r.relname, Number(r.dead ?? 0)])),
        live: Object.fromEntries(rows.map((r) => [r.relname, Number(r.live ?? 0)])),
        connections: extra?.connections ?? 0,
        deferrals: extra?.deferrals ?? 0,
        maintenanceErrors: extra?.errors ?? 0,
        ledgerBytes: Number(extra?.ledger ?? 0),
        history: {
          attached: Number(status.attached ?? 0),
          cap: Number(status.cap ?? 0),
          overflowRows: Number(status.overflow_rows ?? 0),
          due: Number(status.due_count ?? 0),
          retentionDeferred: extra?.deferred ?? 0,
          pendingMoves: extra?.moves ?? 0,
        },
      };
      this.samples.push(sample);
      return true;
  }

  /** The growth judgement over the samples of the steady phase, at the end. */
  judgeGrowth(steady: { from: number; to: number }): boolean {
    const grown = judgeGrowth(this.samples, steady);
    if (grown.length > 0) {
      this.#journal.violate('sizes', `${grown.length} relation(s) kept growing in the steady phase`, grown);
      return false;
    }
    return true;
  }

  async logs(): Promise<boolean> {
    this.#fleet.scanLogs();
    return !this.#journal.signal.aborted;
  }

  /** Classifies one record at ERROR: expected (counted, by reason) or a violation. */
  #errorLine(line: ErrorLine): void {
    const lookback = 2 * this.#options.leaseMs;
    const known = EXPECTED_ERRORS.find(
      (e) => e.pattern.test(line.text) && (e.faults === undefined || this.#struck(line.process, line.at, e.faults, lookback)),
    );
    if (known !== undefined) {
      this.expected.set(known.why, (this.expected.get(known.why) ?? 0) + 1);
      this.#journal.count('log:expected-error');
      return;
    }
    this.#journal.violate('logs', `${line.process} logged an error no fault explains`, line);
  }

  #every(name: string, ms: number, fn: () => Promise<boolean>): void {
    const signal = AbortSignal.any([this.#stop.signal, this.#journal.signal]);
    this.#loops.push(
      (async () => {
        while (!signal.aborted) {
          await sleep(ms, signal);
          if (signal.aborted) return;
          try {
            await this.#timed(name, fn);
          } catch (error) {
            if (!signal.aborted) this.#journal.violate(name, `the ${name} check failed to run: ${(error as Error).message}`, (error as Error).stack);
          }
        }
      })(),
    );
  }

  async #timed(name: string, fn: () => Promise<boolean>): Promise<void> {
    const started = performance.now();
    const ok = await fn();
    (this.runs[name] ??= []).push({ at: Date.now(), ms: Math.round(performance.now() - started), ok });
    this.#journal.count(`check:${name}`);
  }
}
