// Helpers for the hot-path tests: plans of every statement a call runs (auto_explain, nested
// statements included), the buffers a call touches, client-side p50s, and backlogs built with
// generate_series. Every measured call runs in a transaction that is rolled back, so the backlog
// stays the same from one measurement to the next.

import { appendFileSync, mkdirSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

import type pg from 'pg';

export const T0 = '2030-01-01T00:00:00.000Z';
/**
 * RIPRESA_E2E_HEAVY=1 runs the heavy variants: backlogs of 1M rows and more. By default each
 * property is checked at a small scale (10k rows), where a plan or a cost that grew with the
 * backlog shows just the same.
 */
export const HEAVY = process.env.RIPRESA_E2E_HEAVY === '1';

export const WORKER = '00000000-0000-4000-8000-0000000000c1';

/** A SQL literal. */
export function lit(value: string | number | null): string {
  if (value === null) return 'null';
  if (typeof value === 'number') return String(value);
  return `'${value.replaceAll("'", "''")}'`;
}

export function claimSql(queue: string, caps: unknown, limit: number, leaseMs = 30_000): string {
  return `select * from ripresa_v1.claim(${lit(WORKER)}, ${lit(queue)}, ${lit(JSON.stringify(caps))}, ${limit}, ${leaseMs})`;
}

export interface PlanNode {
  'Node Type': string;
  'Relation Name'?: string;
  'Index Name'?: string;
  'Shared Hit Blocks'?: number;
  'Shared Read Blocks'?: number;
  Plans?: PlanNode[];
  [key: string]: unknown;
}

export interface StatementPlan {
  query: string;
  plan: PlanNode;
  jit: boolean;
}

function walk(node: PlanNode, visit: (n: PlanNode, path: PlanNode[]) => void, path: PlanNode[] = []): void {
  visit(node, path);
  for (const child of node.Plans ?? []) walk(child, visit, [...path, node]);
}

function scansOf(node: PlanNode): string[] {
  const out: string[] = [];
  walk(node, (n) => {
    if (n['Relation Name'] !== undefined) out.push(n['Relation Name']);
  });
  return out;
}

/**
 * Tables whose size doesn't grow with the workload: one row each (the installation record of the
 * notifications-and-security stream, retention's sweep position, E11's drain_ack, E17's bucket_ack and
 * retention_cursor, each keyed by `one boolean check (one)`), or one a tick job at most (the halving a
 * job's budget cut short). Node-type checks skip them; the row bound still applies.
 */
const FIXED_SIZE = new Set([
  'installation', 'retention_sweep', 'tick_bisections', 'drain_ack', 'bucket_ack', 'retention_cursor',
]);

/**
 * Indexes whose size worker concurrency bounds, not the backlog: the running set (contract section
 * 8). A full scan of one is fine; the row bound still applies.
 */
const BOUNDED_INDEXES = new Set(['tasks_running']);

/** Rows one scan node may read (returned or filtered out) in a hot-path statement. */
export const MAX_SCAN_ROWS = 1_000;

/**
 * What makes a hot-path plan grow with the data, on tables that grow with the workload: a
 * sequential scan; a full index scan (no index condition) that no LIMIT bounds; a sort whose
 * input reads a table (sorting a capability list or a batch's ids is fine); JIT; and on any table,
 * a scan node that actually read more than MAX_SCAN_ROWS rows, returned or removed by a filter.
 */
export function planProblems(statements: StatementPlan[], maxRows = MAX_SCAN_ROWS): string[] {
  const problems: string[] = [];
  for (const s of statements) {
    const where = s.query.replace(/\s+/g, ' ').slice(0, 120);
    if (s.jit) problems.push(`JIT in: ${where}`);
    walk(s.plan, (n, path) => {
      const rel = n['Relation Name'];
      const grows = rel !== undefined && !FIXED_SIZE.has(rel);
      if (grows && n['Node Type'] === 'Seq Scan') problems.push(`Seq Scan on ${rel} in: ${where}`);
      if (
        grows &&
        /^Index (Only )?Scan$/.test(n['Node Type']) &&
        n['Index Cond'] === undefined &&
        !BOUNDED_INDEXES.has(String(n['Index Name'])) &&
        !path.some((p) => p['Node Type'] === 'Limit')
      ) {
        problems.push(`full ${n['Node Type']} on ${rel} in: ${where}`);
      }
      if (/Sort/.test(n['Node Type']) && scansOf(n).some((r) => !FIXED_SIZE.has(r))) {
        problems.push(`${n['Node Type']} over ${scansOf(n).join(', ')} in: ${where}`);
      }
      if (rel !== undefined) {
        const loops = Number(n['Actual Loops'] ?? 1);
        const read = loops * (Number(n['Actual Rows'] ?? 0) + Number(n['Rows Removed by Filter'] ?? 0));
        if (read > maxRows) problems.push(`${n['Node Type']} on ${rel} read ${read} rows in: ${where}`);
      }
    });
  }
  return problems;
}

/** The plans of every statement `sql` runs, nested ones included, with their buffers. */
export async function statementPlans(client: pg.Client, sql: string): Promise<StatementPlan[]> {
  const notices: string[] = [];
  const onNotice = (msg: { message?: string | undefined }): void => {
    if (msg.message?.includes('plan:')) notices.push(msg.message);
  };
  client.on('notice', onNotice);
  try {
    await client.query('begin');
    await client.query("load 'auto_explain'");
    for (const setting of [
      'auto_explain.log_min_duration = 0',
      'auto_explain.log_analyze = on',
      'auto_explain.log_buffers = on',
      'auto_explain.log_timing = off',
      "auto_explain.log_format = 'json'",
      'auto_explain.log_nested_statements = on',
      "auto_explain.log_level = 'notice'",
    ]) {
      await client.query(`set local ${setting}`);
    }
    await client.query(sql);
  } finally {
    await client.query('rollback');
    client.off('notice', onNotice);
  }
  return notices.map((text) => {
    const json = JSON.parse(text.slice(text.indexOf('plan:') + 'plan:'.length)) as {
      'Query Text': string;
      Plan: PlanNode;
      JIT?: unknown;
    };
    return { query: json['Query Text'], plan: json.Plan, jit: json.JIT !== undefined };
  });
}

/** Shared buffers (hit + read) the whole call touches, nested statements included. */
export async function callBuffers(client: pg.Client, sql: string): Promise<number> {
  await client.query('begin');
  try {
    const { rows } = await client.query<{ 'QUERY PLAN': [{ Plan: PlanNode }] }>(
      `explain (analyze, buffers, timing off, format json) ${sql}`,
    );
    const plan = rows[0]?.['QUERY PLAN'][0]?.Plan as PlanNode;
    return (plan['Shared Hit Blocks'] ?? 0) + (plan['Shared Read Blocks'] ?? 0);
  } finally {
    await client.query('rollback');
  }
}

/** Client-side p50 in milliseconds of `sql`, each run in a rolled-back transaction. */
export async function p50(client: pg.Client, sql: string, reps = 50): Promise<number> {
  const times: number[] = [];
  for (let i = 0; i < reps; i++) {
    await client.query('begin');
    const start = performance.now();
    await client.query(sql);
    times.push(performance.now() - start);
    await client.query('rollback');
  }
  times.sort((a, b) => a - b);
  return Math.round((times[Math.floor(times.length / 2)] as number) * 1000) / 1000;
}

/**
 * The buffers a call touches in its steady state: the least of `runs` identical calls, each rolled
 * back. A call's first run after its cached plans were invalidated also replans them: catalog and
 * statistics reads, which no backlog causes and which autovacuum, or a cache reset after other
 * databases' DDL, brings at any moment (FT, item 3, measured on 15 for a claim of 1: 36-42 steady,
 * 44-460 right after a vacuum or analyze of a table it reads, whatever the backlog, about 2,900
 * after a cache reset, and steady again on the next call). A cost that grows with the data is in
 * every run, so it is in the least.
 */
export async function steadyBuffers(client: pg.Client, sql: string, runs = 3): Promise<number> {
  let least = Number.POSITIVE_INFINITY;
  for (let i = 0; i < runs; i++) least = Math.min(least, await callBuffers(client, sql));
  return least;
}

/** Rows `sql` returns, in a rolled-back transaction. */
export async function rolledBack<R extends pg.QueryResultRow>(client: pg.Client, sql: string): Promise<R[]> {
  await client.query('begin');
  try {
    return (await client.query<R>(sql)).rows;
  } finally {
    await client.query('rollback');
  }
}

export interface Backlog {
  queue: string;
  /** Distinguishes the ids of different backlogs in one database: 0 to 65535. */
  series: number;
  state: 'ready' | 'scheduled' | 'waiting' | 'succeeded';
  version: number;
  priority?: number;
  /** SQL for run_at, given the row number g: for example "'2030-01-01'::timestamptz + g * interval '1 ms'". */
  runAt: string;
  task?: string;
}

/** The id of row g of a backlog. */
export function backlogId(series: number, g: number): string {
  return `00000000-0000-7000-${series.toString(16).padStart(4, '0')}-${g.toString(16).padStart(12, '0')}`;
}

/**
 * Inserts rows from + 1 to to of a backlog, straight into ripresa.tasks, 25,000 rows a statement:
 * a long transaction would hold back pruning in the whole cluster, and with it the HOT renewals
 * of tests running beside this one.
 */
export async function growBacklog(client: pg.Client, b: Backlog, from: number, to: number): Promise<void> {
  for (let start = from; start < to; start += 25_000) {
    await insertBacklog(client, b, start, Math.min(to, start + 25_000));
  }
}

async function insertBacklog(client: pg.Client, b: Backlog, from: number, to: number): Promise<void> {
  const finished = b.state === 'succeeded';
  const finishedAt = `${lit(T0)}::timestamptz - interval '1 hour'`;
  // A finished task's expire_at is its finish plus its queue's retention, as a final transition sets it (E17).
  const expireAt = `ripresa.add_ms(${finishedAt}, (select q.retention_ms from ripresa.queues as q where q.name = ${lit(b.queue)}))`;
  const rows = `
    select x.id, ${lit(b.queue)}, ${lit(b.task ?? 'job')}, ${lit(b.state)}, ${b.priority ?? 0}, x.run_at,
      ${b.version}, '{}'::jsonb, 1, '{"kind": "none"}'::jsonb, least(x.run_at, ${lit(T0)}::timestamptz), x.id,
      ${finished ? 1 : 0}, ${finished ? finishedAt : 'null'}, ${finished ? expireAt : 'null'},
      ${finished ? "'{}'::jsonb" : 'null'}
    from generate_series(${from + 1}, ${to}) as g
    cross join lateral (select ('00000000-0000-7000-${b.series.toString(16).padStart(4, '0')}-'
                                 || lpad(to_hex(g), 12, '0'))::uuid as id,
                               ${b.runAt} as run_at) as x`;
  const columns = `id, queue, task, state, priority, run_at, handler_version, payload,
      max_attempts, retry, enqueued_at, root_id, epoch, finished_at, expire_at, result`;
  if (!finished) {
    await client.query(`insert into ripresa.tasks (${columns}) ${rows}`);
    return;
  }
  // A finished task is in the finished tables (E17, L2): here the overflow table, where a final
  // transition puts it when no bucket is open for its expire_at (as on the tests' clock), with its
  // entry in the row-delete cursor's due list.
  await client.query(`
    with f as (
      insert into ripresa.finished_overflow (${columns}, bucket_at, row_delete)
      select r.*, r.expire_at, true from (${rows}) as r(${columns})
      returning id, expire_at)
    insert into ripresa.retention_due (expire_at, task_id) select f.expire_at, f.id from f`);
}

/**
 * A ready task in a queue of its own ('warm'), and a function that claims it in a rolled-back
 * transaction. A vacuum or analyze that changes ripresa.tasks's pg_class row (autovacuum's
 * included) makes each session's next claim rebuild the relcache entries and replan its statements
 * once, about 70 buffers whatever the backlog (contract section 7). Called right before a measured
 * claim, this claim pays that instead, and its probe stays in its own queue, so it never touches
 * the measured queue's entries: the measurement is of a claim that has planned, like any other.
 */
export async function warmClaim(client: pg.Client, series: number): Promise<() => Promise<void>> {
  await client.query("select ripresa_v1.put_queue('warm', '{}')");
  const runAt = `${lit(T0)}::timestamptz - interval '1 hour'`;
  await growBacklog(client, { queue: 'warm', series, state: 'ready', version: 1, runAt }, 0, 1);
  const sql = claimSql('warm', [{ task: 'job', version: 1 }], 1);
  return async () => {
    await rolledBack(client, sql);
  };
}

/**
 * VACUUM ripresa.tasks, then what a vacuum that changes the table's pg_class row does to every
 * session, every time: it invalidates the table's relcache entry, so the session's next claim
 * replans. Rewriting a reloption the cost tests set anyway does that; warmClaim pays for it.
 */
export async function vacuumTasks(client: pg.Client): Promise<void> {
  await client.query('vacuum ripresa.tasks');
  await client.query('alter table ripresa.tasks set (autovacuum_enabled = off)');
}

/** Appends a measurement to e2e/.e2e/hot-path.jsonl and prints it. */
export function record(measurement: Record<string, unknown>): void {
  const file = join(dirname(fileURLToPath(import.meta.url)), '..', '..', '.e2e', 'hot-path.jsonl');
  mkdirSync(dirname(file), { recursive: true });
  const line = JSON.stringify({ at: new Date().toISOString(), ...measurement });
  appendFileSync(file, `${line}\n`);
  console.log(`measurement ${line}`);
}
