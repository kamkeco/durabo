// One scan budget a call (contract, "Operator reads (E19)"): every read function reads at most
// ripresa.cli_scan_rows() (10,000) index entries a call, shared by everything it lists and counts,
// plus a few (the entry that tells a count it has more, a lookup or two). The review's shapes, 20
// queues of ready and scheduled tasks beside a running set, at two backlog sizes, built through

/**
 * Autovacuum off for every one of ripresa's tables in the test's database, so the fixture's vacuum
 * (vacuumTasks) is the only one and nothing of autovacuum's holds this database's horizon through it:
 * an autovacuum worker's ANALYZE of ripresa.attempts, which the claims fill, left the last claim
 * batch's 100 dead versions not yet removable (CLI budget round 7, vacuum-probe run 1, PostgreSQL 17).
 */
async function noAutovacuum(s: pg.Client): Promise<void> {
  const { rows } = await s.query<{ t: string }>("select c.relname as t from pg_class as c where c.relnamespace = 'ripresa'::regnamespace and c.relkind = 'r'");
  for (const { t } of rows) await s.query(`alter table ripresa.${t} set (autovacuum_enabled = false)`);
}

/**
 * The fixture's vacuum of ripresa.tasks, which takes every removable dead version out of every index
 * too: INDEX_CLEANUP ON. The default (AUTO) skips the indexes when dead versions are on fewer than 2%
 * of the table's pages (PostgreSQL's index vacuuming bypass): with an autovacuum between claim batches
 * leaving the last batch's 100 to this vacuum, list_tasks' scan of tasks_pkey read 10,101 entries
 * and fetched 10,001 rows (bg-31, PostgreSQL 18; "index scan bypassed: 6 pages from table (0.47% of
 * total) have 100 dead item identifiers" in the round-7 probe). Returns what the vacuum says it left
 * and what held the horizon, for the budget's failure messages: a version still dead is in the
 * entries a call reads, which the budget doesn't excuse.
 */
async function vacuumTasks(s: pg.Client): Promise<string> {
  const notes: string[] = [];
  const listen = (m: { message?: string | undefined }): void => { notes.push(String(m.message)); };
  s.on('notice', listen);
  try {
    await s.query('vacuum (verbose, analyze, index_cleanup on) ripresa.tasks');
  } finally {
    s.off('notice', listen);
  }
  const done = notes.find((n) => /^finished vacuuming "[^"]*\.ripresa\.tasks"/.test(n)) ?? '';
  const left = done.split('\n').filter((l) => /^(tuples|removable cutoff|index scan)/.test(l)).join('; ');
  const holders = (await s.query(`select datname, backend_type, state, backend_xid::text as xid, backend_xmin::text as xmin, left(query, 80) as query
                                    from pg_stat_activity where (backend_xid is not null or backend_xmin is not null) and pid <> pg_backend_pid()`)).rows;
  return `vacuum: ${left || 'no verbose report'}; horizon holders then: ${JSON.stringify(holders)}`;
}

// the engine; the entries each call returns from ripresa's indexes are counted by PostgreSQL
// (pg_stat_get_xact_tuples_returned). Where the budget stops a page, its cursor carries on, and the
// pages together list every queue and routing key once. The larger backlog is the smallest that
// still gives every call more to read than its budget: more than 10,000 ready tasks (ready_versions,
// task_counts, list_queues' counts) and more than 10,000 running ones (list_workers), with a few
// scheduled ones beside them, about 21,000 tasks rather than review 1's 34,200, so the teardown
// check of the invariant catalog stays well inside its budget on a loaded machine (CLI review 2).

import type pg from 'pg';

import { expect, test } from '../../fixtures/index.ts';
import { planProblems, statementPlans } from '../claims/helpers.ts';
import { WORKER_ID } from './helpers.ts';

const BUDGET = 10_000;
const SLACK = 50;
const QUEUES = 20;
const NAMES = Array.from({ length: QUEUES }, (_, i) => `b${i + 1}`).sort();

const CALLS = [
  'select ripresa_v1.list_queues(null, 100, 1000)',
  'select ripresa_v1.list_queues(null, 100, 10000)',
  "select * from ripresa_v1.queue('b1')",
  'select ripresa_v1.ready_versions(3600000, 1000)',
  'select * from ripresa_v1.task_counts(null, 10000)',
  "select * from ripresa_v1.task_counts('b1', 10000)",
  'select ripresa_v1.list_workers(false, 3600000, null, 1000)',
  'select * from ripresa_v1.maintenance_lag()',
  'select ripresa_v1.schema_migrations(0, 1000)',
  "select ripresa_v1.find_tasks_by_key('nothing', null, null)",
  'select ripresa_v1.worker_health(3600000, 3600000, 100)',
  "select ripresa_v1.list_tasks(null, null, 'nothing', null, 1000)",
  // Item 11's filters (CLI slice 6): row checks within the budget, the running set capped.
  `select ripresa_v1.list_tasks(null, null, null, null, 1000, '{"error_type": "nothing"}')`,
  `select ripresa_v1.list_tasks(null, null, null, null, 1000, '{"worker": "00000000-0000-4000-8000-000000000999"}')`,
  `select ripresa_v1.list_tasks(null, null, null, null, 1000, '{"version": 9}')`,
  `select ripresa_v1.list_tasks(null, null, null, null, 1000, '{"parent": "00000000-0000-4000-8000-000000000999"}')`,
  `select ripresa_v1.list_tasks('b1', 'succeeded', null, null, 1000, '{"enqueued_after": "2000-01-01T00:00:00Z"}')`,
  `select ripresa_v1.list_tasks(null, 'ready', null, null, 1000, '{"enqueued_before": "2000-01-01T00:00:00Z"}')`,
  'select ripresa_v1.list_schedules(null, 1000)',
];

const RETURNED = `select coalesce(sum(pg_stat_get_xact_tuples_returned(c.oid)), 0)::bigint as n
                    from pg_class as c where c.relnamespace = 'ripresa'::regnamespace and c.relkind = 'i'`;

/**
 * The index entries `sql` returns from ripresa's indexes, nested statements included: the change
 * in the backend's counters across the call, in one transaction (they also hold what earlier
 * transactions read until the backend reports its statistics).
 */
async function entriesRead(s: pg.Client, sql: string): Promise<number> {
  await s.query('begin');
  try {
    const before = Number((await s.query<{ n: string }>(RETURNED)).rows[0]?.n);
    await s.query(sql);
    return Number((await s.query<{ n: string }>(RETURNED)).rows[0]?.n) - before;
  } finally {
    await s.query('rollback');
  }
}

/** Enqueues `n` tasks of `job` in `queue`, in batches the engine takes. */
async function enqueueMany(s: pg.Client, queue: string, n: number, options: Record<string, unknown> = {}): Promise<void> {
  for (let done = 0; done < n; done += 1000) {
    const items = Array.from({ length: Math.min(1000, n - done) }, () => ({ queue, task: 'job', payload: {}, options }));
    await s.query('select count(*) from ripresa_v1.enqueue_many($1::jsonb)', [JSON.stringify(items)]);
  }
}

/** Every page of a listing whose page answers { next, capped } and whose cursor goes back as $1. */
async function pages<T>(s: pg.Client, sql: string, cursor: (next: unknown) => unknown): Promise<Array<{ page: T & { next: unknown; capped: boolean }; read: number; by: Record<string, number> }>> {
  const out: Array<{ page: T & { next: unknown; capped: boolean }; read: number; by: Record<string, number> }> = [];
  let next: unknown = null;
  do {
    const arg = next === null ? null : cursor(next);
    const { total: read, by } = await indexReads(s, sql.replace('$1', arg === null ? 'null' : `'${String(arg).replaceAll("'", "''")}'`));
    const { rows } = await s.query<{ page: T & { next: unknown; capped: boolean } }>(`${sql} as page`, [arg]);
    const page = rows[0]?.page as T & { next: unknown; capped: boolean };
    out.push({ page, read, by });
    next = page.next;
    expect(out.length).toBeLessThan(50);
  } while (next !== null);
  return out;
}

test('task_counts counts each state to at least 1,111 when all nine are over the cap: the entry that tells a count it has more is on top of the budget (CLI review 2, N6)', { timeout: 120_000 }, async ({ db, invariants }) => {
  invariants.optOut('sets a queue\'s tasks waiting by UPDATE, without the open waits the engine would write behind them', ['I3']);
  const s = await db.session();
  await noAutovacuum(s);
  const n = 1_200;
  await s.query(`select ripresa_v1.register_worker($1, '{"queues": ["n6"], "capabilities": [{"task": "job", "version": 1}]}')`, [WORKER_ID]);
  // Running, ready and scheduled tasks, and cancelled ones, through the engine.
  await enqueueMany(s, 'n6', n);
  for (let running = 0; running < n;) {
    const { rows } = await s.query<{ n: string }>(`select count(*) as n from ripresa_v1.claim($1, 'n6', '[{"task": "job", "version": 1}]', 1000, 3600000)`, [WORKER_ID]);
    expect(Number(rows[0]?.n)).toBeGreaterThan(0);
    running += Number(rows[0]?.n);
  }
  await enqueueMany(s, 'n6', n);
  await enqueueMany(s, 'n6', n, { run_at: '2031-01-01T00:00:00Z' });
  await enqueueMany(s, 'n6c', n);
  await s.query("select count(ripresa_v1.cancel(t.id)) from ripresa.tasks as t where t.queue = 'n6c'");
  // Waiting, held, quarantined and failed ones, a queue of each, set from ready by UPDATE.
  for (const [queue, set] of [
    ['n6w', "state = 'waiting'"],
    ['n6h', "state = 'held'"],
    ['n6q', `state = 'quarantined', error = '{"type": "Undecodable", "message": "x"}'`],
    ['n6f', `state = 'failed', error = '{"type": "Boom", "message": "x"}', finished_at = now(), expire_at = now() + interval '7 days'`],
  ] as const) {
    await enqueueMany(s, queue, n);
    await s.query(`update ripresa.tasks set ${set} where queue = $1`, [queue]);
  }
  // Succeeded ones too, so the final tasks, which have moved to the finished tables (E17), are more
  // than their three shares.
  await enqueueMany(s, 'n6s', n);
  await s.query("update ripresa.tasks set state = 'succeeded', result = '{}', finished_at = now(), expire_at = now() + interval '7 days' where queue = 'n6s'");
  expect((await s.query<{ n: number }>("select count(*)::int as n from ripresa.cli_finished_rows")).rows[0]?.n).toBe(3 * n);
  const vacuumed = await vacuumTasks(s);
  await s.query('vacuum (analyze, index_cleanup on) ripresa.finished');
  const counts = (await s.query<{ state: string; count: number; capped: boolean }>('select * from ripresa_v1.task_counts(null, 10000)')).rows;
  // The review's numbers for the live states: running and quarantined to 1,111, the others to
  // 1,110 or more. The final states are counted in one pass over both places on their three shares
  // (L2-B2r): finished counts what the pass read, at least 3,330, failed and cancelled what of it
  // was theirs, so each is capped, but only their sum is bounded below.
  const live = counts.filter((c) => !['failed', 'cancelled', 'finished'].includes(c.state));
  expect(live.filter((c) => !c.capped || c.count < 1_110), JSON.stringify(counts)).toEqual([]);
  const of = (state: string) => counts.find((c) => c.state === state)!;
  expect({ finished: of('finished').capped, failed: of('failed').capped, cancelled: of('cancelled').capped }, JSON.stringify(counts)).toEqual({ finished: true, failed: true, cancelled: true });
  expect(of('finished').count, JSON.stringify(counts)).toBeGreaterThanOrEqual(3_330);
  expect(of('failed').count + of('cancelled').count).toBeLessThanOrEqual(of('finished').count);
  // failed and cancelled are counted within finished's entries.
  expect(counts.filter((c) => c.state !== 'failed' && c.state !== 'cancelled').reduce((sum, c) => sum + c.count, 0)).toBeLessThanOrEqual(BUDGET);
  expect(await entriesRead(s, 'select * from ripresa_v1.task_counts(null, 10000)'), vacuumed).toBeLessThanOrEqual(BUDGET + 9);
  // What a final count promises (contract, task_counts): exact when the joint pass isn't capped.
  // A queue's pass reads every queue's final rows, checking each row's queue, and here reaches
  // n6c's cancelled tasks, the oldest, within its shares: every one counted, nothing capped.
  const inC = Object.fromEntries((await s.query<{ state: string; count: number; capped: boolean }>("select * from ripresa_v1.task_counts('n6c', 10000)")).rows
    .map((c) => [c.state, `${c.count}${c.capped ? '+' : ''}`]));
  expect(inC, JSON.stringify(inC)).toMatchObject({ finished: String(n), cancelled: String(n), failed: '0' });
});

test('every read function reads at most its budget of index entries a call, at two backlog sizes', { timeout: 240_000 }, async ({ db }) => {
  const s = await db.session();
  await noAutovacuum(s);
  await s.query(`select ripresa_v1.register_worker($1, '{"queues": ["busy", "b1"], "capabilities": [{"task": "job", "version": 1}]}')`, [WORKER_ID]);
  const reads: Record<string, number[]> = {};
  // Each call's entries by index, so a call over its budget says which statement read them.
  const byIndex: Record<string, Array<Record<string, number>>> = {};
  let perQueue = 0;
  let laterPerQueue = 0;
  let running = 0;
  for (const [size, later, busy] of [[260, 10, 5_100], [520, 20, 10_200]] as const) {
    for (const q of NAMES) {
      await enqueueMany(s, q, size - perQueue);
      await enqueueMany(s, q, later - laterPerQueue, { run_at: '2031-01-01T00:00:00Z' });
    }
    perQueue = size;
    laterPerQueue = later;
    // The running set: claimed through the engine, with hour-long leases.
    await enqueueMany(s, 'busy', busy - running);
    while (running < busy) {
      const { rows } = await s.query<{ n: string }>(
        `select count(*) as n from ripresa_v1.claim($1, 'busy', '[{"task": "job", "version": 1}]', $2, 3600000)`, [WORKER_ID, Math.min(1000, busy - running)]);
      running += Number(rows[0]?.n);
      expect(Number(rows[0]?.n)).toBeGreaterThan(0);
    }
    const vacuumed = await vacuumTasks(s);
    for (const sql of CALLS) {
      const { total, by } = await indexReads(s, sql);
      (reads[sql] ??= []).push(total);
      (byIndex[sql] ??= []).push(by);
    }
    const over = Object.entries(reads).filter(([, n]) => n.some((x) => x > BUDGET + SLACK));
    expect(over, `index entries read a call, at ${size} tasks a queue: ${JSON.stringify(reads, null, 1)}; by index: ${JSON.stringify(Object.fromEntries(over.map(([sql]) => [sql, byIndex[sql]])))}; ${vacuumed}`).toEqual([]);

    // Paged where the budget stops a page: every queue and every routing key once, in order.
    const queuePages = await pages<{ queues: Array<{ queue: string; counts: Record<string, { count: number; capped: boolean }> }> }>(
      s, 'select ripresa_v1.list_queues($1, 100, 1000)', (next) => next);
    expect(queuePages.flatMap((p) => p.page.queues.map((q) => q.queue))).toEqual([...NAMES, 'busy'].sort());
    // The budget ends a page when the queues' counts need more than it: at the larger size.
    expect(queuePages.length > 1).toBe(size * QUEUES > BUDGET);
    for (const { page, read } of queuePages) {
      expect(read, JSON.stringify(page.next)).toBeLessThanOrEqual(BUDGET + SLACK);
      expect(page.capped).toBe(page.next !== null);
      // A queue the budget would have cut short goes to the next page: every count is exact here.
      for (const q of page.queues) if (q.queue !== 'busy') expect(q.counts.ready, q.queue).toEqual({ count: size, capped: false });
    }
    const versionPages = await pages<{ versions: Array<{ queue: string; ready: number; workers: number }> }>(
      s, 'select ripresa_v1.ready_versions(3600000, 1000, $1::jsonb)', (next) => JSON.stringify(next));
    expect(versionPages.flatMap((p) => p.page.versions.map((v) => v.queue))).toEqual([...NAMES].sort());
    for (const { page, read } of versionPages) {
      expect(read).toBeLessThanOrEqual(BUDGET + SLACK);
      for (const v of page.versions) expect(v).toMatchObject({ ready: size, workers: v.queue === 'b1' ? 1 : 0 });
    }
    // Counts share the budget: all states counted, ready to what the others left.
    const counts = (await s.query<{ state: string; count: number; capped: boolean }>('select * from ripresa_v1.task_counts(null, 10000)')).rows;
    expect(Object.fromEntries(counts.map((c) => [c.state, c.count + (c.capped ? '+' : '')]))).toMatchObject({
      held: '0', quarantined: '0', waiting: '0', failed: '0', cancelled: '0', finished: '0',
    });
    const workers = (await s.query<{ page: { workers: Array<{ running: number }>; running_capped: boolean } }>(
      'select ripresa_v1.list_workers(false, 30000, null, 1000) as page')).rows[0]?.page;
    expect({ capped: workers?.running_capped, running: (workers?.workers[0]?.running ?? 0) <= BUDGET }).toEqual({ capped: busy > BUDGET, running: true });
  }
  console.log(`index entries read a call, at 260 and 520 ready tasks a queue: ${JSON.stringify(reads)}`);
});

test("task_detail's patches (E11) count against its bound: a run with 1,000 patches and 1,001 checkpoints reads the first 20 names and the count, within 5,105 entries, by index", { timeout: 120_000 }, async ({ db }) => {
  const s = await db.session();
  await s.query(`select ripresa_v1.register_worker($1, '{"queues": ["pd"], "capabilities": [{"task": "job", "version": 1}]}')`, [WORKER_ID]);
  await enqueueMany(s, 'pd', 1);
  const { rows: [lease] } = await s.query<{ task_id: string }>(`select task_id from ripresa_v1.claim($1, 'pd', '[{"task": "job", "version": 1}]', 1, 3600000)`, [WORKER_ID]);
  const id = lease?.task_id as string;
  // The most a run can hold: patches at seqs -1 to -1,000 (850_patches.sql's CHECK), taken in the
  // order p1, p2, ..., and 1,001 checkpoints of its own.
  await s.query(`insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at)
                 select $1, -g, 'patch', 'p' || g, jsonb_build_object('seq', 0), 1, now() from generate_series(1, 1000) as g`, [id]);
  await s.query(`insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at)
                 select $1, g, 'step', 's' || g, '{"ok": 1}', 1, now() from generate_series(0, 1000) as g`, [id]);
  await s.query('analyze ripresa.checkpoints');
  const sql = `select ripresa_v1.task_detail('${id}')`;
  const detail = (await s.query<{ d: { patches: unknown; checkpoints: unknown } }>(`${sql} as d`)).rows[0]?.d;
  expect(detail?.patches).toEqual({ names: Array.from({ length: 20 }, (_, i) => `p${i + 1}`), count: 1000 });
  expect(detail?.checkpoints).toEqual({ count: 1000, capped: true });
  const patches = await entriesRead(s, `select ripresa.cli_detail_patches('${id}')`);
  const whole = await entriesRead(s, sql);
  console.log(`task_detail: ${whole} index entries, its patches ${patches}`);
  expect(patches).toBeLessThanOrEqual(1_020);
  expect(whole).toBeLessThanOrEqual(5_105);
  expect(planProblems(await statementPlans(s, sql), 1_001)).toEqual([]);
});

test('find_tasks_by_key charges every lookup to the budget, the task\'s too: 5,001 queues that each reserve the key for a live task take two pages within the budget, with stale and then fresh statistics, and list every task once (CLI Astra review 3, S10)', { timeout: 240_000 }, async ({ db }) => {
  const s = await db.session();
  const n = 5_001;
  const key = 'invoice-2026-shared';
  // Statistics taken when the first 1,000 queues existed, kept stale (autovacuum off for the
  // tables): every later queue's name is past the histogram's last bound, so a plan made for the
  // name in hand has the planner read the index's actual end (get_actual_variable_range), entries
  // the call's charge doesn't count. With statistics taken while the tables were empty, autovacuum's
  // analyze came at a moment of its own: at 8e700f5a merged with ws/tick-jobs round 4 the stale page
  // read 10,005 or 10,006 entries on PostgreSQL 15 and 18, queues_pkey 3,339 or 3,340 of them, and
  // here every version reads more than its budget unless each statement keeps one generic plan.
  for (const table of ['queues', 'idempotency_keys', 'tasks']) await s.query(`alter table ripresa.${table} set (autovacuum_enabled = false)`);
  for (let done = 0; done < n; done += 1000) {
    const items = Array.from({ length: Math.min(1000, n - done) }, (_, i) => ({ queue: `k${String(done + i).padStart(5, '0')}`, task: 'job', payload: {}, options: { idempotency_key: key } }));
    await s.query('select count(*) from ripresa_v1.enqueue_many($1::jsonb)', [JSON.stringify(items)]);
    if (done === 0) await s.query('analyze ripresa.queues, ripresa.idempotency_keys, ripresa.tasks');
  }
  const queues = Array.from({ length: n }, (_, i) => `k${String(i).padStart(5, '0')}`);
  for (const stats of ['stale', 'fresh'] as const) {
    if (stats === 'fresh') await s.query('vacuum analyze ripresa.queues, ripresa.idempotency_keys, ripresa.tasks');
    const walk = await pages<{ tasks: Array<{ queue: string; task: { state: string } | null }>; probed: number }>(
      s, `select ripresa_v1.find_tasks_by_key('${key}', null, $1)`, (next) => next);
    // 3,333 queues, reservations and tasks and the entry that tells more remain, then 1,668 of each.
    // At e1099db one page read 15,001 entries: 5,001 queues, 5,000 reservations and 5,000 tasks.
    const read = walk.map((p) => p.read);
    expect({ stats, pages: walk.length, probed: walk.map((p) => p.page.probed), over: read.filter((r) => r > BUDGET + 1) }, JSON.stringify(walk.map((p) => p.by))).toEqual({
      stats, pages: 2, probed: [3_333, n - 3_333], over: [],
    });
    expect(walk.flatMap((p) => p.page.tasks.map((t) => t.queue))).toEqual(queues);
    expect(walk.every((p) => p.page.tasks.every((t) => t.task?.state === 'ready'))).toBe(true);
    console.log(`find_tasks_by_key, ${stats} statistics: index entries read a page ${JSON.stringify(read)}, by index ${JSON.stringify(walk.map((p) => p.by))}`);
  }
});

// CLI Astra review 3, S12. schema_migrations calls ripresa.schema_version(), whose backward scan of
// migrations_pkey passed every migration registered but not applied: with 12,000 of them one call
// read 13,002 index entries, its nested plan removing 12,000 rows by filter, stale or fresh.
// Decided: E17's machinery round 7 keeps the version in one exact record (1c25e61,
// ripresa.migration_applied). The test skipped until round 7 reached main (fb06773); now the record
// must be there, so its absence fails the test instead of skipping it.
test('schema_migrations reads its page and one record however many migrations are registered: 12,000 registered but not applied above applied version 1, three pages each reading its page by index and a few entries more, with stale and then fresh statistics (CLI Astra review 3, S12)', { timeout: 120_000 }, async ({ db }) => {
  const s = await db.session();
  expect((await s.query<{ ok: boolean }>("select to_regclass('ripresa.migration_applied') is not null as ok")).rows).toEqual([{ ok: true }]);
  const PAGE = 1_000;
  // Statistics from when version 1 alone was there, kept stale: autovacuum off for the table.
  await s.query('alter table ripresa.migrations set (autovacuum_enabled = false)');
  await s.query('analyze ripresa.migrations');
  await s.query(`insert into ripresa.migrations (version, name, checksum, steps, recorded_by, registered_at)
                 select v, 'registered ' || v, encode(sha256(v::text::bytea), 'hex'), 1, 'load', '2030-01-01T00:00:00Z' from generate_series(2, 12001) as v`);
  // Index entries and rows read by sequential scans, from Ripresa's indexes and tables, across one call.
  const counts = `select coalesce(sum(pg_stat_get_xact_tuples_returned(c.oid)) filter (where c.relkind = 'i'), 0)::int as entries,
                         coalesce(sum(pg_stat_get_xact_tuples_returned(c.oid)) filter (where c.relkind = 'r'), 0)::int as scanned
                    from pg_class as c where c.relnamespace = 'ripresa'::regnamespace and c.relkind in ('i', 'r')`;
  const cost = async (sql: string): Promise<{ entries: number; scanned: number }> => {
    await s.query('begin');
    try {
      const before = (await s.query<{ entries: number; scanned: number }>(counts)).rows[0];
      await s.query(sql);
      const after = (await s.query<{ entries: number; scanned: number }>(counts)).rows[0];
      return { entries: (after?.entries ?? 0) - (before?.entries ?? 0), scanned: (after?.scanned ?? 0) - (before?.scanned ?? 0) };
    } finally {
      await s.query('rollback');
    }
  };
  const seen: unknown[] = [];
  for (const stats of ['stale', 'fresh'] as const) {
    if (stats === 'fresh') await s.query('vacuum analyze ripresa.migrations');
    for (const after of [0, 6_000, 11_500]) {
      const sql = `select ripresa_v1.schema_migrations(${after}, ${PAGE})`;
      const read = await cost(sql);
      const page = (await s.query<{ page: { schema_version: number; migrations: Array<{ version: number }>; next: number | null } }>(`${sql} as page`)).rows[0]?.page;
      seen.push({
        stats, after, version: page?.schema_version, first: page?.migrations[0]?.version, rows: page?.migrations.length, next: page?.next,
        // Its page and the entry that tells more remain, and the version's record.
        read: read.entries <= PAGE + 1 + 3 && read.scanned <= 3 ? 'its page and a few' : read,
        problems: planProblems(await statementPlans(s, sql), PAGE + 1),
      });
    }
  }
  const want = (stats: string) => [
    { stats, after: 0, version: 1, first: 1, rows: PAGE, next: 1_000, read: 'its page and a few', problems: [] },
    { stats, after: 6_000, version: 1, first: 6_001, rows: PAGE, next: 7_000, read: 'its page and a few', problems: [] },
    { stats, after: 11_500, version: 1, first: 11_501, rows: 501, next: null, read: 'its page and a few', problems: [] },
  ];
  expect(seen).toEqual([...want('stale'), ...want('fresh')]);
});
/**
 * The index entries `sql` returns, as entriesRead counts them, in all and by index (those it
 * read any from), and the heap tuples its index scans fetched, by table, so a call over its
 * budget says which statement read the entries its charge doesn't count.
 */
async function indexReads(s: pg.Client, sql: string): Promise<{ total: number; by: Record<string, number> }> {
  const each = `select c.relname as name, pg_stat_get_xact_tuples_returned(c.oid)::bigint as n, pg_stat_get_xact_tuples_fetched(c.oid)::bigint as f
                  from pg_class as c where c.relnamespace = 'ripresa'::regnamespace and c.relkind = 'i'`;
  await s.query('begin');
  try {
    const before = new Map((await s.query<{ name: string; n: string; f: string }>(each)).rows.map((r) => [r.name, r]));
    await s.query(sql);
    const by: Record<string, number> = {};
    let total = 0;
    for (const r of (await s.query<{ name: string; n: string; f: string }>(each)).rows) {
      const b = before.get(r.name);
      const n = Number(r.n) - Number(b?.n ?? 0);
      const f = Number(r.f) - Number(b?.f ?? 0);
      total += n;
      if (n !== 0) by[r.name] = n;
      if (f !== n) by[`${r.name} (rows fetched)`] = f;
    }
    return { total, by };
  } finally {
    await s.query('rollback');
  }
}
