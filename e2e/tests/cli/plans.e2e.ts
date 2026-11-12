// Plan guards for the CLI's and UI's read functions (930-940), as the hot path's tests guard its
// statements (claims/helpers.ts, planProblems): every statement each function runs, nested ones
// included, reaches the tables that grow with the workload by index (no sequential scan, no full
// index scan that no LIMIT bounds, no sort over a table) and reads a bounded number of rows: at
// most a page's scan bound (10,000 entries) or a count's cap (10,001). Each listing is checked on
// its first page and on a page after a cursor, filtered every way it can be, over a backlog in
// every state. RIPRESA_E2E_HEAVY=1 runs it over a 1M-row history, where a plan that grew with the
// data would read more than the bound.

import { readdirSync, readFileSync } from 'node:fs';
import { join } from 'node:path';

import { SQL_DIR } from '../../fixtures/db.ts';
import { expect, test } from '../../fixtures/index.ts';
import { growBacklog, HEAVY, lit, planProblems, statementPlans, T0 } from '../claims/helpers.ts';
import { claim, enqueue, WORKER_ID } from './helpers.ts';

const BOUND = 10_001;
const HISTORY = HEAVY ? 1_000_000 : 10_000;

test('every read function reaches growing tables by index and reads a bounded number of rows', async ({ db, invariants }) => {
  invariants.optOut('grows its backlog with generate_series inserts and sets states by UPDATE, without the attempts, waits and leases the engine would write behind them', ['I3', 'I5', 'S']);
  const s = await db.session();
  await s.query("select ripresa_v1.put_queue('q1', '{}'), ripresa_v1.put_queue('q2', '{}')");
  const runAt = (offset: string) => `${lit(T0)}::timestamptz ${offset} + g * interval '1 ms'`;
  // The history is grown ready and finished by its final transition below, so it moves to the
  // finished tables (E17, P1): the reads are checked over both places.
  await growBacklog(s, { queue: 'q1', series: 1, state: 'ready', version: 1, runAt: runAt("- interval '2 days'") }, 0, HISTORY);
  await growBacklog(s, { queue: 'q1', series: 2, state: 'ready', version: 1, runAt: runAt("- interval '1 day'"), task: 'a' }, 0, 2_000);
  await growBacklog(s, { queue: 'q1', series: 3, state: 'ready', version: 2, runAt: runAt("- interval '1 day'"), task: 'b' }, 0, 2_000);
  await growBacklog(s, { queue: 'q2', series: 4, state: 'scheduled', version: 1, runAt: runAt("+ interval '1 day'") }, 0, 2_000);
  await growBacklog(s, { queue: 'q2', series: 5, state: 'waiting', version: 1, runAt: runAt("- interval '1 day'") }, 0, 2_000);
  // Some of the history failed or was cancelled, the rest succeeded; some sits in quarantine.
  await s.query('select ripresa.history_ensure_buckets(ripresa.now())');
  const history = `select id from ripresa.tasks where queue = 'q1' and task = 'job' and state = 'ready'`;
  const final = `finished_at = ripresa.now(), expire_at = ripresa.now() + interval '7 days'`;
  await s.query(`update ripresa.tasks set state = 'failed', error = '{"type": "Boom", "message": "x"}', ${final}
                  where id in (${history} order by id limit 300)`);
  await s.query(`update ripresa.tasks set state = 'cancelled', ${final} where id in (${history} order by id desc limit 300)`);
  await s.query(`update ripresa.tasks set state = 'succeeded', result = '{}', ${final} where id in (${history})`);
  expect((await s.query<{ n: number }>("select count(*)::int as n from ripresa.cli_finished_rows where queue = 'q1'")).rows[0]?.n).toBe(HISTORY);
  await s.query(`update ripresa.tasks set state = 'quarantined', finished_at = null, result = null
                  where id in (select id from ripresa.tasks where queue = 'q2' and state = 'waiting' order by id limit 200)`);
  await db.query(`select ripresa_v1.register_worker($1, '{"queues": ["q1"], "capabilities": [{"task": "a", "version": 1}]}')`, [WORKER_ID]);
  await enqueue(db, 'q1', 'a', 3);
  await claim(db, 'q1', 'a', 3);
  await s.query("select * from ripresa_v1.put_schedule('nightly', '{\"cron\": \"0 3 * * *\", \"queue\": \"q1\", \"task\": \"a\"}')");
  await s.query('analyze ripresa.tasks, ripresa.finished, ripresa.finished_overflow, ripresa.workers, ripresa.queues');
  const [some] = (await s.query<{ id: string }>("select id from ripresa.cli_finished_rows where state = 'failed' limit 1")).rows;

  // Each listing, filtered every way, on its first page and after the cursor that page returned.
  const filters: Array<[string | null, string | null, string | null]> = [
    [null, null, null], ['q1', null, null], [null, null, 'a'],
    [null, 'ready', null], ['q1', 'ready', null], ['q1', 'ready', 'b'], [null, 'ready', 'b'],
    [null, 'running', null], ['q1', 'running', null],
    [null, 'succeeded', null], ['q1', 'succeeded', null], ['q1', 'succeeded', 'job'],
    [null, 'failed', null], ['q1', 'failed', null], [null, 'cancelled', null],
    [null, 'scheduled', null], ['q2', 'scheduled', null], ['q2', 'waiting', 'job'], [null, 'quarantined', null], [null, 'held', null],
  ];
  const calls: string[] = [];
  for (const [queue, state, task] of filters) {
    const first = `select ripresa_v1.list_tasks(${lit(queue)}, ${lit(state)}, ${lit(task)}, null, 20)`;
    calls.push(first);
    const page = (await s.query<{ page: { next: unknown } }>(`${first} as page`)).rows[0]?.page;
    if (page?.next) calls.push(`select ripresa_v1.list_tasks(${lit(queue)}, ${lit(state)}, ${lit(task)}, ${lit(JSON.stringify(page.next))}::jsonb, 20)`);
  }
  // Item 11's filters (CLI slice 6), each on its first page and after its cursor: the parent's
  // children and the id range by index, the worker within the running set, the version on
  // tasks_ready's prefix with a queue and a task, enqueued_after bounding finished_at with a queue.
  const since = '2000-01-01T00:00:00Z';
  const filtered: Array<[string | null, string | null, string | null, Record<string, unknown>]> = [
    [null, null, null, { parent: some?.id }], [null, 'running', null, { worker: WORKER_ID }], [null, null, null, { worker: WORKER_ID }],
    [null, 'failed', null, { error_type: 'Boom' }], ['q1', 'ready', 'b', { version: 2 }], [null, null, null, { version: 2 }],
    [null, null, null, { enqueued_after: since, enqueued_before: '2100-01-01T00:00:00Z' }], ['q1', 'succeeded', null, { enqueued_after: since }],
    ['q2', 'scheduled', null, { enqueued_after: since }], [null, 'running', null, { enqueued_after: since }],
  ];
  for (const [queue, state, task, filters] of filtered) {
    const args = `${lit(queue)}, ${lit(state)}, ${lit(task)}`;
    const first = `select ripresa_v1.list_tasks(${args}, null, 20, ${lit(JSON.stringify(filters))}::jsonb)`;
    calls.push(first);
    const page = (await s.query<{ page: { next: unknown } }>(`${first} as page`)).rows[0]?.page;
    if (page?.next) calls.push(`select ripresa_v1.list_tasks(${args}, ${lit(JSON.stringify(page.next))}::jsonb, 20, ${lit(JSON.stringify(filters))}::jsonb)`);
  }
  calls.push(
    'select * from ripresa_v1.task_counts(null, 10000)',
    "select * from ripresa_v1.task_counts('q1', 1000)",
    'select ripresa_v1.list_queues(null, 50, 1000)',
    "select ripresa_v1.list_queues('q1', 50, 1000)",
    "select * from ripresa_v1.queue('q1')",
    'select ripresa_v1.list_workers(false, 30000, null, 50)',
    'select ripresa_v1.list_workers(true, 30000, null, 1)',
    `select ripresa_v1.list_workers(false, 30000, '{"all": false, "key": ["2030-01-01T00:00:00.000000Z", "${WORKER_ID}"]}', 50)`,
    `select ripresa_v1.list_workers(true, 30000, '{"all": true, "key": ["00000000-0000-0000-0000-000000000000"]}', 50)`,
    'select ripresa_v1.list_schedules(null, 50)',
    "select ripresa_v1.list_schedules('a', 50)",
    'select ripresa_v1.ready_versions(30000, 100)',
    `select ripresa_v1.ready_versions(30000, 1, '{"key": ["q1", "a", 1]}')`,
    'select * from ripresa_v1.maintenance_lag()',
    'select ripresa_v1.schema_migrations(0, 100)',
    "select ripresa_v1.find_tasks_by_key('k', null, null)",
    "select ripresa_v1.find_tasks_by_key('k', 'q1', null)",
    "select ripresa_v1.find_tasks_by_key('k', null, 'q1')",
    'select ripresa_v1.worker_health(30000, 3600000, 20)',
    `select ripresa_v1.task_detail(${lit(some?.id ?? null)})`,
  );
  const problems: string[] = [];
  for (const sql of calls) {
    const plans = await statementPlans(s, sql);
    expect(plans.length, sql).toBeGreaterThan(0);
    problems.push(...planProblems(plans, BOUND).map((p) => `${sql}: ${p}`));
  }
  expect(problems).toEqual([]);
});

/**
 * Every function sql/ripresa's files 930 to 949 (the operator reads) define, as "schema.name",
 * read from the files themselves, so a function added there is checked without naming it here.
 */
function readFunctions(): string[] {
  const names = new Set<string>();
  for (const file of readdirSync(SQL_DIR).filter((f) => /^9[34]\d_.*\.sql$/.test(f)).sort()) {
    for (const m of readFileSync(join(SQL_DIR, file), 'utf8').matchAll(/^\s*create\s+(?:or\s+replace\s+)?function\s+(\w+)\.(\w+)\s*\(/gim)) names.add(`${m[1]}.${m[2]}`.toLowerCase());
  }
  return [...names].sort();
}

/** The relations a function's body reads, of `relations` (schema-qualified, or after from or join). */
function relationsRead(src: string, relations: ReadonlySet<string>): string[] {
  const named = [...src.matchAll(/\b(?:ripresa|pg_catalog)\.(\w+)|\b(?:from|join)\s+(?:\w+\.)?(\w+)/gi)].map((m) => (m[1] ?? m[2] ?? '').toLowerCase());
  return [...new Set(named.filter((n) => relations.has(n)))].sort();
}

test('the one rule\'s settings: every read function sets them but role_map, which reads only the role map and the catalogs (CLI review 2, N5), and every internal function of the reads that reads a table sets the planner\'s (CLI Astra review 6, S1)', async ({ db }) => {
  // Derived, not listed (S1): the hand-made list missed ripresa.cli_counts and would miss any read added later.
  const defined = readFunctions();
  expect(defined).toEqual(expect.arrayContaining(['ripresa.cli_counts', 'ripresa_v1.list_tasks', 'ripresa_v1.role_map']));
  const rows = await db.query<{ name: string; definer: boolean; config: string[]; src: string }>(
    `select n.nspname || '.' || p.proname as name, p.prosecdef as definer, coalesce(p.proconfig, '{}') as config, p.prosrc as src
       from pg_proc as p join pg_namespace as n on n.oid = p.pronamespace
      where n.nspname || '.' || p.proname = any ($1) order by 1`, [defined]);
  expect([...new Set(rows.map((r) => r.name))], 'every function the files define is installed').toEqual(defined);
  const relations = new Set((await db.query<{ name: string }>(
    `select c.relname as name from pg_class as c where c.relnamespace in ('ripresa'::regnamespace, 'pg_catalog'::regnamespace) and c.relkind in ('r', 'p', 'v', 'm', 'f')`)).map((r) => r.name));
  const searchPath = 'search_path=pg_catalog, ripresa, pg_temp';
  // One generic plan a statement too (CLI slice 8, item 1): no plan reads an index's end for the values in hand.
  const planner = ['jit=off', 'enable_seqscan=off', 'enable_bitmapscan=off', 'enable_sort=off', 'enable_incremental_sort=off', 'plan_cache_mode=force_generic_plan'];
  const rule = [searchPath, ...planner].sort();
  // A public read runs as its definer under the whole rule; an internal function that reads a table
  // repeats the planner's settings, since a cached plan doesn't see who calls (930_reads_tasks.sql,
  // cli_counts); one that reads none (a cursor's check, a JSON item from a row in hand) needs none.
  const expected = (r: { name: string; src: string }): { definer: boolean; config: string[] } | { reads: string[]; config: string[] } => {
    if (r.name === 'ripresa_v1.role_map') return { definer: true, config: [searchPath] };
    if (r.name.startsWith('ripresa_v1.')) return { definer: true, config: rule };
    const reads = relationsRead(r.src, relations);
    return { reads, config: reads.length > 0 ? [...planner].sort() : [] };
  };
  const actual = (r: { name: string; definer: boolean; config: string[]; src: string }): object => ({
    // Less E17's marker reset (070_history.sql, history_reset_entries: SET ripresa.moving TO '' on
    // every public entry, where the installer may set it), which isn't the rule's.
    ...(r.name.startsWith('ripresa_v1.') ? { definer: r.definer } : { reads: relationsRead(r.src, relations) }), config: r.config.filter((c) => c !== 'ripresa.moving=').sort(),
  });
  const wrong = rows.filter((r) => JSON.stringify(actual(r)) !== JSON.stringify(expected(r))).map((r) => ({ name: r.name, has: actual(r), wants: expected(r) }));
  expect(wrong).toEqual([]);
});
