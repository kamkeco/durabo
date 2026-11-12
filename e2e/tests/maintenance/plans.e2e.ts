// E05's plan guard over tick's own jobs (contract section 8; design rule 4): every statement that
// running, deadlines, promote and retention run in a real tick reaches its rows by id or from an
// index head, never the whole of a table that grows with the workload. Asserted on the nested plans
// of a tick (auto_explain with analyze), under the planner settings tick sets itself, with the hot
// path's planProblems (claims/helpers.ts): no sequential scan, no full index scan that no LIMIT
// bounds, no sort over a growing table and no scan node reading more than 1,000 rows. The tables
// are grown first: 10,000 ready tasks, 10,000 finished ones with an attempt and a checkpoint each,
// 300 running tasks with live leases, and deadlines, scheduled tasks and reservations not yet due.

import type pg from 'pg';

import { expect, test } from '../../fixtures/index.ts';
import type { TestDb } from '../../fixtures/index.ts';
import { growBacklog, lit, type PlanNode, planProblems, rolledBack, type StatementPlan, statementPlans, T0, WORKER } from '../claims/helpers.ts';

const TICK = 'select * from ripresa_v1.tick(null, 60000)';
const AT = `${lit(T0)}::timestamptz`;

type Report = Record<string, Record<string, number>>;

/** SQL for the id of row g (an SQL expression) of a series. */
const id = (series: number, g: string) =>
  `('00000000-0000-7000-${series.toString(16).padStart(4, '0')}-' || lpad(to_hex(${g}), 12, '0'))::uuid`;

/** The ids of rows from to to of a series, as an SQL array. */
const ids = (series: number, from: number, to: number) => `array(select ${id(series, 'g')} from generate_series(${from}, ${to}) as g)`;

/** Rows 1 to n of a series, each column an SQL expression of g over the defaults: ready tasks in q. */
async function tasks(s: pg.Client, series: number, n: number, columns: Record<string, string> = {}): Promise<void> {
  const all: Record<string, string> = {
    id: id(series, 'g'),
    queue: "'q'",
    task: "'job'",
    state: "'ready'",
    run_at: `${AT} - interval '1 hour'`,
    payload: "'{}'",
    max_attempts: '1',
    retry: `'{"kind": "none"}'`,
    enqueued_at: `${AT} - interval '1 hour'`,
    root_id: id(series, 'g'),
    ...columns,
  };
  if (!/^'(succeeded|failed|cancelled)'$/.test(all.state ?? '')) {
    await s.query(`insert into ripresa.tasks (${Object.keys(all).join(', ')})
                   select ${Object.values(all).join(', ')} from generate_series(1, ${n}) as g`);
    return;
  }
  // A finished task is in the finished tables (E17, L2): here the overflow table, where a final
  // transition puts it when no bucket is open for its expire_at, with its row-delete cursor entry.
  await s.query(`with f as (
                   insert into ripresa.finished_overflow (${Object.keys(all).join(', ')}, bucket_at, row_delete)
                   select ${Object.values(all).join(', ')}, ${all.expire_at ?? AT}, true from generate_series(1, ${n}) as g
                   returning id, expire_at)
                 insert into ripresa.retention_due (expire_at, task_id) select f.expire_at, f.id from f`);
}

/** The row-delete cursor's retention deferrals (E17, 430): rows from to to of a series, due at `at` (SQL). */
async function deferRetention(s: pg.Client, series: number, from: number, to: number, at: string): Promise<void> {
  await s.query(`insert into ripresa.retention_deferred (task_id, recheck_at)
                 select ${id(series, 'g')}, ${at} from generate_series(${from}, ${to}) as g`);
}

/** Running tasks' columns, claimed ten minutes ago. */
const RUNNING = {
  state: "'running'",
  epoch: '1',
  worker_id: lit(WORKER),
  lease_token: 'md5(g::text)::uuid',
  started_at: `${AT} - interval '10 minutes'`,
};

/** The open attempt of rows from to to of a series of running tasks. */
async function attempts(s: pg.Client, series: number, from: number, to: number): Promise<void> {
  await s.query(`insert into ripresa.attempts (task_id, epoch, worker_id, started_at)
                 select ${id(series, 'g')}, 1, ${lit(WORKER)}, ${AT} - interval '10 minutes' from generate_series(${from}, ${to}) as g`);
}

/** Leases of rows from to to of a series, running out at `expires` (SQL). */
async function leases(s: pg.Client, series: number, from: number, to: number, expires: string): Promise<void> {
  await s.query(`insert into ripresa.leases (task_id, expires_at)
                 select ${id(series, 'g')}, ${expires} from generate_series(${from}, ${to}) as g`);
}

/** Deferrals of job `job`: rows from to to of a series, due again at `until` (SQL). */
async function defer(s: pg.Client, job: number, series: number, from: number, to: number, until: string): Promise<void> {
  await s.query(`insert into ripresa.tick_deferrals (job, task_id, reason, until)
                 select ${job}, ${id(series, 'g')}, 'locked', ${until} from generate_series(${from}, ${to}) as g`);
}

/** The tables every job reads, grown, with nothing due. */
async function growBase(s: pg.Client): Promise<void> {
  await s.query("select ripresa_v1.put_queue('q', '{}')");
  await growBacklog(s, { queue: 'q', series: 1, state: 'ready', version: 1, runAt: `${AT} - interval '1 hour'` }, 0, 10_000);
  await growBacklog(s, { queue: 'q', series: 2, state: 'succeeded', version: 1, runAt: `${AT} - interval '2 hours'` }, 0, 10_000);
  await s.query(`insert into ripresa.attempts (task_id, epoch, worker_id, started_at, ended_at, outcome)
                 select ${id(2, 'g')}, 1, ${lit(WORKER)}, ${AT} - interval '2 hours', ${AT} - interval '1 hour', 'succeeded'
                 from generate_series(1, 10000) as g`);
  await s.query(`insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at)
                 select ${id(2, 'g')}, 0, 'step', 's', '1', 1, ${AT} - interval '2 hours' from generate_series(1, 10000) as g`);
  await tasks(s, 3, 300, RUNNING);
  await attempts(s, 3, 1, 300);
  await leases(s, 3, 1, 300, `${AT} + interval '1 hour'`);
  await tasks(s, 10, 2000, { start_deadline_at: `${AT} + interval '1 day'` });
  await tasks(s, 11, 2000, { state: "'scheduled'", run_at: `${AT} + interval '1 day'` });
  await s.query(`insert into ripresa.idempotency_keys (queue, key, task_id, created_at, expires_at)
                 select 'q', 'later-' || g, ${id(12, 'g')}, ${AT} - interval '1 day', ${AT} + interval '1 day'
                 from generate_series(1, 1000) as g`);
  // Every job has 1,500 rows set aside for an hour, so a statement that reads all of a job's
  // deferrals reads more rows than the guard allows; retention's are the row-delete cursor's (E17).
  for (const job of [1, 2, 3]) await defer(s, job, 1, 1, 1500, `${AT} + interval '1 hour'`);
  await deferRetention(s, 1, 1, 1500, `${AT} + interval '1 hour'`);
  // A retention fence settled at the test's now (E17, 430: the publication and the seal's barrier
  // are layout/cursor.e2e.ts's), so the cursor reaches every finished task already due.
  await s.query(`update ripresa.retention_cursor set published_fence = ${AT}, settled_fence = ${AT}`);
}

/** Autovacuum off on every table of the engine, so their statistics stay as the test took them. */
async function freezeStatistics(s: pg.Client): Promise<void> {
  const { rows } = await s.query<{ t: string }>(
    "select format('%I.%I', n.nspname, c.relname) as t from pg_class c join pg_namespace n on n.oid = c.relnamespace where n.nspname = 'ripresa' and c.relkind = 'r'",
  );
  for (const { t } of rows) await s.query(`alter table ${t} set (autovacuum_enabled = off)`);
}

/**
 * The indexes through which `relation` was searched by `key`, each marked "(filter)" where the key
 * was only a filter on what the index condition read: a probe by key reads its one key from an
 * index led by it (rule g), never tick_deferrals' range of a job, a partial index of tasks, or
 * wait_results_child, led by another column. An index condition on a later key column isn't
 * counted as rows removed, and a range doesn't read more than 1,000 rows on every install, so
 * planProblems can't see either.
 */
function keyProbes(plans: StatementPlan[], relation: string, key: string): string[] {
  const named = new RegExp(`(^|[^a-z_.])${key} = `);
  const found = new Set<string>();
  const visit = (n: PlanNode): void => {
    if (n['Relation Name'] === relation) {
      const index = String(n['Index Name'] ?? n['Node Type']);
      if (named.test(String(n['Index Cond'] ?? ''))) found.add(index);
      else if (named.test(String(n['Filter'] ?? ''))) found.add(`${index} (filter)`);
    }
    for (const child of n.Plans ?? []) visit(child);
  };
  // PostgreSQL's own foreign-key checks, which it plans itself, are left out.
  for (const p of plans) if (!p.query.startsWith('SELECT 1 FROM ONLY ')) visit(p.plan);
  return [...found].sort();
}

/** Rows read and buffers touched by the scans of each of `relations`, over all of `plans`. */
function scanCosts(plans: StatementPlan[], relations: string[]): Record<string, { rows: number; buffers: number }> {
  const costs = Object.fromEntries(relations.map((r) => [r, { rows: 0, buffers: 0 }]));
  const visit = (n: PlanNode): void => {
    const c = costs[String(n['Relation Name'])];
    if (c !== undefined) {
      c.rows += Number(n['Actual Loops'] ?? 1) * (Number(n['Actual Rows'] ?? 0) + Number(n['Rows Removed by Filter'] ?? 0));
      c.buffers += Number(n['Shared Hit Blocks'] ?? 0) + Number(n['Shared Read Blocks'] ?? 0);
    }
    for (const child of n.Plans ?? []) visit(child);
  };
  for (const p of plans) visit(p.plan);
  return costs;
}

/** What each job reports when it did its work. */
const DID: Record<string, string> = {
  running: 'processed',
  promote: 'promoted',
  deadlines: 'failed',
  waits: 'resolved',
  cascade: 'cancelled',
  retention: 'deleted',
  schedules: 'fired',
};

/**
 * Due work for every job of a tick, beside growBase's tables, with 1,500 deferrals of E06's jobs too:
 * running tasks whose lease ran out, tasks past their start deadline, due scheduled tasks, waits past
 * their deadline among 2,000 that aren't, a finished parent whose children the cascade cancels,
 * queued cancellations and abandoned children, finished tasks past their expire_at with history
 * and keys, reservations run out, 5 due schedules among 1,000 (995 of the others parked until later),
 * and deferred rows due again for every job's batch of them.
 */
async function growDue(s: pg.Client): Promise<void> {
  await tasks(s, 4, 20, { ...RUNNING, max_attempts: '3', retry: `'{"kind": "fixed", "delay_ms": 1000}'` });
  await attempts(s, 4, 1, 20);
  await leases(s, 4, 1, 20, `${AT} - interval '1 second'`);
  await tasks(s, 6, 20, { start_deadline_at: `${AT} - interval '1 second'` });
  await tasks(s, 7, 50, { state: "'scheduled'", run_at: `${AT} - interval '1 minute'` });
  // Waits: 50 due, 2,000 due tomorrow.
  await tasks(s, 15, 2050, { state: "'waiting'", epoch: '1' });
  await s.query(`insert into ripresa.waits (task_id, seq, kind, name, epoch, topic, deadline_at, created_at)
                 select ${id(15, 'g')}, 0, 'receive', 'r', 1, 't',
                        case when g <= 50 then ${AT} - interval '1 second' else ${AT} + interval '1 day' end, ${AT} - interval '1 hour'
                 from generate_series(1, 2050) as g`);
  // The cascade: a finished parent with 30 children, 20 queued cancellations, 10 abandoned rows.
  await tasks(s, 17, 1, { state: "'succeeded'", epoch: '1', finished_at: `${AT} - interval '1 minute'`, expire_at: `${AT} + interval '7 days'`, result: "'{}'", cascade_pending: 'true' });
  // A finished parent with its cascade pending has its side row (E17, 070: final_parents).
  await s.query(`insert into ripresa.final_parents (task_id, finished_at) values (${id(17, '1')}, ${AT} - interval '1 minute')`);
  await tasks(s, 18, 30, { parent_id: id(17, '1'), root_id: id(17, '1') });
  await tasks(s, 19, 20);
  await s.query(`insert into ripresa.cancel_queue (task_id, reason, owner_id, queued_at)
                 select ${id(19, 'g')}, 'abandoned', ${id(17, '1')}, ${AT} - interval '1 minute' from generate_series(1, 20) as g`);
  await tasks(s, 20, 10, { state: "'succeeded'", epoch: '1', finished_at: `${AT} - interval '1 minute'`, expire_at: `${AT} + interval '7 days'`, result: "'{}'" });
  await tasks(s, 21, 10);
  await s.query(`insert into ripresa.abandoned (id, owner_id, children, queued_at)
                 select ${id(22, 'g')}, ${id(20, 'g')}, array[${id(21, 'g')}], ${AT} - interval '1 minute' from generate_series(1, 10) as g`);
  // Retention: 50 finished tasks past their expire_at, two attempts and two checkpoints each, 25
  // with a key; 20 reservations of tasks gone, run out.
  await tasks(s, 8, 50, {
    state: "'succeeded'",
    epoch: '2',
    finished_at: `${AT} - interval '8 days'`,
    expire_at: `${AT} - interval '1 day'`,
    result: "'{}'",
    idempotency_key: "case when g <= 25 then 'key-' || g end",
  });
  await s.query(`insert into ripresa.attempts (task_id, epoch, worker_id, started_at, ended_at, outcome)
                 select ${id(8, 'g')}, e, ${lit(WORKER)}, ${AT} - interval '9 days', ${AT} - interval '8 days', 'failed'
                 from generate_series(1, 50) as g, generate_series(1, 2) as e`);
  await s.query(`insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at)
                 select ${id(8, 'g')}, c, 'step', 's', '1', 2, ${AT} - interval '9 days' from generate_series(1, 50) as g, generate_series(0, 1) as c`);
  await s.query(`insert into ripresa.idempotency_keys (queue, key, task_id, created_at, expires_at)
                 select 'q', 'key-' || g, ${id(8, 'g')}, ${AT} - interval '9 days', null from generate_series(1, 25) as g
                 union all
                 select 'q', 'gone-' || g, ${id(14, 'g')}, ${AT} - interval '9 days', ${AT} - interval '1 hour' from generate_series(1, 20) as g`);
  for (const job of [10, 11]) await defer(s, job, 1, 1, 1500, `${AT} + interval '1 hour'`);
  // Deferred rows due again, so every job's batch of them runs: 10 of retention's candidates, 10
  // tasks the cascade has no work for, and for every job 10 tasks gone.
  await deferRetention(s, 8, 41, 50, `${AT} - interval '1 second'`);
  await defer(s, 11, 1, 1501, 1510, `${AT} - interval '1 second'`);
  for (const job of [1, 2, 3, 10, 11]) await defer(s, job, 9, 1, 10, `${AT} - interval '1 second'`);
  await deferRetention(s, 9, 1, 10, `${AT} - interval '1 second'`);
  // Schedules: 1,000, of which 5 are due, and 995 of the others parked until later.
  await s.query(`select * from ripresa_v1.put_schedule('template', '{"every_ms": 1000, "queue": "q", "task": "job"}')`);
  await s.query(
    `insert into ripresa.schedules (name, owner, spec, cron, every_ms, anchor, time_zone, queue, task, payload, options,
                                    missed, catch_up_max, grace_ms, overlap, state, next_fire_at, due_at, created_at, updated_at)
     select format('s%s', lpad(i::text, 6, '0')), t.owner, t.spec, t.cron, t.every_ms, t.anchor, t.time_zone, t.queue,
            t.task, t.payload, t.options, t.missed, t.catch_up_max, t.grace_ms, t.overlap, 'active', f.at, f.at, t.created_at, t.updated_at
     from ripresa.schedules as t, generate_series(1, 1000) as i,
          lateral (select case when i <= 5 then ${AT} - interval '1 second' else ${AT} + interval '1 day' end as at) as f
     where t.name = 'template'`,
  );
  await s.query("delete from ripresa.schedules where name = 'template'");
  await s.query(`insert into ripresa.schedule_parked (name, until, failures, sqlstate, message)
                 select format('s%s', lpad(i::text, 6, '0')), ${AT} + interval '1 hour', 1, 'P0001', 'parked by the test'
                 from generate_series(6, 1000) as i`);
}

async function vacuum(s: pg.Client): Promise<void> {
  await s.query(
    'vacuum analyze ripresa.tasks, ripresa.leases, ripresa.attempts, ripresa.checkpoints, ripresa.idempotency_keys, ripresa.tick_deferrals, ripresa.finished_overflow, ripresa.retention_due, ripresa.retention_deferred',
  );
}

/**
 * The plans of three ticks on a fresh session, each rolled back. The hot-path jobs force generic
 * plans (plan_cache_mode), so every tick reads those; the jobs that don't may plan per call.
 */
async function tickPlans(db: TestDb): Promise<StatementPlan[]> {
  const p = await db.session();
  await p.query(`set ripresa.fake_now = ${lit(T0)}`);
  const plans: StatementPlan[] = [];
  for (let i = 0; i < 3; i++) plans.push(...(await statementPlans(p, TICK)));
  return plans;
}

/** The report of a tick on a fresh session, rolled back. */
async function tickReport(db: TestDb): Promise<Report> {
  const r = await db.session();
  await r.query(`set ripresa.fake_now = ${lit(T0)}`);
  const [tick] = await rolledBack<{ report: Report }>(r, TICK);
  return tick?.report ?? {};
}

/** The statements of `plans` that ran, by a fragment of their text. */
function ran(plans: { query: string }[], fragments: string[]): Record<string, boolean> {
  const texts = plans.map((p) => p.query.replace(/\s+/g, ' '));
  return Object.fromEntries(fragments.map((f) => [f, texts.some((q) => q.includes(f))]));
}

test.describe("tick's jobs plan every statement as index probes over grown tables", () => {
  test('running and deadlines: due running tasks of every kind and tasks past their deadlines, with held, free and gone parents and deferred rows', { timeout: 120_000 }, async ({
    db,
    invariants,
  }) => {
    invariants.optOut('grows its tables with direct inserts, without the attempts, waits and leases the engine would write behind them', ['I3', 'I5', 'S']);
    const s = await db.session();
    await growBase(s);
    // Parents 1 to 20 another transaction holds, 21 to 40 free; 41 to 60 are gone.
    await tasks(s, 5, 40, { state: "'waiting'", epoch: '1' });
    const parent = `case g % 4 when 1 then ${id(5, '1 + g % 20')} when 2 then ${id(5, '21 + g % 20')} when 3 then ${id(5, '41 + g % 20')} end`;
    // 120 due running tasks: a lease run out (1-20) or missing (21-40), a cancellation due (41-60),
    // the total (61-80) or run (81-100) deadline passed; 101-120 deferred, half of them due again.
    await tasks(s, 4, 120, {
      ...RUNNING,
      parent_id: parent,
      max_attempts: '3',
      retry: `'{"kind": "fixed", "delay_ms": 1000}'`,
      cancel_requested: 'g between 41 and 60',
      cancel_requested_at: `case when g between 41 and 60 then ${AT} - interval '1 hour' end`,
      cancel_lease_ms: 'case when g between 41 and 60 then 30000 end',
      total_deadline_at: `case when g between 61 and 80 then ${AT} - interval '1 second' end`,
      attempt_deadline_at: `case when g between 81 and 120 then ${AT} - interval '1 second' end`,
    });
    await attempts(s, 4, 1, 120);
    await leases(s, 4, 1, 20, `${AT} - interval '1 second'`);
    await leases(s, 4, 41, 120, `${AT} + interval '1 hour'`);
    // 120 tasks past their start deadline, the same parents; 101-120 deferred, half due again.
    await tasks(s, 6, 120, { start_deadline_at: `${AT} - interval '1 second'`, parent_id: parent });
    for (const [job, series] of [[2, 4], [3, 6]] as const) {
      await defer(s, job, series, 101, 110, `${AT} - interval '1 second'`);
      await defer(s, job, series, 111, 120, `${AT} + interval '1 hour'`);
      await defer(s, job, 9, 1, 10, `${AT} - interval '1 second'`);
    }
    await vacuum(s);
    const holder = await db.session();
    await holder.query('begin');
    await holder.query(`select 1 from ripresa.tasks where id = any (${ids(5, 1, 20)}) for no key update`);

    const { running, deadlines } = await tickReport(db);
    const plans = await tickPlans(db);
    await holder.query('rollback');
    // Not vacuous: both jobs took their deferred batch and a batch of due rows, and left the
    // children whose parent another transaction holds.
    expect({ processed: running?.processed, locked: running?.locked }).toEqual({ processed: 82, locked: 28 });
    expect({ failed: deadlines?.failed, locked: deadlines?.locked }).toEqual({ failed: 82, locked: 28 });
    const statements = ['with d as (', "state = 'failed', finished_at = p_now", 't.parent_id', 'from ripresa.leases as l'];
    expect(ran(plans, statements)).toEqual(Object.fromEntries(statements.map((f) => [f, true])));
    expect(planProblems(plans)).toEqual([]);
  });

  test('promote and retention: due scheduled tasks and finished tasks past retention with history and reservations, in two queues, with deferred rows', { timeout: 120_000 }, async ({
    db,
    invariants,
  }) => {
    invariants.optOut('grows its tables with generate_series inserts, whose attempts don\'t match the tasks\' counters', ['I5']);
    const s = await db.session();
    await growBase(s);
    await s.query("select ripresa_v1.put_queue('r', '{}')");
    // 600 scheduled tasks due: two batches and a deferred one (591-600), 581-590 set aside.
    await tasks(s, 7, 600, { state: "'scheduled'", run_at: `${AT} - interval '1 minute'` });
    // 150 tasks of q and 50 of r finished 8 days ago (retention: 7), each with two attempts and two
    // checkpoints; the first 75 of q hold an idempotency key. 50 reservations of tasks gone ran out.
    const old = { state: "'succeeded'", epoch: '2', finished_at: `${AT} - interval '8 days'`, expire_at: `${AT} - interval '1 day'`, result: "'{}'" };
    await tasks(s, 8, 150, { ...old, idempotency_key: "case when g <= 75 then 'key-' || g end" });
    await tasks(s, 13, 50, { ...old, queue: "'r'" });
    for (const [series, n] of [[8, 150], [13, 50]] as const) {
      await s.query(`insert into ripresa.attempts (task_id, epoch, worker_id, started_at, ended_at, outcome)
                     select ${id(series, 'g')}, e, ${lit(WORKER)}, ${AT} - interval '9 days', ${AT} - interval '8 days', 'failed'
                     from generate_series(1, ${n}) as g, generate_series(1, 2) as e`);
      await s.query(`insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at)
                     select ${id(series, 'g')}, c, 'step', 's', '1', 2, ${AT} - interval '9 days'
                     from generate_series(1, ${n}) as g, generate_series(0, 1) as c`);
    }
    await s.query(`insert into ripresa.idempotency_keys (queue, key, task_id, created_at)
                   select 'q', 'key-' || g, ${id(8, 'g')}, ${AT} - interval '9 days' from generate_series(1, 75) as g
                   union all
                   select 'q', 'gone-' || g, ${id(14, 'g')}, ${AT} - interval '9 days' from generate_series(1, 50) as g`);
    await s.query(`update ripresa.idempotency_keys set expires_at = ${AT} - interval '1 hour' where key like 'gone-%'`);
    await defer(s, 1, 7, 591, 600, `${AT} - interval '1 second'`);
    await defer(s, 1, 7, 581, 590, `${AT} + interval '1 hour'`);
    await deferRetention(s, 8, 141, 150, `${AT} - interval '1 second'`);
    await deferRetention(s, 8, 131, 140, `${AT} + interval '1 hour'`);
    await defer(s, 1, 9, 1, 10, `${AT} - interval '1 second'`);
    await deferRetention(s, 9, 1, 10, `${AT} - interval '1 second'`);
    await vacuum(s);

    const { promote, retention } = await tickReport(db);
    const plans = await tickPlans(db);
    // Not vacuous: promote took its deferred batch and two of due rows; retention deleted tasks
    // with their history from both queues and the reservations that ran out.
    expect({ promoted: promote?.promoted, batches: promote?.batches }).toEqual({ promoted: 590, batches: 3 });
    // A batch of 50 candidates, four rows each, has room for 299 rows of history, more than their
    // 200: every task due goes (140 of q, 50 of r), each with its four rows of history.
    expect({ deleted: retention?.deleted, history: retention?.history, keys_expired: retention?.keys_expired }).toEqual({
      deleted: 190,
      history: 760,
      keys_expired: 50,
    });
    const statements = ['update ripresa.tasks as t set state = \'ready\'', 'delete from ripresa.checkpoints', 'delete from ripresa.idempotency_keys', 'delete from ripresa.finished_overflow'];
    expect(ran(plans, statements)).toEqual(Object.fromEntries(statements.map((f) => [f, true])));
    expect(planProblems(plans)).toEqual([]);
  });

  for (const skew of ['grown after statistics taken small', 'shrunk after statistics taken large'] as const) {
    test(`every job's statements, after ANALYZE on tables ${skew}: running, promote, deadlines, waits, cascade, retention and schedules (rule g)`, { timeout: 180_000 }, async ({
      db,
      invariants,
    }) => {
      invariants.optOut('grows its tables with direct inserts, without the attempts, waits and leases the engine would write behind them', ['I3', 'I5', 'S']);
      const s = await db.session();
      await freezeStatistics(s);
      if (skew === 'grown after statistics taken small') {
        // Statistics of a nearly empty install: a few rows of each kind, one job's deferrals.
        await s.query("select ripresa_v1.put_queue('q', '{}')");
        await tasks(s, 30, 5);
        await defer(s, 1, 30, 1, 5, `${AT} + interval '1 hour'`);
        await s.query('analyze');
        await growBase(s);
        await growDue(s);
      } else {
        // Statistics of a far larger install, which then shrank: 20,000 more finished tasks, and
        // 5,000 more deferrals of every job, all due, deleted after the ANALYZE.
        await growBase(s);
        await growDue(s);
        await tasks(s, 31, 20_000, { state: "'succeeded'", epoch: '1', finished_at: `${AT} - interval '8 days'`, expire_at: `${AT} - interval '1 day'`, result: "'{}'" });
        for (const job of [1, 2, 3, 10, 11]) await defer(s, job, 31, 1, 5000, `${AT} - interval '1 minute'`);
        await deferRetention(s, 31, 1, 5000, `${AT} - interval '1 minute'`);
        await s.query('analyze');
        await s.query(`delete from ripresa.tick_deferrals where task_id = any (${ids(31, 1, 5000)})`);
        await s.query(`delete from ripresa.retention_deferred where task_id = any (${ids(31, 1, 5000)})`);
        await s.query(`delete from ripresa.retention_due where task_id = any (${ids(31, 1, 20_000)})`);
        await s.query(`delete from ripresa.finished_overflow where id = any (${ids(31, 1, 20_000)})`);
      }
      const report = await tickReport(db);
      const plans = await tickPlans(db);
      console.log(`plans (${skew}): ${JSON.stringify(scanCosts(plans, ['tick_deferrals', 'schedules', 'schedule_parked', 'purge_expiry']))}`);
      // Not vacuous: every job had work, and did it.
      const did = Object.fromEntries(
        Object.entries(DID).map(([job, key]) => [job, Number((report[job] as Record<string, number> | undefined)?.[key] ?? 0) > 0]),
      );
      expect(did).toEqual(Object.fromEntries(Object.keys(DID).map((job) => [job, true])));
      expect(planProblems(plans)).toEqual([]);
      expect(keyProbes(plans, 'tick_deferrals', 'task_id')).toEqual(['tick_deferrals_pkey']);
      expect(keyProbes(plans, 'tasks', 'id').filter((index) => !['tasks_pkey', 'tasks_running'].includes(index))).toEqual([]);
      expect(keyProbes(plans, 'wait_results', 'task_id').filter((index) => index !== 'wait_results_pkey')).toEqual([]);
    });
  }

  test("a tick whose jobs another caller is running: each job's probe of when it falls due", async ({ db }) => {
    const s = await db.session();
    await growBase(s);
    await tasks(s, 7, 10, { state: "'scheduled'", run_at: `${AT} - interval '1 minute'` });
    await defer(s, 1, 7, 1, 5, `${AT} - interval '1 second'`);
    await vacuum(s);
    const holder = await db.session();
    await holder.query('begin');
    await holder.query('select pg_advisory_xact_lock(ripresa.lock_space(), j) from generate_series(1, 4) as j');

    const report = await tickReport(db);
    const plans = await tickPlans(db);
    await holder.query('rollback');
    expect((report as Record<string, unknown>).skipped).toEqual(['running', 'promote', 'deadlines', 'retention']);
    expect(planProblems(plans)).toEqual([]);
  });
});
