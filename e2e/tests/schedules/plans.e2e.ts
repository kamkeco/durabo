// Firing a few due schedules costs what those few cost, however many are defined (design rule 4):
// every statement the schedules job runs reaches the batch's rows, never the whole table. Asserted
// on the actual nested plans of a tick (auto_explain with analyze and buffers), under the planner
// settings tick sets itself (no JIT, sequential, bitmap or sort plans), and with E05's plan guard
// over every statement (claims/helpers.ts, planProblems: no sequential scan, unbounded full index
// scan or sort over a table that grows, no scan node reading more than 1,000 rows), at 10,000
// definitions and, heavy, 100,000; then past parkings, a taken key and a 10,000-task backlog; and
// for the probe a skipped job runs.

import { expect, test } from '../../fixtures/index.ts';
import type { TestDb } from '../../fixtures/index.ts';
import { backlogId, growBacklog, HEAVY, planProblems, type PlanNode, type StatementPlan } from '../claims/helpers.ts';
import { Scheduler, type ScheduleReport } from './helpers.ts';

const T0 = '2030-01-01T00:00:00.000Z';
const DUE = '2030-01-01T00:00:01.000Z';

type Logged = StatementPlan;

/** `total` every-second schedules, `due` of them due at DUE, the others a day later. */
async function define(s: Scheduler, total: number, due: number): Promise<void> {
  await s.put('template', { every_ms: 1000, queue: 'q', task: 'job', payload: { n: 1 } });
  await s.e.query(
    `insert into ripresa.schedules (name, owner, spec, cron, every_ms, anchor, time_zone, queue, task, payload, options,
                                    missed, catch_up_max, grace_ms, overlap, state, next_fire_at, due_at, created_at, updated_at)
     select format('s%s', lpad(i::text, 6, '0')), t.owner, t.spec, t.cron, t.every_ms, t.anchor, t.time_zone, t.queue,
            t.task, t.payload, t.options, t.missed, t.catch_up_max, t.grace_ms, t.overlap, 'active', f.at, f.at,
            t.created_at, t.updated_at
     from ripresa.schedules as t, generate_series(1, $1::int) as i,
          lateral (select case when i <= $2::int then $3::timestamptz else $3::timestamptz + interval '1 day' end as at) as f
     where t.name = 'template'`,
    [total, due, DUE],
  );
  await s.e.query("delete from ripresa.schedules where name = 'template'");
  await s.e.query('analyze ripresa.schedules');
}

/**
 * Runs one tick at `at` on a fresh session, logging every nested plan. The planner settings are
 * the ones tick sets itself: the session sets none.
 */
async function tickPlans(db: TestDb, at: string): Promise<{ plans: Logged[]; report: ScheduleReport }> {
  const client = await db.session();
  const notices: string[] = [];
  client.on('notice', (n) => notices.push(n.message ?? ''));
  try {
    await client.query("load 'auto_explain'");
    for (const [name, value] of [
      ['auto_explain.log_min_duration', '0'], ['auto_explain.log_analyze', 'on'], ['auto_explain.log_buffers', 'on'],
      ['auto_explain.log_timing', 'off'], ['auto_explain.log_nested_statements', 'on'], ['auto_explain.log_format', 'json'],
      ['auto_explain.log_level', 'notice'], ['ripresa.fake_now', at],
    ]) await client.query('select set_config($1, $2, false)', [name, value]);
    const { rows } = await client.query<{ report: { schedules: ScheduleReport } }>('select report from ripresa_v1.tick(null, 60000)');
    const plans = notices
      .filter((m) => m.includes('plan:'))
      .map((m) => JSON.parse(m.slice(m.indexOf('{'))) as { 'Query Text': string; Plan: PlanNode; JIT?: unknown })
      .map((p) => ({ query: p['Query Text'], plan: p.Plan, jit: p.JIT !== undefined }));
    return { plans, report: (rows[0] as { report: { schedules: ScheduleReport } }).report.schedules };
  } finally {
    await client.end();
  }
}

function nodes(plan: PlanNode): PlanNode[] {
  return [plan, ...(plan.Plans ?? []).flatMap(nodes)];
}

const short = (query: string) => query.replace(/\s+/g, ' ').trim().slice(0, 160);

/** Every scan of `relation` in the tick's statements, with the rows and buffers it touched. */
function scansOf(plans: Logged[], relation = 'schedules') {
  return plans.flatMap(({ query, plan }) =>
    nodes(plan)
      .filter((n) => n['Relation Name'] === relation)
      .map((n) => ({
        query: short(query),
        node: `${n['Node Type']}${n['Index Name'] ? ` using ${n['Index Name']}` : ''}`,
        rows: Number(n['Actual Rows'] ?? 0) * Number(n['Actual Loops'] ?? 1),
        buffers: Number(n['Shared Hit Blocks'] ?? 0) + Number(n['Shared Read Blocks'] ?? 0),
      })),
  );
}

/**
 * E05's plan guard over every statement of the tick, the schedules job's included; and no sort in
 * a statement that reads schedules at all, even over a batch's names: batches come in the index's
 * order.
 */
function expectGuarded(plans: Logged[]): void {
  expect(planProblems(plans)).toEqual([]);
  const sorts = plans.filter(({ plan }) =>
    nodes(plan).some((n) => n['Relation Name'] === 'schedules') && nodes(plan).some((n) => /Sort/.test(n['Node Type'])));
  expect(sorts.map((p) => short(p.query))).toEqual([]);
}

async function expectBounded(db: TestDb, total: number): Promise<void> {
  const s = await Scheduler.open(db, T0);
  await define(s, total, 5);
  const { plans, report } = await tickPlans(db, DUE);
  expect(report).toMatchObject({ fired: 5, processed: 5, quarantined: 0, errors: 0 });
  const scans = scansOf(plans);
  // Not vacuous: the selection, the plans, the advance and the next-due probe were all seen.
  expect(scans.length).toBeGreaterThanOrEqual(4);
  // Five due schedules: a handful of rows and pages per statement, at any table size (a scan of
  // the whole primary key reads 10,000 rows and about 600 pages at 10,000 definitions). An update's
  // pages include its index maintenance.
  console.log(`${total} definitions: ${JSON.stringify(scans.map((x) => [x.node, x.rows, x.buffers]))}`);
  expect(scans.filter((x) => x.rows > 20 || x.buffers > 200)).toEqual([]);
  expectGuarded(plans);
}

/**
 * 10,000 definitions, 8 due, and a cron schedule in Berlin, with every table the job reads grown:
 * 1,000 schedules parked until later, two due ones too (passed over) and one due one whose parking
 * has run out (taken, then dropped as it fires); one due occurrence whose key is already taken
 * (existed); one due schedule whose stored options were damaged by hand (its batch is halved down
 * to it, and it is quarantined) and one whose row can't be written (parked); every due schedule's last occurrence in
 * a backlog of 10,000 tasks in its queue.
 */
async function growTables(s: Scheduler): Promise<void> {
  await define(s, 10_000, 8);
  await s.put('berlin', { cron: '* * * * * *', time_zone: 'Europe/Berlin', queue: 'q', task: 'job' });
  await growBacklog(s.e.client, { queue: 'q', series: 1, state: 'ready', version: 1, runAt: `'${T0}'::timestamptz` }, 0, 10_000);
  await s.e.query(
    `update ripresa.schedules as s set last_task_id = l.id
       from unnest($1::uuid[]) with ordinality as l (id, i) where s.name = format('s%s', lpad(l.i::text, 6, '0'))`,
    [Array.from({ length: 8 }, (_, i) => backlogId(1, i + 1))],
  );
  await s.e.query(
    `insert into ripresa.schedule_parked (name, until, failures, sqlstate, message)
     select format('s%s', lpad(i::text, 6, '0')), $1::timestamptz + interval '1 hour', 1, 'P0001', 'parked by the test'
     from generate_series(1001, 2000) as i
     union all values ('s000001', $1::timestamptz + interval '1 hour', 1, 'P0001', 'parked by the test'),
                      ('s000002', $1::timestamptz + interval '1 hour', 1, 'P0001', 'parked by the test'),
                      ('s000003', $1::timestamptz - interval '1 second', 1, 'P0001', 'parked by the test')`,
    [DUE],
  );
  const { status } = await s.e.one<{ status: string }>(
    `select (ripresa.create_occurrence(s, $1::timestamptz, $1::timestamptz)).o_status as status
       from ripresa.schedules as s where s.name = 's000004'`,
    [DUE],
  );
  expect(status).toBe('created');
  await s.e.query(`update ripresa.schedules set options = '{"max_attempts": 0}' where name = 's000006'`);
  await s.e.query(`
    create function public.curse() returns trigger language plpgsql as $$
    begin
      if new.name = 's000007' then
        raise exception 'cursed row';
      end if;
      return new;
    end $$`);
  await s.e.query('create trigger curse before update on ripresa.schedules for each row execute function public.curse()');
  await s.e.query('analyze ripresa.schedules, ripresa.schedule_parked, ripresa.tasks, ripresa.idempotency_keys');
}

test.describe('the cost of firing', () => {
  test('a tick firing 5 of 10,000 schedules reads only those 5 in every statement', async ({ db }) => {
    await expectBounded(db, 10_000);
  });

  test('a tick firing 5 of 100,000 schedules reads only those 5 in every statement (heavy)', { timeout: 300_000 }, async ({ db }) => {
    test.skip(!HEAVY, 'heavy: set RIPRESA_E2E_HEAVY=1');
    await expectBounded(db, 100_000);
  });

  test("past parkings, a taken key and a 10,000-task backlog, every statement of the tick passes E05's plan guard", async ({ db }) => {
    const s = await Scheduler.open(db, T0);
    await growTables(s);
    const { plans, report } = await tickPlans(db, DUE);
    // s000001 and s000002 are parked; s000003's parking ran out; s000004's occurrence exists;
    // s000006 is quarantined and s000007 parked.
    expect(report).toMatchObject({ processed: 5, fired: 4, existed: 1, quarantined: 1, parked: 1, errors: 1, split: 1, locked: 0, more: false });
    expect(scansOf(plans, 'schedule_parked').length).toBeGreaterThanOrEqual(3);
    expect(scansOf(plans, 'idempotency_keys').length).toBeGreaterThanOrEqual(1);
    expectGuarded(plans);
    const { parked } = await s.e.one<{ parked: string }>('select count(*) as parked from ripresa.schedule_parked');
    expect(parked).toBe('1003');
    expect(await s.get('s000006')).toMatchObject({ state: 'quarantined' });
  });

  test("skipped, the schedules job's probe passes E05's plan guard on the same tables", async ({ db }) => {
    const s = await Scheduler.open(db, T0);
    await growTables(s);
    const holder = await db.session();
    await holder.query('select pg_advisory_lock(1380536402, 50)');
    const { plans, report } = await tickPlans(db, DUE);
    expect(report).toEqual({ skipped: true, next_due_at: '2030-01-01T00:00:01.000000Z' });
    expect(scansOf(plans).length).toBeGreaterThanOrEqual(1);
    expectGuarded(plans);
    await holder.query('select pg_advisory_unlock(1380536402, 50)');
  });
});
