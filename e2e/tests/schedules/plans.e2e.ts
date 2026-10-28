// Firing a few due schedules costs what those few cost, however many are defined (design rule 4):
// every statement the schedules job runs reaches the batch's rows, never the whole table. Asserted
// on the actual nested plans of a tick (auto_explain with analyze and buffers), under E05's planner
// settings (no sequential, bitmap or sort plans), at 10,000 definitions and, heavy, 100,000.

import { expect, test } from '../../fixtures/index.ts';
import type { TestDb } from '../../fixtures/index.ts';
import { Scheduler, type ScheduleReport } from './helpers.ts';

const T0 = '2030-01-01T00:00:00.000Z';
const DUE = '2030-01-01T00:00:01.000Z';
const HEAVY = process.env.RIPRESA_E2E_HEAVY === '1';

interface PlanNode {
  'Node Type': string;
  'Relation Name'?: string;
  'Index Name'?: string;
  'Actual Rows'?: number;
  'Actual Loops'?: number;
  'Shared Hit Blocks'?: number;
  'Shared Read Blocks'?: number;
  Plans?: PlanNode[];
}

interface Logged {
  query: string;
  plan: PlanNode;
}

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

/** Runs one tick at `at` on a fresh session under E05's planner settings, logging every nested plan. */
async function tickPlans(db: TestDb, at: string): Promise<{ plans: Logged[]; report: ScheduleReport }> {
  const client = await db.session();
  const notices: string[] = [];
  client.on('notice', (n) => notices.push(n.message ?? ''));
  try {
    await client.query("load 'auto_explain'");
    for (const [name, value] of [
      ['auto_explain.log_min_duration', '0'], ['auto_explain.log_analyze', 'on'], ['auto_explain.log_buffers', 'on'],
      ['auto_explain.log_timing', 'off'], ['auto_explain.log_nested_statements', 'on'], ['auto_explain.log_format', 'json'],
      ['auto_explain.log_level', 'notice'],
      ['enable_seqscan', 'off'], ['enable_bitmapscan', 'off'], ['enable_sort', 'off'], ['jit', 'off'], ['ripresa.fake_now', at],
    ]) await client.query('select set_config($1, $2, false)', [name, value]);
    const { rows } = await client.query<{ report: { schedules: ScheduleReport } }>('select report from ripresa_v1.tick(null, 60000)');
    const plans = notices
      .filter((m) => m.includes('plan:'))
      .map((m) => JSON.parse(m.slice(m.indexOf('{'))) as { 'Query Text': string; Plan: PlanNode })
      .map((p) => ({ query: p['Query Text'].replace(/\s+/g, ' ').trim().slice(0, 160), plan: p.Plan }));
    return { plans, report: (rows[0] as { report: { schedules: ScheduleReport } }).report.schedules };
  } finally {
    await client.end();
  }
}

function nodes(plan: PlanNode): PlanNode[] {
  return [plan, ...(plan.Plans ?? []).flatMap(nodes)];
}

/** Every scan of the schedules table in the tick's statements, with the rows and buffers it touched. */
function schedulesScans(plans: Logged[]) {
  return plans.flatMap(({ query, plan }) =>
    nodes(plan)
      .filter((n) => n['Relation Name'] === 'schedules')
      .map((n) => ({
        query,
        node: `${n['Node Type']}${n['Index Name'] ? ` using ${n['Index Name']}` : ''}`,
        rows: (n['Actual Rows'] ?? 0) * (n['Actual Loops'] ?? 1),
        buffers: (n['Shared Hit Blocks'] ?? 0) + (n['Shared Read Blocks'] ?? 0),
      })),
  );
}

async function expectBounded(db: TestDb, total: number): Promise<void> {
  const s = await Scheduler.open(db, T0);
  await define(s, total, 5);
  const { plans, report } = await tickPlans(db, DUE);
  expect(report).toMatchObject({ fired: 5, processed: 5, quarantined: 0, errors: 0 });
  const scans = schedulesScans(plans);
  // Not vacuous: the selection, the plans, the advance and the next-due probe were all seen.
  expect(scans.length).toBeGreaterThanOrEqual(4);
  // Five due schedules: a handful of rows and pages per statement, at any table size (a scan of
  // the whole primary key reads 10,000 rows and about 600 pages at 10,000 definitions). An update's
  // pages include its index maintenance.
  console.log(`${total} definitions: ${JSON.stringify(scans.map((x) => [x.node, x.rows, x.buffers]))}`);
  expect(scans.filter((x) => x.rows > 20 || x.buffers > 200)).toEqual([]);
  // And no sort over schedules (E05's plan assertion): batches come in the index's order.
  const sorts = plans.filter(({ plan }) =>
    nodes(plan).some((n) => n['Relation Name'] === 'schedules') && nodes(plan).some((n) => /Sort/.test(n['Node Type'])));
  expect(sorts.map((p) => p.query)).toEqual([]);
}

test.describe('the cost of firing', () => {
  test('a tick firing 5 of 10,000 schedules reads only those 5 in every statement', async ({ db }) => {
    await expectBounded(db, 10_000);
  });

  test('a tick firing 5 of 100,000 schedules reads only those 5 in every statement (heavy)', { timeout: 300_000 }, async ({ db }) => {
    test.skip(!HEAVY, 'heavy: set RIPRESA_E2E_HEAVY=1');
    await expectBounded(db, 100_000);
  });
});
