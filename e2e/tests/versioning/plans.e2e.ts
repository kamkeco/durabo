// The plan guards of E11's two operator reads (contract "Operator reads (E19)"; design
// docs/design/versioning.md, sections 2.4 and 2.5, Bounds): over a large backlog, every statement
// version_inventory and export_page run, nested ones included, reaches the tables by index (no
// sequential scan, no full index scan that no LIMIT bounds, no sort over a table: claims/helpers.ts,
// planProblems), and one call reads at most cli_scan_rows() (10,000) index entries, plus a lookup
// for each row it returns and the entry that tells each count it has more.

import { expect, test } from '../../fixtures/index.ts';
import { type PlanNode, planProblems, statementPlans } from '../claims/helpers.ts';
import { Engine } from '../engine/helpers.ts';
import { drain, exportPage, grow, type Inventory, seriesId } from './helpers.ts';

const LIMIT = 100;
const STATES = ['ready', 'scheduled', 'held', 'waiting', 'quarantined'];

/** Rows a plan's scan nodes read, returned or removed by a filter, over every loop. */
function entriesRead(node: PlanNode): number {
  let n = node['Relation Name'] !== undefined ? Number(node['Actual Loops'] ?? 1) * (Number(node['Actual Rows'] ?? 0) + Number(node['Rows Removed by Filter'] ?? 0)) : 0;
  for (const child of node.Plans ?? []) n += entriesRead(child);
  return n;
}

test('version_inventory keeps to indexes and to its budget over 100,000 tasks in one key and 1,000 keys', async ({ db, invariants }) => {
  invariants.optOut('grows tasks and workers straight into the tables, without the attempts, leases and waits the engine writes behind them', ['I1', 'I3', 'I5', 'S']);
  const e = await Engine.open(db);
  for (const q of ['big', 'keys']) await e.putQueue(q, {});
  await grow(e, { queue: 'big', state: 'ready', series: 1, to: 100_000 });
  await grow(e, { queue: 'big', task: 'run', state: 'running', series: 2, to: 1_500 });
  // 1,000 keys, one task each, in every state but running in turn.
  await e.query(`insert into ripresa.tasks (id, queue, task, state, run_at, payload, max_attempts, retry, enqueued_at, root_id)
                 select ${seriesId(3, 'g')}, 'keys', 'k' || lpad(g::text, 4, '0'), (array[${STATES.map((s) => `'${s}'`).join(', ')}])[g % 5 + 1],
                        '2030-01-01T00:00:00Z'::timestamptz - interval '1 hour', '{}', 1, '{"kind": "none"}',
                        '2030-01-01T00:00:00Z'::timestamptz - interval '1 hour', ${seriesId(3, 'g')}
                 from generate_series(1, 1000) as g`);
  for (let k = 1; k <= 5; k++) expect(await drain(e, 'keys', `d${k}`, 1)).toBe('draining');
  await e.query(`insert into ripresa.workers (id, queues, capabilities, registered_at, last_seen_at)
                 select ${seriesId(4, 'g')}, '{keys}', jsonb_build_array(jsonb_build_object('task', 'k' || lpad(g::text, 4, '0'), 'version', 1)),
                        '2030-01-01T00:00:00Z', '2030-01-01T00:00:00Z'::timestamptz - g * interval '1 ms'
                 from generate_series(1, 3000) as g`);
  await e.query('analyze ripresa.tasks, ripresa.workers, ripresa.version_drains');

  const calls: string[] = [];
  const keys: string[] = [];
  let after: unknown = null;
  for (let page = 0; page < 30; page++) {
    const sql = `select ripresa_v1.version_inventory(null, 30000, ${after === null ? 'null' : `'${JSON.stringify(after)}'`}::jsonb, ${LIMIT})`;
    calls.push(sql);
    const { v } = await e.one<{ v: Inventory }>(`${sql} as v`);
    keys.push(...v.versions.map((r) => `${r.queue}/${r.task}`));
    after = v.next;
    if (after === null) break;
  }
  // Every key once: big's two, the 1,000 and the five drained ones with nothing.
  expect(new Set(keys).size).toBe(keys.length);
  expect(keys.length).toBe(1_007);
  calls.push(`select ripresa_v1.version_inventory('keys', 30000, '{"key": ["keys", "k0500", 1], "running_after": null}', ${LIMIT})`);
  const problems: string[] = [];
  for (const sql of calls) {
    const plans = await statementPlans(e.client, sql);
    expect(plans.length, sql).toBeGreaterThan(0);
    problems.push(...planProblems(plans, 10_001).map((p) => `${sql}: ${p}`));
    const read = plans.reduce((n, p) => n + entriesRead(p.plan), 0);
    // The budget, one lookup of each row's oldest, and one entry more for each of a row's six counts.
    expect([sql, read <= 10_000 + LIMIT * 7]).toEqual([sql, true]);
  }
  expect(problems).toEqual([]);
});

test('export_page keeps to indexes and to its budget over 100,000 live tasks in one key and 20,000 finished ones', async ({ db, invariants }) => {
  invariants.optOut('grows tasks and histories straight into the tables, without the leases and waits the engine writes behind them', ['I1', 'I2', 'I3', 'I5', 'S']);
  const e = await Engine.open(db);
  await e.putQueue('big', {});
  await grow(e, { queue: 'big', state: 'ready', series: 1, to: 100_000 });
  await grow(e, { queue: 'big', state: 'scheduled', series: 2, to: 2_000 });
  await grow(e, { queue: 'big', state: 'running', series: 3, to: 1_500 });
  await e.query(`insert into ripresa.tasks (id, queue, task, state, run_at, payload, max_attempts, retry, enqueued_at, root_id, epoch, finished_at, expire_at, result)
                 select ${seriesId(4, 'g')}, 'big', 'job', 'succeeded', '2030-01-01T00:00:00Z', '{}', 1, '{"kind": "none"}', '2030-01-01T00:00:00Z',
                        ${seriesId(4, 'g')}, 1, '2030-01-01T00:00:00Z', '2030-02-01T00:00:00Z', '1'
                 from generate_series(1, 20000) as g`);
  // A history for each: one attempt and three checkpoints, the newest 500 with 30 checkpoints.
  await e.query(`insert into ripresa.attempts (task_id, epoch, worker_id, started_at, ended_at, outcome)
                 select ${seriesId(4, 'g')}, 1, '00000000-0000-4000-8000-0000000000c1', '2030-01-01T00:00:00Z', '2030-01-01T00:00:00Z', 'succeeded'
                 from generate_series(1, 20000) as g`);
  await e.query(`insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at)
                 select ${seriesId(4, 'g')}, s, 'step', 's', '{"ok": 1}', 1, '2030-01-01T00:00:00Z'
                 from generate_series(1, 20000) as g, generate_series(0, 2) as s`);
  await e.query(`insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at)
                 select ${seriesId(4, 'g')}, s, 'step', 's', '{"ok": 1}', 1, '2030-01-01T00:00:00Z'
                 from generate_series(19501, 20000) as g, generate_series(3, 29) as s`);
  await e.query('analyze ripresa.tasks, ripresa.attempts, ripresa.checkpoints, ripresa.wait_results');

  const ids = Array.from({ length: 1000 }, (_, i) => `00000000-0000-7000-0004-${(20_000 - i * 7).toString(16).padStart(12, '0')}`);
  const filters: unknown[] = [
    {}, { which: 'finished' }, { which: 'all', queue: 'big' }, { which: 'finished', before_id: ids[500] }, { version: 2 },
    { queue: 'big', task: 'job' }, { queue: 'big', task: 'job', version: 1 }, { task_ids: ids, which: 'all' },
  ];
  const calls: string[] = [];
  for (const filter of filters) {
    const f = JSON.stringify(filter);
    calls.push(`select * from ripresa_v1.export_page('${f}', null, ${LIMIT})`);
    const { page } = await exportPage(e, filter, null, LIMIT);
    if (page.next !== null) calls.push(`select * from ripresa_v1.export_page('${f}', '${JSON.stringify(page.next)}', ${LIMIT})`);
  }
  const problems: string[] = [];
  for (const sql of calls) {
    const plans = await statementPlans(e.client, sql);
    expect(plans.length, sql).toBeGreaterThan(0);
    problems.push(...planProblems(plans, 10_001).map((p) => `${sql.slice(0, 160)}: ${p}`));
    const read = plans.reduce((n, p) => n + entriesRead(p.plan), 0);
    // The budget and, for each history part, the entry that tells it has more.
    expect([sql.slice(0, 160), read <= 10_000 + LIMIT * 4]).toEqual([sql.slice(0, 160), true]);
  }
  expect(problems).toEqual([]);
});
