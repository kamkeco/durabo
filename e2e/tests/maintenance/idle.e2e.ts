// E05: an idle tick answers from index heads. With 1M ready and 1M finished tasks it touches
// about the buffers it touches on an empty database, and none of its statements scans or sorts.

import { expect, test } from '../../fixtures/index.ts';
import { callBuffers, growBacklog, HEAVY, lit, p50, planProblems, record, statementPlans, T0 } from '../claims/helpers.ts';

const TICK = 'select * from ripresa_v1.tick()';
// 1M ready and 1M finished with RIPRESA_E2E_HEAVY=1; 10k of each by default.
const ROWS = HEAVY ? 1_000_000 : 10_000;
const LABEL = HEAVY ? '1M' : '10k';

test(`an idle tick and next_due_at touch a small constant number of buffers with ${LABEL} ready and ${LABEL} finished tasks`, { timeout: HEAVY ? 600_000 : 120_000 }, async ({
  db,
}) => {
  const s = await db.session();
  await s.query(`set ripresa.fake_now = ${lit(T0)}`);
  await s.query("select ripresa_v1.put_queue('q', '{}')");

  const measure = async (rows: number) => {
    await s.query(TICK);
    await s.query(TICK);
    const problems = planProblems(await statementPlans(s, TICK));
    const buffers = await callBuffers(s, TICK);
    const p50ms = await p50(s, TICK, 20);
    record({ test: 'idle tick', rows, buffers, p50_ms: p50ms });
    return { problems, buffers };
  };

  const empty = await measure(0);
  await growBacklog(s, { queue: 'q', series: 1, state: 'ready', version: 1, runAt: `${lit(T0)}::timestamptz - interval '1 hour'` }, 0, ROWS);
  await growBacklog(s, { queue: 'q', series: 2, state: 'succeeded', version: 1, runAt: `${lit(T0)}::timestamptz - interval '2 hours'` }, 0, ROWS);
  await s.query('vacuum analyze ripresa.tasks');
  const full = await measure(2 * ROWS);

  expect(empty.problems).toEqual([]);
  expect(full.problems).toEqual([]);
  // Each job's probes, its deferred rows and retention's sweep: a constant, whatever the backlog.
  expect(full.buffers).toBeLessThanOrEqual(160);
  expect(full.buffers - empty.buffers).toBeLessThanOrEqual(10);

  // Nothing was due; the next item is the oldest finished task's retention, from the index head.
  const { rows } = await s.query<{ next_due_at: Date; report: Record<string, Record<string, unknown>> & { due_in_ms: number } }>(TICK);
  const tick = rows[0];
  for (const job of ['running', 'promote', 'deadlines', 'retention']) {
    expect({ job, processed: tick?.report[job]?.processed }).toEqual({ job, processed: 0 });
  }
  const retentionAt = Date.parse(T0) - 3_600_000 + 7 * 86_400_000;
  expect(tick?.next_due_at.getTime()).toBe(retentionAt);
  expect(tick?.report.due_in_ms).toBe(retentionAt - Date.parse(T0));
});
