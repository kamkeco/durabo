// Helpers for the history layout's tests (E17, L2): where a task and its history are, read over
// both places (the readers over both places are round B2's; these read the tables directly).

import { expect } from '../../fixtures/index.ts';
import { CAPS, type Engine } from '../engine/helpers.ts';

export type Place = 'active' | 'bucket' | 'overflow' | 'gone';

/** Buckets for the fake clock's day to the horizon, so final transitions land in a bucket. */
export async function buckets(e: Engine): Promise<void> {
  await e.query('select ripresa.history_ensure_buckets(ripresa.now())');
}

/** Where task id is: its place, its state there, and whether it is in exactly one place. */
export async function place(e: Engine, id: string): Promise<{ place: Place; state: string | null; pending: boolean }> {
  const rows = await e.query<{ place: Place; state: string; pending: boolean }>(
    `select 'active' as place, state, history_pending as pending from ripresa.tasks where id = $1
     union all select 'bucket', state, history_pending from ripresa.finished where id = $1
     union all select 'overflow', state, history_pending from ripresa.finished_overflow where id = $1`,
    [id],
  );
  expect(rows.length).toBeLessThanOrEqual(1);
  return rows[0] ?? { place: 'gone', state: null, pending: false };
}

/** A task's history rows, live and finished, per member. */
export async function history(e: Engine, id: string): Promise<Record<string, { live: number; finished: number }>> {
  const out: Record<string, { live: number; finished: number }> = {};
  for (const m of ['attempts', 'checkpoints', 'messages', 'wait_results']) {
    const r = await e.one<{ live: number; finished: number }>(
      `select (select count(*) from ripresa.${m} where task_id = $1)::int as live,
              (select count(*) from ripresa.finished_${m} where task_id = $1)::int as finished`,
      [id],
    );
    out[m] = r;
  }
  return out;
}

/** E18's deltas of transitions (kind m) so far, as from>to:op. */
export async function deltas(e: Engine): Promise<string[]> {
  return (
    await e.query<{ d: string }>(`select from_state || '>' || to_state || ':' || op::text as d from ripresa.metric_deltas where kind = 'm' order by id`)
  ).map((r) => r.d);
}

/** A claimed task in queue q with n checkpoints written under its lease. */
export async function running(e: Engine, n: number, queue = 'q') {
  const id = await e.enqueue(queue, 'job', {});
  const lease = await e.claimOne(queue, { caps: CAPS });
  expect(lease.task_id).toBe(id);
  if (n > 0) {
    await e.query(
      `insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at)
       select $1, g, 'step', 's', '{"outcome": "value", "value": 1}', $2, ripresa.now() from generate_series(0, $3::int - 1) as g`,
      [id, lease.epoch, n],
    );
  }
  return { id, lease };
}
