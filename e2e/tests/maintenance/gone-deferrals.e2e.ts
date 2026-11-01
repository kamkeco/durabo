// The deferrals of tasks that are gone are cleared within the bound of what a job reads of its
// deferred rows (contract section 8, rules d and f): tick_deferred_due looks at most at p_limit due
// deferrals a call, deletes those whose task is gone and returns the others, so no tick deletes an
// unbounded number of rows outside a batch, however many deleted tasks a job had set aside.

import { expect, test } from '../../fixtures/index.ts';
import { Engine, T0 } from '../engine/helpers.ts';

test('10,000 deferrals of deleted tasks are cleared over several ticks, each within its bound', async ({ db }) => {
  const e = await Engine.open(db);
  // promote's deferrals (job 1), due a second ago, of 10,000 tasks that no longer exist.
  await e.query(
    `insert into ripresa.tick_deferrals (job, task_id, reason, until)
     select 1, ripresa.uuidv7(), 'failed', $1::timestamptz - interval '1 second' from generate_series(1, 10000)`,
    [T0],
  );
  const left = async () => (await e.one<{ n: number }>('select count(*)::int as n from ripresa.tick_deferrals where job = 1')).n;
  const cleared: number[] = [];
  for (let n = await left(); n > 0; ) {
    expect(cleared.length).toBeLessThan(30);
    const t = await e.tick(60_000);
    expect(t.report.promote).toMatchObject({ errors: 0, promoted: 0 });
    // Still due while some are left, so the caller ticks again at once.
    const after = await left();
    if (after > 0) expect(t.next_due_at).toEqual(new Date(T0));
    cleared.push(n - after);
    n = after;
  }
  // promote reads at most 500 deferred rows a tick: each tick deletes those, no more.
  expect(cleared).toEqual(Array.from({ length: 20 }, () => 500));
});
