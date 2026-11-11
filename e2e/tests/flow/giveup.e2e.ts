// The claim's give-up row (contract section 5, "claim"; epics/STATUS.md, "A claim reports work it
// couldn't take"): a claim that stops at one of its bounds of 100 heads with nothing claimed returns
// one row, task_id NULL, more = true and now, instead of nothing, so a worker claims again after a
// short backoff instead of its poll interval. Heads not taken: locked by another transaction, or
// parked by a concurrency limit; and heads failed for a passed deadline.

import { expect, test } from '../../fixtures/index.ts';
import { Engine } from '../engine/helpers.ts';
import { flowStatus } from './helpers.ts';

/** Enqueues `n` tasks of task 'job' in one call, with `options` each. */
async function enqueueMany(e: Engine, n: number, options: Record<string, unknown> = {}): Promise<void> {
  const items = Array.from({ length: n }, (_, i) => ({ queue: 'q', task: 'job', payload: i, options }));
  await e.query('select * from ripresa_v1.enqueue_many($1)', [JSON.stringify(items)]);
}

/** Asserts that `rows` is the give-up row alone. */
function expectGiveUp(rows: object[]): void {
  expect(rows).toHaveLength(1);
  const { now, more, ...rest } = rows[0] as Record<string, unknown>;
  expect(now instanceof Date).toBe(true);
  expect(more).toBe(true);
  expect(Object.values(rest).every((v) => v === null)).toBe(true);
  // Every column of claim's row but now and more: the 15 of the hot path's claim, and run (the
  // task's run, which idempotency keys name: section 6, item 20).
  expect(Object.keys(rest)).toHaveLength(16);
  expect(rest).toHaveProperty('run', null);
}

test.describe("the claim's give-up row", () => {
  test('a claim that gives up on 100 locked heads returns the give-up row; once they are free it claims', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', {});
    await enqueueMany(e, 101);
    const holder = await db.session();
    await holder.query('begin');
    await holder.query(`select 1 from ripresa.tasks where id = any (array(
      select id from ripresa.tasks where state = 'ready' order by claim_rank, run_at, id limit 100)) for update`);
    expectGiveUp(await e.claim('q', { limit: 5 }));
    await holder.query('rollback');
    const claimed = await e.claim('q', { limit: 5 });
    expect(claimed.map((c) => (c as { more?: boolean }).more)).toEqual([false, false, false, false, false]);
    // A claim that took a task is unchanged; one that found nothing to look at returns no rows.
    expect(await e.claim('q', { limit: 1000 })).toHaveLength(96);
    expect(await e.claim('q', { limit: 1 })).toEqual([]);
  });

  test('a claim that parks a burst of 100 tasks behind a full key returns the give-up row', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { max_running_per_key: 1 });
    // Ready at enqueue: the key's limit is made by its first claim.
    await enqueueMany(e, 102, { concurrency_key: 'k' });
    const [first] = await e.claim('q', { limit: 1 });
    expect((first as { more?: boolean } | undefined)?.more).toBe(false);
    expectGiveUp(await e.claim('q', { limit: 1 }));
    expect((await flowStatus(e)).find((r) => r.key === 'k')).toMatchObject({ in_use: '1', held: '100' });
    // The last task is still ready: the next claim parks it and has nothing left to look at.
    expect(await e.claim('q', { limit: 1 })).toEqual([]);
  });

  test('a claim that fails 100 heads past their deadlines returns the give-up row', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', {});
    await enqueueMany(e, 101, { deadlines: { start_ms: 1000 } });
    await e.advance(2000);
    expectGiveUp(await e.claim('q', { limit: 1 }));
    expect(await e.query("select count(*)::int as n from ripresa_test.tasks where state = 'failed'")).toEqual([{ n: 100 }]);
    expect(await e.claim('q', { limit: 1 })).toEqual([]);
    expect(await e.query("select count(*)::int as n from ripresa_test.tasks where state = 'failed'")).toEqual([{ n: 101 }]);
  });
});
