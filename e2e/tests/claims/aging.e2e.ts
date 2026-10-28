// E04: priority with aging. Priority p is a head start of p seconds (contract section 7). The aging
// bound is a bound on overtaking arrivals, not on waiting time: a task of priority p is never
// overtaken by a task that became ready more than (32767 - p) s after it, and a task of priority p'
// overtakes it only if it became ready less than (p' - p) s after it. How long the task then waits
// also depends on the work ahead of it and on the workers.

import { expect, test } from '../../fixtures/index.ts';
import { Engine } from '../engine/helpers.ts';

test.describe('aging', () => {
  test('a priority-0 task behind a continuous stream of priority-10 tasks is overtaken only by the tasks that became ready within 10 s after it', async ({
    db,
  }) => {
    const e = await Engine.open(db);
    const low = await e.enqueue('q', 'job', 'low', { priority: 0 });
    // Every second two priority-10 tasks arrive and a worker claims one, so priority-10 work never
    // runs out: without aging the low task would wait for ever.
    const arrivedAt = new Map<string, number>();
    const before: string[] = [];
    let claimedAt: number | undefined;
    for (let second = 0; second < 60 && claimedAt === undefined; second++) {
      await e.setNow(new Date(Date.parse('2030-01-01T00:00:00.000Z') + second * 1000));
      for (let i = 0; i < 2; i++) arrivedAt.set(await e.enqueue('q', 'job', { second, i }, { priority: 10 }), second);
      const [claimed] = await e.claim('q', { limit: 1 });
      if (claimed?.task_id === low) claimedAt = second;
      else if (claimed !== undefined) before.push(claimed.task_id);
    }
    // The bound: 10 s of the stream went ahead of it (the 20 tasks of seconds 0 to 9), and nothing
    // that arrived later. A task of second 10 ties with it on rank and loses on run_at.
    expect(claimedAt).toBe(20);
    expect(before).toHaveLength(20);
    for (const id of before) expect(arrivedAt.get(id)).toBeLessThanOrEqual(9);
    // Priority still means higher first among tasks ready together: second 0's priority-10 tasks
    // went before the priority-0 task that was ready at the same instant.
    expect(before.slice(0, 2).map((id) => arrivedAt.get(id))).toEqual([0, 0]);
  });

  test('priority orders tasks that become ready together, and a task that became ready more than the head start earlier is not overtaken', async ({
    db,
  }) => {
    const e = await Engine.open(db);
    const old = await e.enqueue('q', 'job', 'old', { priority: 0 });
    await e.advance(11_000);
    const urgent = await e.enqueue('q', 'job', 'urgent', { priority: 10 });
    const plain = await e.enqueue('q', 'job', 'plain', { priority: 0 });
    const background = await e.enqueue('q', 'job', 'background', { priority: -1 });
    // old waited 11 s: more than urgent's 10 s head start.
    const claimed = await e.claim('q', { limit: 10, leaseMs: 5000 });
    expect(claimed.map((c) => c.task_id)).toEqual([old, urgent, plain, background]);
    // Each row carries the database time its lease runs from: here the virtual clock.
    for (const c of claimed) {
      const row = c as unknown as { now: Date; lease_expires_at: Date };
      expect(row.now.getTime()).toBe(e.now.getTime());
      expect(row.lease_expires_at.getTime() - row.now.getTime()).toBe(5000);
    }
  });
});
