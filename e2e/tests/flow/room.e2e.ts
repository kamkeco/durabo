// Admission's room (E09, contract: "Flow control (E09)"): a limit's free tokens minus what it owes minus
// the tasks it admitted that no claim has taken yet (750_flow.sql, flow_room). A token beside a debt
// pays that debt at the next claim, which parks the task again; admitting a task for it wastes a
// claim (review 3's V1).

import { expect, test } from '../../fixtures/index.ts';
import { Engine } from '../engine/helpers.ts';
import { i7Violations, keyUse, lease, states } from './helpers.ts';

test.describe('admission room', () => {
  test("the flow job admits no task for a token beside a debt the payment hasn't reached, which its claim would park again (review 3's V1)", { timeout: 120_000 }, async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { max_running_per_key: 2 });
    // 100 keys with 2 tasks running each, then key b with 2 running: b's limit is the newest.
    const items = Array.from({ length: 200 }, (_, i) => ({ queue: 'q', task: 'job', payload: i, options: { concurrency_key: `k${String(i % 100).padStart(3, '0')}` } }));
    await e.query('select * from ripresa_v1.enqueue_many($1)', [JSON.stringify(items)]);
    expect(await e.claim('q', { limit: 200, leaseMs: 3_600_000 })).toHaveLength(200);
    await e.enqueue('q', 'job', 'b1', { concurrency_key: 'b' });
    await e.enqueue('q', 'job', 'b2', { concurrency_key: 'b' });
    const running = await e.claim('q', { limit: 2, leaseMs: 3_600_000 });
    expect(running).toHaveLength(2);
    // b's third task is held at enqueue: b has no token.
    const third = await e.enqueue('q', 'job', 'b3', { concurrency_key: 'b' });
    expect(await states(e, [third])).toEqual(['held']);
    // Lowered to 1 and raised to 2: every limit has a token beside a debt, b too.
    await e.putQueue('q', { max_running_per_key: 1 });
    await e.putQueue('q', { max_running_per_key: 2 });
    expect(await keyUse(e, 'b')).toEqual({ inUse: 2, held: 1, owed: 1, max: 2 });
    // One flow job pays 100 limits' debts, not b's, and admits nothing for b's token.
    const report = (await e.tick()).report.flow as { paid: number; admitted: number };
    expect(report).toMatchObject({ paid: 100, admitted: 0 });
    expect(await states(e, [third])).toEqual(['held']);
    // The next pays b's debt with its token; b runs 2 at its limit of 2, and still admits nothing.
    expect((await e.tick()).report.flow).toMatchObject({ paid: 1, admitted: 0 });
    expect(await keyUse(e, 'b')).toEqual({ inUse: 2, held: 1, owed: 0, max: 2 });
    expect(await states(e, [third])).toEqual(['held']);
    // A slot b frees admits the held task, and its claim takes it.
    expect(await e.complete(lease(running[0] as never))).toBe('ok');
    expect(await states(e, [third])).toEqual(['ready']);
    expect((await e.claim('q', { limit: 1 })).map((c) => c.task_id)).toEqual([third]);
    expect(await i7Violations(e.client)).toEqual({});
  });

  test("a freed slot admits no task while the limit owes rows another transaction holds", async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { max_running_per_key: 2 });
    await e.enqueue('q', 'job', 'a1', { concurrency_key: 'k' });
    await e.enqueue('q', 'job', 'a2', { concurrency_key: 'k' });
    const running = await e.claim('q', { limit: 2, leaseMs: 3_600_000 });
    expect(running).toHaveLength(2);
    const held = await e.enqueue('q', 'job', 'a3', { concurrency_key: 'k' });
    // Lowered to 1: the limit owes one slot. Another transaction holds that owed row (a free or a
    // payment under way), so the free below can't pay it and returns its slot as a token.
    await e.putQueue('q', { max_running_per_key: 1 });
    const other = await Engine.open(db);
    await other.client.query('begin');
    await other.query('select 1 from ripresa.flow_owed for update');
    expect(await e.complete(lease(running[0] as never))).toBe('ok');
    // Tokens 1, owed 1: no room, so nothing is admitted for a claim to park again.
    expect(await states(e, [held])).toEqual(['held']);
    await other.client.query('rollback');
    // The flow job pays the debt with the token and admits nothing: the limit runs 1 of 1.
    expect((await e.tick()).report.flow).toMatchObject({ paid: 1, admitted: 0 });
    expect(await states(e, [held])).toEqual(['held']);
    expect(await keyUse(e, 'k')).toEqual({ inUse: 1, held: 1, owed: 0, max: 1 });
    expect(await e.complete(lease(running[1] as never))).toBe('ok');
    expect((await e.claim('q', { limit: 1 })).map((c) => c.task_id)).toEqual([held]);
    expect(await i7Violations(e.client)).toEqual({});
  });
});
