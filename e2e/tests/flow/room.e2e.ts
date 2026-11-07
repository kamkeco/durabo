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

  // Review S2 of slice 4: the admitted probe counts at most 1,000 tasks, so above that it reported
  // room the limit doesn't have, and one flow job admitted the whole held backlog beside it.
  test('room is never overestimated: past 1,000 admitted tasks a limit has none, and the flow job admits nothing beyond real room', { timeout: 180_000 }, async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { max_running: 1500 });
    const enqueue = async (n: number) => {
      for (let i = 0; i < n; i += 500) {
        const items = Array.from({ length: Math.min(500, n - i) }, () => ({ queue: 'q', task: 'job', payload: null }));
        await e.query('select * from ripresa_v1.enqueue_many($1)', [JSON.stringify(items)]);
      }
    };
    const claimAll = async (n: number) => {
      const out: Awaited<ReturnType<Engine['claim']>> = [];
      while (out.length < n) {
        const got = await e.claim('q', { limit: Math.min(100, n - out.length), leaseMs: 3_600_000 });
        expect(got.length).toBeGreaterThan(0);
        out.push(...got);
      }
      return out;
    };
    const inspect = () => e.one<{ free: number; admitted: number; held: number; running: number; room: number }>(`
      select (select count(*)::int from ripresa.flow_free) as free,
             (select count(*)::int from ripresa.tasks where state = 'ready' and held_by is not null) as admitted,
             (select count(*)::int from ripresa.tasks where state = 'held') as held,
             (select count(*)::int from ripresa.tasks where state = 'running') as running,
             ripresa.flow_room((select id from ripresa.flow_keys where queue = 'q'), 500) as room`);
    await enqueue(1500);
    const holders = await claimAll(1500);
    await enqueue(3000);
    // Each holder's end frees its slot and admits one held task, until 1,000 are admitted and none
    // claimed yet: from there the limit has no room, which never overestimates it (1,500 tokens).
    for (const h of holders) expect(await e.complete(lease(h))).toBe('ok');
    expect(await inspect()).toEqual({ free: 1500, admitted: 1000, held: 2000, running: 0, room: 0 });
    expect((await e.tick()).report.flow).toMatchObject({ admitted: 0 });
    expect(await inspect()).toEqual({ free: 1500, admitted: 1000, held: 2000, running: 0, room: 0 });
    // Claims take 600 admitted tasks: 900 tokens beside 400 admitted, room 500, which the flow job
    // fills and no more.
    const running = await claimAll(600);
    expect(await inspect()).toEqual({ free: 900, admitted: 400, held: 2000, running: 600, room: 500 });
    expect((await e.tick()).report.flow).toMatchObject({ admitted: 500 });
    expect(await inspect()).toEqual({ free: 900, admitted: 900, held: 1500, running: 600, room: 0 });
    // 100 of them end: each admits one in its place, exactly the room it frees.
    for (const r of running.slice(0, 100)) expect(await e.complete(lease(r))).toBe('ok');
    await e.tick();
    expect(await inspect()).toEqual({ free: 1000, admitted: 1000, held: 1400, running: 500, room: 0 });
    expect(await i7Violations(e.client)).toEqual({});
  });
});
