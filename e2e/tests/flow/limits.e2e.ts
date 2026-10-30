// Concurrency limits per queue and per key (E09, contract: "Flow control (E09)"; invariant I7): slots taken in
// the claim, freed whenever an attempt ends, kept through a suspension only when the limit says so.

import { expect, test } from '../../fixtures/index.ts';
import { Engine } from '../engine/helpers.ts';
import { enqueueKeyed, i7Violations, keyUse, lease, states } from './helpers.ts';

test.describe('concurrency limits', () => {
  test('a key runs at most its limit of tasks at once; the rest are held, and each freed slot admits one', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { max_running_per_key: 2 });
    const a = await enqueueKeyed(e, 5, 'a');
    const [b] = await enqueueKeyed(e, 1, 'b');
    const claimed = await e.claim('q', { limit: 10 });
    expect(claimed.map((c) => c.task_id).sort()).toEqual([a[0], a[1], b].sort());
    expect(await states(e, a)).toEqual(['running', 'running', 'held', 'held', 'held']);
    expect(await keyUse(e, 'a')).toEqual({ inUse: 2, held: 3, owed: 0, max: 2 });
    expect(await i7Violations(e.client)).toEqual({});
    // A held task isn't in the ready structure: claims don't see it.
    expect(await e.claim('q', { limit: 10 })).toEqual([]);

    const first = claimed.find((c) => c.task_id === a[0]);
    if (first === undefined) throw new Error('a[0] was not claimed');
    expect(await e.complete(lease(first))).toBe('ok');
    // The freed slot admitted the oldest held task, and only that one.
    expect(await states(e, a)).toEqual(['succeeded', 'running', 'ready', 'held', 'held']);
    const next = await e.claim('q', { limit: 10 });
    expect(next.map((c) => c.task_id)).toEqual([a[2]]);
    expect(await keyUse(e, 'a')).toEqual({ inUse: 2, held: 2, owed: 0, max: 2 });
    expect(await i7Violations(e.client)).toEqual({});
  });

  test('a slot is freed however the attempt ends: complete, fail, release, cancellation, sleep, a lost lease', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { max_running_per_key: 1 });
    const ids = await enqueueKeyed(e, 7, 'k');
    const ends: [string, (l: { task_id: string; epoch: string; lease_token: string }) => Promise<unknown>][] = [
      ['complete', (l) => e.complete(lease(l))],
      ['fail', (l) => e.fail(lease(l), { type: 'Boom', message: 'boom' }, false)],
      ['release', (l) => e.release(lease(l))],
      ['cancel', async (l) => {
        await e.cancel(l.task_id);
        return e.acknowledgeCancel(lease(l));
      }],
      ['sleep', (l) => e.sleep(lease(l), 0, 'nap', { delayMs: 3_600_000 })],
      ['lost lease', async () => {
        await e.advance(11_000);
        return e.tick();
      }],
    ];
    for (const [how, end] of ends) {
      const [c] = await e.claim('q', { limit: 10 });
      if (c === undefined) throw new Error(`nothing to claim before ${how}`);
      expect(await keyUse(e, 'k'), how).toMatchObject({ inUse: 1 });
      await end(c);
      // The slot is free again, and it went to a held task (a released task is ready again too).
      expect(await keyUse(e, 'k'), how).toMatchObject({ inUse: 0 });
      expect(await i7Violations(e.client), how).toEqual({});
      expect((await e.query<{ n: number }>("select count(*)::int as n from ripresa.tasks where state = 'ready'"))[0]?.n, how).toBeGreaterThan(0);
    }
    expect(ids.length).toBe(7);
  });

  test("the queue's own limit counts every task, and enqueue holds new tasks while it is full or has held tasks", async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { max_running: 2 });
    const ids = await enqueueKeyed(e, 2, null);
    const claimed = await e.claim('q', { limit: 10 });
    expect(claimed).toHaveLength(2);
    // Full: a new task is held at once, outside the ready structure.
    const [late] = await enqueueKeyed(e, 1, null);
    expect(await states(e, [late as string])).toEqual(['held']);
    expect(await keyUse(e, null)).toEqual({ inUse: 2, held: 1, owed: 0, max: 2 });
    await e.complete(lease(claimed[0] as never));
    // The freed slot admitted it; a task enqueued now doesn't overtake it.
    expect(await states(e, [late as string])).toEqual(['ready']);
    const [later] = await enqueueKeyed(e, 1, null);
    expect(await e.claim('q', { limit: 10 })).toMatchObject([{ task_id: late }]);
    expect(await states(e, [later as string])).toEqual(['held']);
    expect(ids).toHaveLength(2);
    expect(await i7Violations(e.client)).toEqual({});
  });

  test('a suspended task gives its slot up, unless the limit keeps slots: then it runs again without counting', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { max_running_per_key: 1 });
    await e.putQueue('kq', { max_running_per_key: 1, keep_slots_per_key: true });
    for (const queue of ['q', 'kq']) {
      const [sleeper, other] = await enqueueKeyed(e, 2, 'k', queue);
      const [c] = await e.claim(queue, { limit: 10 });
      expect(c?.task_id).toBe(sleeper);
      expect((await e.sleep(lease(c as never), 0, 'nap', { delayMs: 1_000 })).status).toBe('suspended');
      const keeps = queue === 'kq';
      expect(await keyUse(e, 'k', queue), queue).toMatchObject({ inUse: keeps ? 1 : 0 });
      expect(await states(e, [other as string]), queue).toEqual([keeps ? 'held' : 'ready']);
      expect(await i7Violations(e.client), queue).toEqual({});
      if (!keeps) continue;
      // Woken, it is claimed with the slot it kept, re-keyed to its new attempt.
      await e.advance(1_000);
      await e.tick();
      const [again] = await e.claim(queue, { limit: 10 });
      expect(again?.task_id).toBe(sleeper);
      expect(await e.query('select epoch::int from ripresa.flow_slots where task_id = $1', [sleeper])).toEqual([{ epoch: 2 }]);
      expect(await keyUse(e, 'k', queue)).toMatchObject({ inUse: 1, held: 1 });
      await e.complete(lease(again as never));
      expect(await states(e, [other as string])).toEqual(['ready']);
      expect(await i7Violations(e.client)).toEqual({});
    }
  });

  test("a lowered limit takes slots back as tasks finish, and a raised one's held tasks are admitted by the next tick", async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { max_running_per_key: 3 });
    const ids = await enqueueKeyed(e, 6, 'k');
    const running = await e.claim('q', { limit: 10 });
    expect(running).toHaveLength(3);
    await e.putQueue('q', { max_running_per_key: 1 });
    expect(await keyUse(e, 'k')).toEqual({ inUse: 3, held: 3, owed: 2, max: 1 });
    expect(await i7Violations(e.client)).toEqual({});
    // Two finishes pay what the limit owes and admit nothing; the third frees a slot.
    await e.complete(lease(running[0] as never));
    await e.complete(lease(running[1] as never));
    expect(await keyUse(e, 'k')).toEqual({ inUse: 1, held: 3, owed: 0, max: 1 });
    await e.complete(lease(running[2] as never));
    expect(await keyUse(e, 'k')).toEqual({ inUse: 0, held: 2, owed: 0, max: 1 });
    expect(await e.claim('q', { limit: 10 })).toHaveLength(1);
    // put_queue locks no task: the new tokens wait for tick's flow job to admit the held tasks.
    await e.putQueue('q', { max_running_per_key: 3 });
    expect(await keyUse(e, 'k')).toEqual({ inUse: 1, held: 2, owed: 0, max: 3 });
    expect((await e.tick()).report.flow).toMatchObject({ admitted: 2 });
    expect(await keyUse(e, 'k')).toEqual({ inUse: 1, held: 0, owed: 0, max: 3 });
    expect(await e.claim('q', { limit: 10 })).toHaveLength(2);
    expect(await i7Violations(e.client)).toEqual({});
    expect(ids).toHaveLength(6);
  });

  test('removing a limit leaves the tasks it held to the next tick, which releases them', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { max_running_per_key: 1 });
    await enqueueKeyed(e, 3, 'k');
    expect(await e.claim('q', { limit: 10 })).toHaveLength(1);
    await e.putQueue('q', { max_running_per_key: null });
    expect((await e.tick()).report.flow).toMatchObject({ admitted: 2 });
    expect(await e.query("select count(*)::int as n from ripresa.tasks where state = 'held'")).toEqual([{ n: 0 }]);
    expect(await e.claim('q', { limit: 10 })).toHaveLength(2);
    expect(await e.query('select count(*)::int as n from ripresa.flow_keys')).toEqual([{ n: 0 }]);
  });

  test("a park that races a free leaves a held task beside a free slot, and tick's flow job admits it", async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { max_running_per_key: 1 });
    const [holderId, waiting] = await enqueueKeyed(e, 2, 'k');
    const [holder] = await e.claim('q', { limit: 1 });
    expect(holder?.task_id).toBe(holderId);
    // A claim parks the waiting task, and before it commits the holder completes: the freed slot
    // can't admit a park it can't see (FlowSlots!NeverStranded).
    const parker = await Engine.open(db);
    await parker.client.query('begin');
    expect(await parker.claim('q', { limit: 1 })).toEqual([]);
    expect(await e.complete(lease(holder as never))).toBe('ok');
    await parker.client.query('commit');
    expect(await states(e, [waiting as string])).toEqual(['held']);
    expect(await keyUse(e, 'k')).toEqual({ inUse: 0, held: 1, owed: 0, max: 1 });
    const { report } = await e.tick();
    expect(report.flow).toMatchObject({ admitted: 1 });
    expect(await e.claim('q', { limit: 1 })).toMatchObject([{ task_id: waiting }]);
    expect(await i7Violations(e.client)).toEqual({});
  });

  test('claimers at REPEATABLE READ and SERIALIZABLE get 40001 for a slot taken under them, never a slot too many', { timeout: 120_000 }, async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { max_running_per_key: 3 });
    const TASKS = 150;
    await enqueueKeyed(e, TASKS, 'k');
    const workers = await Promise.all(Array.from({ length: 6 }, () => Engine.open(db)));
    for (const [i, w] of workers.entries()) {
      await w.query(`set default_transaction_isolation = '${i % 2 === 0 ? 'repeatable read' : 'serializable'}'`);
    }
    let done = 0;
    let retries = 0;
    let maxRunning = 0;
    // A call the SDK reruns on 40001 and 40P01, as the contract says (section 6).
    const rerun = async <T>(call: () => Promise<T>): Promise<T> => {
      for (;;) {
        try {
          return await call();
        } catch (err) {
          const code = (err as { code?: string }).code;
          if (code !== '40001' && code !== '40P01') throw err;
          retries++;
        }
      }
    };
    await Promise.all(workers.map(async (w) => {
      let idle = 0;
      while (done < TASKS && idle < 500) {
        const [c] = await rerun(() => w.claim('q', { limit: 1 }));
        // Nothing claimed, or the give-up row (a burst of parks): claim again later.
        if (c === undefined || c.task_id === null) {
          idle++;
          if (idle % 20 === 0) await rerun(() => w.tick());
          continue;
        }
        idle = 0;
        const [r] = await e.query<{ n: number }>("select count(*)::int as n from ripresa.tasks where state = 'running'");
        maxRunning = Math.max(maxRunning, r?.n ?? 0);
        expect(await rerun(() => w.complete(lease(c)))).toBe('ok');
        done++;
      }
    }));
    expect(done).toBe(TASKS);
    expect(maxRunning).toBeLessThanOrEqual(3);
    expect(await i7Violations(e.client)).toEqual({});
    expect(await keyUse(e, 'k')).toEqual({ inUse: 0, held: 0, owed: 0, max: 3 });
    console.log(`isolation run: ${retries} reruns on 40001 or 40P01`);
  });
});
