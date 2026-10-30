// Slots and E06's waits (contract: "Flow control (E09)" and "Waits, mailboxes and child workflows
// (E06)"): a task that enters waiting (a child wait, a receive) frees its slots unless the limit
// keeps slots, exactly as a sleep does, and takes one again at its next claim; the cascade's
// cancellations end attempts through the same trigger. Each on the queue's own limit and a key's.

import { expect, test } from '../../fixtures/index.ts';
import { Engine } from '../engine/helpers.ts';
import { receive, send, spawn, waitTasks } from '../waits/helpers.ts';
import { i7Violations, keyUse, lease, states } from './helpers.ts';

const KINDS = [
  { kind: 'queue', limit: { max_running: 1 }, keep: { keep_slots: true }, key: null },
  { kind: 'key', limit: { max_running_per_key: 1 }, keep: { keep_slots_per_key: true }, key: 'k' },
] as const;

for (const k of KINDS) {
  const opts = k.key === null ? {} : { concurrency_key: k.key };

  test(`${k.kind} limit: a child wait and a receive free the slot, and the woken task takes one again at its next claim`, async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', k.limit);
    const parent = await e.enqueue('q', 'job', 'parent', opts);
    const p = await e.claimOne('q');
    expect(p.task_id).toBe(parent);
    const child = await spawn(e, lease(p), 0, 'c', 'job', 'child', { queue: 'c' });
    expect((await waitTasks(e, lease(p), 1, 'w', [child.child_id as string])).status).toBe('waiting');
    // Waiting freed the slot: another task runs.
    const other = await e.enqueue('q', 'job', 'other', opts);
    const [b] = await e.claim('q', { limit: 10 });
    expect(b?.task_id).toBe(other);
    expect(await keyUse(e, k.key)).toMatchObject({ inUse: 1, held: 0 });
    // The child finishes: the parent is woken, and its claim parks it behind the running task.
    const c = await e.claimOne('c');
    expect(await e.complete(lease(c))).toBe('ok');
    expect(await states(e, [parent])).toEqual(['ready']);
    expect(await e.claim('q', { limit: 10 })).toEqual([]);
    expect(await states(e, [parent])).toEqual(['held']);
    // A freed slot admits it; its next claim takes the slot.
    expect(await e.complete(lease(b as never))).toBe('ok');
    const again = await e.claimOne('q');
    expect(again.task_id).toBe(parent);
    expect(await keyUse(e, k.key)).toMatchObject({ inUse: 1, held: 0 });
    // A receive frees it too, and a message wakes it to claim again.
    expect((await receive(e, lease(again), 2, 'r', 'go')).status).toBe('waiting');
    expect(await keyUse(e, k.key)).toMatchObject({ inUse: 0 });
    expect((await send(e, parent, 'go', 1)).status).toBeDefined();
    expect((await e.claimOne('q')).task_id).toBe(parent);
    expect(await keyUse(e, k.key)).toMatchObject({ inUse: 1 });
    expect(await i7Violations(e.client)).toEqual({});
  });

  test(`${k.kind} limit with keep_slots: a waiting task keeps its slot and its next claim takes it over`, async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { ...k.limit, ...k.keep });
    const waiter = await e.enqueue('q', 'job', 'waiter', opts);
    const w = await e.claimOne('q');
    expect((await receive(e, lease(w), 0, 'r', 'go')).status).toBe('waiting');
    expect(await keyUse(e, k.key)).toMatchObject({ inUse: 1 });
    const other = await e.enqueue('q', 'job', 'other', opts);
    expect(await e.claim('q', { limit: 10 })).toEqual([]);
    expect(await states(e, [other])).toEqual(['held']);
    expect(await i7Violations(e.client)).toEqual({});
    await send(e, waiter, 'go', 1);
    expect((await e.claimOne('q')).task_id).toBe(waiter);
    expect(await keyUse(e, k.key)).toMatchObject({ inUse: 1, held: 1 });
    expect(await i7Violations(e.client)).toEqual({});
  });

  test(`${k.kind} limit: the cascade's cancellation of a running child frees its slot and admits a held task`, async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', k.limit);
    await e.enqueue('p', 'job', 'parent');
    const p = await e.claimOne('p');
    const child = await spawn(e, lease(p), 0, 'c', 'job', 'child', { queue: 'q', ...opts });
    const c = await e.claimOne('q');
    expect(c.task_id).toBe(child.child_id as string);
    const next = await e.enqueue('q', 'job', 'next', opts);
    expect(await states(e, [next])).toEqual(['held']);
    // The parent fails for good: the cascade asks its running child to cancel, and the child's
    // acknowledgement ends the attempt, which frees the slot and admits the held task.
    await e.fail(lease(p), { type: 'Boom', message: 'boom' }, false);
    await e.tick();
    expect(await e.acknowledgeCancel(lease(c))).toBe('cancelled');
    expect(await states(e, [child.child_id as string, next])).toEqual(['cancelled', 'ready']);
    expect(await keyUse(e, k.key)).toMatchObject({ inUse: 0 });
    expect((await e.claimOne('q')).task_id).toBe(next);
    expect(await i7Violations(e.client)).toEqual({});
  });
}

// The contract's warning (review round 2, follow-up 1; epics/STATUS.md, the coordinator's decision on
// flow control): a parent that keeps its key's slot while it waits for a child of the same key
// stalls the key, the child held behind it for good. The next slice of E09 checks for it.
test("a parent that keeps its key's slot while it waits for a child of the same key stalls the key: the child stays held", async ({ db }) => {
  const e = await Engine.open(db);
  await e.putQueue('q', { max_running_per_key: 1, keep_slots_per_key: true });
  const parent = await e.enqueue('q', 'job', 'parent', { concurrency_key: 'k' });
  const p = await e.claimOne('q');
  const child = (await spawn(e, lease(p), 0, 'c', 'job', 'child', { concurrency_key: 'k' })).child_id as string;
  expect((await waitTasks(e, lease(p), 1, 'w', [child])).status).toBe('waiting');
  expect(await e.claim('q', { limit: 10 })).toEqual([]);
  await e.tick();
  expect(await e.claim('q', { limit: 10 })).toEqual([]);
  expect(await states(e, [parent, child])).toEqual(['waiting', 'held']);
  expect(await keyUse(e, 'k')).toEqual({ inUse: 1, held: 1, owed: 0, max: 1 });
});

// Review round 2, follow-up 3 (FlowSlots' Sweep now models it): once a limit is removed, the flow
// job sweeps the slot a sleeping task kept, but leaves a waiting task's, whose row the calls that
// wake it lock and wait for; the waiting task's next claim drops it, and the job forgets the limit.
test("the flow job sweeps the slot a sleeping task kept of a removed limit, and leaves a waiting task's to its next claim", async ({ db }) => {
  const e = await Engine.open(db);
  await e.putQueue('q', { max_running_per_key: 2, keep_slots_per_key: true });
  const sleeper = await e.enqueue('q', 'job', 'sleeper', { concurrency_key: 'k' });
  const waiter = await e.enqueue('q', 'job', 'waiter', { concurrency_key: 'k' });
  const claimed = await e.claim('q', { limit: 2 });
  const of = (id: string) => lease(claimed.find((c) => c.task_id === id) as never);
  expect((await e.sleep(of(sleeper), 0, 'nap', { delayMs: 600_000 })).status).toBe('suspended');
  expect((await receive(e, of(waiter), 0, 'r', 'go')).status).toBe('waiting');
  const [{ id: key }] = await e.query<{ id: string }>("select id from ripresa.flow_keys where key = 'k'") as [{ id: string }];
  await e.putQueue('q', { max_running_per_key: null });
  await e.tick();
  expect(await e.query('select task_id from ripresa.flow_slots where key_id = $1', [key])).toEqual([{ task_id: waiter }]);
  expect(await e.query('select 1 from ripresa.flow_removed where key_id = $1', [key])).toHaveLength(1);
  await send(e, waiter, 'go', 1);
  expect((await e.claimOne('q')).task_id).toBe(waiter);
  await e.tick();
  expect(await e.query('select 1 from ripresa.flow_slots where key_id = $1', [key])).toEqual([]);
  expect(await e.query('select 1 from ripresa.flow_removed where key_id = $1', [key])).toEqual([]);
});
