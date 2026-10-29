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
