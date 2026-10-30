// Wake arming and waits (E06): every way a waiting task becomes claimable (a child finishing, a
// message arriving, a timeout from tick's waits job) is an update of its state to ready, so it
// fires the wake trigger, and the shard's armed worker is woken by the transaction that resolved
// the wait. A worker armed on the parent's shard, serving the parent's queue, is the case that
// matters: nobody else will claim the parent.

import { expect, test } from '../../fixtures/index.ts';
import { Engine } from '../engine/helpers.ts';
import { receive, send, spawn, waitTasks } from '../waits/helpers.ts';
import { ALL_WAKE_CHANNELS, Listener, wakeChannels } from './helpers.ts';
import { WakeListener } from './wake.ts';

const CAPS = [
  { task: 'parent', version: 1 },
  { task: 'child', version: 1 },
];

/** Two queues on different shards: the parents' and the children's. */
async function queues(db: Parameters<typeof wakeChannels>[0]) {
  const names = Array.from({ length: 20 }, (_, i) => `queue-${i}`);
  const map = await wakeChannels(db, names);
  const parents = 'queue-0';
  const children = names.find((n) => map.get(n) !== map.get(parents)) ?? '';
  return { parents, children, channel: map.get(parents) ?? '' };
}

test("a child finishing wakes an armed worker that serves its parent's queue", async ({ db }) => {
  const e = await Engine.open(db);
  const { parents, children, channel } = await queues(db);
  const root = await e.enqueue(parents, 'parent', {});
  const p = await e.claimOne(parents, { caps: CAPS });
  const child = (await spawn(e, p, 0, 'spawn-child', 'child', {}, { queue: children })).child_id ?? '';
  expect(await waitTasks(e, p, 1, 'all', [child])).toMatchObject({ status: 'waiting' });

  // The parent's worker, idle: it serves the parents' queue and sleeps armed on its shard.
  const w = await WakeListener.open(db, [{ queue: parents, capabilities: CAPS }], [channel]);
  expect(await w.arm([channel])).toEqual([{ channel, key: 'arm', state: 'armed' }]);
  const watcher = await Listener.open(db, ALL_WAKE_CHANNELS, { arm: false });

  // Another worker runs the child. Its completion resolves the parent's wait in the same
  // transaction, which wakes the parent's shard, and only it: nobody is armed on the children's.
  const c = await e.claimOne(children, { caps: CAPS });
  expect(await e.complete(c, 'done')).toBe('ok');
  expect((await e.task(root)).state).toBe('ready');
  await w.settle(e.client);
  expect(w.take(channel)).toEqual({ work: true, handover: false });
  expect(await watcher.drain(e.client)).toEqual([{ channel, payload: '' }]);

  // The worker unlocks first, then claims the parent.
  expect(await w.release([channel])).toEqual([]);
  expect((await e.claim(parents, { caps: CAPS })).map((t) => t.task_id)).toEqual([root]);
});

test('a message arriving and a timeout from tick each wake the armed worker of the waiting task', async ({ db }) => {
  const e = await Engine.open(db);
  const { parents, channel } = await queues(db);
  const id = await e.enqueue(parents, 'parent', {});
  const w = await WakeListener.open(db, [{ queue: parents, capabilities: CAPS }], [channel]);
  const wake = async (resolve: () => Promise<unknown>) => {
    expect(await w.arm([channel])).toEqual([{ channel, key: 'arm', state: 'armed' }]);
    await resolve();
    expect((await e.task(id)).state).toBe('ready');
    await w.settle(e.client);
    expect(w.take(channel)).toEqual({ work: true, handover: false });
    expect(await w.release([channel])).toEqual([]);
    return e.claimOne(parents, { caps: CAPS });
  };

  // A receive that waits, resolved by a message.
  let lease = await e.claimOne(parents, { caps: CAPS });
  expect(await receive(e, lease, 0, 'approval', 'decision')).toMatchObject({ status: 'waiting' });
  lease = await wake(() => send(e, id, 'decision', { approved: true }));
  // A receive that waits with a timeout, resolved by tick's waits job.
  expect(await receive(e, lease, 1, 'reminder', 'never', 1_000)).toMatchObject({ status: 'waiting' });
  await e.advance(1_000);
  lease = await wake(() => e.tick());
  expect(lease.task_id).toBe(id);
});
