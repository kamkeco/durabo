// Result channels (E07): a task that finishes notifies its own channel once, and a client that
// LISTENs before it reads the task can't miss the completion (contract, "Notifications").

import { expect, test } from '../../fixtures/index.ts';
import { waitUntil } from '../../support/wait.ts';
import { BOOM, Engine } from '../engine/helpers.ts';
import { countByChannel, Listener, resultChannel } from './helpers.ts';

test('a task that finishes notifies its result channel once, whatever finishes it', async ({ db }) => {
  const e = await Engine.open(db);
  await e.putQueue('q', { default_retry: { kind: 'fixed', delay_ms: 0 }, default_max_attempts: 2 });
  const ids: string[] = [];
  for (let i = 0; i < 6; i++) ids.push(await e.enqueue('q', 'job', { i }));
  const doomed = await e.enqueue('q', 'job', {}, { delay_ms: 60_000, deadlines: { start_ms: 1_000 } });
  const channels = new Map<string, string>();
  for (const id of [...ids, doomed]) channels.set(id, await resultChannel(db, id));
  expect([...channels.values()].every((c) => /^ripresa_result_[0-9a-f]{32}$/.test(c))).toBe(true);
  const listener = await Listener.open(db, channels.values());
  const ch = (id: string | undefined) => channels.get(id ?? '');

  const [a, b, c, d, f, g] = await e.claim('q', { limit: 6 });
  if (!a || !b || !c || !d || !f || !g) throw new Error('expected 6 claims');
  await e.renew([a, b]);
  await e.putCheckpoint(a, 0, 'step', 's', { ok: 1 });
  await e.quarantine(g);
  expect(await listener.drain(e.client)).toEqual([]);

  expect(await e.complete(a, { ok: true })).toBe('ok');
  expect(await listener.drain(e.client)).toEqual([{ channel: ch(a.task_id), payload: '' }]);

  // A retry isn't the end; running out of attempts is.
  expect((await e.fail(b)).status).toBe('retry_scheduled');
  expect(await listener.drain(e.client)).toEqual([]);
  const b2 = await e.claimOne('q');
  expect((await e.fail(b2)).status).toBe('failed');
  expect(await listener.drain(e.client)).toEqual([{ channel: ch(b.task_id), payload: '' }]);

  expect(await e.cancel(c.task_id)).toBe('cancel_requested');
  expect(await listener.drain(e.client)).toEqual([]);
  expect(await e.acknowledgeCancel(c)).toBe('cancelled');
  expect((await e.fail(d, BOOM, false)).status).toBe('failed');
  expect(await e.release(f)).toBe('ok');
  expect(await e.cancel(f.task_id)).toBe('cancelled');
  expect(countByChannel(await listener.drain(e.client))).toEqual({ [ch(c.task_id) ?? '']: 1, [ch(d.task_id) ?? '']: 1, [ch(f.task_id) ?? '']: 1 });

  // tick finishing a task: its start deadline passes before it's ever claimed.
  await e.advance(61_001);
  await e.tick();
  expect((await e.task(doomed)).state).toBe('failed');
  expect(await listener.drain(e.client)).toEqual([{ channel: ch(doomed), payload: '' }]);
});

test('a client that LISTENs before it reads never misses a completion', async ({ db }) => {
  const e = await Engine.open(db);
  const worker = await db.session();
  const read = async (id: string) =>
    (await e.one<{ state: string }>('select state from ripresa_v1.task($1)', [id])).state;

  // The completion commits while the client is between LISTEN and its read, or after its read:
  // the worker's complete is in flight (uncommitted) when the client subscribes and reads.
  const id = await e.enqueue('q', 'job', {});
  const lease = await e.claimOne('q');
  await worker.query('begin');
  await worker.query('select ripresa_v1.complete($1, $2, $3, $4)', [lease.task_id, lease.epoch, lease.lease_token, '{}']);
  const client = await Listener.open(db, [await resultChannel(db, id)]);
  expect(await read(id)).toBe('running');
  await worker.query('commit');
  await waitUntil(() => (client.seen.some((n) => n.channel !== client.fence) ? true : undefined), 'the result notification');
  expect(await read(id)).toBe('succeeded');

  // Why the order matters: a client that reads first and LISTENs after a completion commits in
  // between gets no notification, and would wait for its poll.
  const late = await e.enqueue('q', 'job', {});
  const lease2 = await e.claimOne('q');
  expect(await read(late)).toBe('running');
  await e.complete(lease2);
  const tooLate = await Listener.open(db, [await resultChannel(db, late)]);
  expect(await tooLate.drain(e.client)).toEqual([]);
});
