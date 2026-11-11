// Result channels (E07): result notifications are opt-in per task (the coordinator's decision
// 4). A watched task that finishes notifies its own channel once, an unwatched one never does,
// and a client that LISTENs, then watches, then reads can't miss the completion (contract,
// "Notifications").

import { expect, test } from '../../fixtures/index.ts';
import { waitUntil } from '../../support/wait.ts';
import { BOOM, Engine, waitUntilBlocked } from '../engine/helpers.ts';
import { countByChannel, Listener, resultChannel } from './helpers.ts';

const WATCHED = { notify_result: true };

test('a watched task that finishes notifies its result channel once, whatever finishes it', async ({ db }) => {
  const e = await Engine.open(db);
  await e.putQueue('q', { default_retry: { kind: 'fixed', delay_ms: 0 }, default_max_attempts: 2 });
  const ids: string[] = [];
  for (let i = 0; i < 6; i++) ids.push(await e.enqueue('q', 'job', { i }, WATCHED));
  const doomed = await e.enqueue('q', 'job', {}, { delay_ms: 60_000, deadlines: { start_ms: 1_000 }, ...WATCHED });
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

  // An unwatched task finishes without a notification.
  const quiet = await e.enqueue('q', 'job', {});
  await listener.listen([await resultChannel(db, quiet)]);
  expect(await e.complete(await e.claimOne('q'))).toBe('ok');
  expect((await e.task(quiet)).state).toBe('succeeded');
  expect(await listener.drain(e.client)).toEqual([]);
  // A bad option is invalid input.
  const err = await e.query("select * from ripresa_v1.enqueue('q', 'job', '{}', '{\"notify_result\": 1}')").catch((error: Error) => error);
  expect(err).toMatchObject({ code: '22023', message: 'options.notify_result: must be true or false' });
});

test('watch_result: LISTEN, watch, read never misses a completion, in either order around the task row lock', async ({ db }) => {
  const client = await Engine.open(db);
  const worker = await Engine.open(db);
  const clientPid = await client.pid();
  const workerPid = await worker.pid();
  const watch = (id: string) => client.one<{ s: string }>('select ripresa_v1.watch_result($1) as s', [id]).then((r) => r.s);
  const read = async (id: string) => (await client.one<{ state: string }>('select state from ripresa_v1.task($1)', [id])).state;

  // The completion holds the task row when the client watches: watch_result waits for it and
  // returns the final state, so the client needs no notification (and gets none).
  const first = await worker.enqueue('q', 'job', {});
  const lease1 = await worker.claimOne('q');
  const listener = await Listener.open(db, [await resultChannel(db, first)]);
  await worker.query('begin');
  expect(await worker.complete(lease1)).toBe('ok');
  const watching = watch(first);
  await waitUntilBlocked(db, clientPid);
  await worker.query('commit');
  expect(await watching).toBe('succeeded');
  expect(await read(first)).toBe('succeeded');
  expect(await listener.drain(worker.client)).toEqual([]);

  // The client watches first, holding the row while the completion waits: the completion then
  // sees the flag and notifies.
  const second = await worker.enqueue('q', 'job', {});
  const lease2 = await worker.claimOne('q');
  await listener.listen([await resultChannel(db, second)]);
  await client.query('begin');
  expect(await watch(second)).toBe('running');
  const completing = worker.complete(lease2);
  await waitUntilBlocked(db, workerPid);
  await client.query('commit');
  expect(await completing).toBe('ok');
  expect(await read(second)).toBe('succeeded');
  expect(await listener.drain(client.client)).toEqual([{ channel: await resultChannel(db, second), payload: '' }]);

  // Watched long before it finishes: the flag stays on the row through a failure, a resume and a
  // second run, and each finish notifies.
  await worker.putQueue('once', { default_max_attempts: 1 });
  const third = await worker.enqueue('once', 'job', {});
  await listener.listen([await resultChannel(db, third)]);
  expect(await watch(third)).toBe('ready');
  expect(await watch(third)).toBe('ready');
  expect((await worker.fail(await worker.claimOne('once'))).status).toBe('failed');
  expect(await listener.drain(client.client)).toEqual([{ channel: await resultChannel(db, third), payload: '' }]);
  expect(await client.one('select ripresa_v1.resume($1) as s', [third])).toEqual({ s: 'resumed' });
  expect(await worker.complete(await worker.claimOne('once'))).toBe('ok');
  expect(await listener.drain(client.client)).toEqual([{ channel: await resultChannel(db, third), payload: '' }]);

  // A final task is returned as it is, unflagged; an unknown one is not_found.
  const done = await worker.enqueue('q', 'job', {});
  expect(await worker.complete(await worker.claimOne('q'))).toBe('ok');
  expect(await watch(done)).toBe('succeeded');
  // Finished, the task is in the finished tables (E17, L2): read over both places.
  expect(await client.one('select notify_result from ripresa_test.tasks where id = $1', [done])).toEqual({ notify_result: false });
  expect(await watch('00000000-0000-7000-8000-000000000000')).toBe('not_found');
  const err = await client.query('select ripresa_v1.watch_result(null)').catch((error: Error) => error);
  expect(err).toMatchObject({ code: '22023', message: 'task_id: must not be null' });
});

test('a client that LISTENs before it reads never misses a completion', async ({ db }) => {
  const e = await Engine.open(db);
  const worker = await db.session();
  const read = async (id: string) =>
    (await e.one<{ state: string }>('select state from ripresa_v1.task($1)', [id])).state;

  // The completion commits while the client is between LISTEN and its read, or after its read:
  // the worker's complete is in flight (uncommitted) when the client subscribes and reads.
  const id = await e.enqueue('q', 'job', {}, WATCHED);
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
  const late = await e.enqueue('q', 'job', {}, WATCHED);
  const lease2 = await e.claimOne('q');
  expect(await read(late)).toBe('running');
  await e.complete(lease2);
  const tooLate = await Listener.open(db, [await resultChannel(db, late)]);
  expect(await tooLate.drain(e.client)).toEqual([]);
});
