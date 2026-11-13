// The switches (E07): notifications off for the installation or for one queue, where their
// commit-time lock costs more than the latency is worth. Work is still found through claim and
// tick's next_due_at (contract, "Notifications").

import { expect, test } from '../../fixtures/index.ts';
import { Engine, waitUntilBlocked } from '../engine/helpers.ts';
import { sqlError } from '../security/helpers.ts';
import { ALL_WAKE_CHANNELS, Listener, resultChannel, wakeChannels } from './helpers.ts';

async function configure(e: Engine, queue: string | null, options: Record<string, unknown>) {
  return e.one<{ queue: string | null; wake: boolean; results: boolean; streams: boolean }>(
    'select * from ripresa_v1.configure_notifications($1, $2)',
    [queue, JSON.stringify(options)],
  );
}

test('notifications off silence every channel, and tick next_due_at still gets the work claimed', async ({ db }) => {
  const e = await Engine.open(db);
  expect(await configure(e, null, { wake: false, results: false, on_behalf_of: 'ops@example.com', reason: 'lock cost' })).toEqual({
    queue: null,
    wake: false,
    results: false,
    streams: true,
  });
  expect(await e.query('select queue, enabled from ripresa_v1.queue_channels($1)', [['q']])).toEqual([{ queue: 'q', enabled: false }]);
  const listener = await Listener.open(db, ALL_WAKE_CHANNELS);

  const now = await e.enqueue('q', 'job', { n: 1 }, { notify_result: true });
  const later = await e.enqueue('q', 'job', { n: 2 }, { delay_ms: 30_000, notify_result: true });
  await listener.listen([await resultChannel(db, now), await resultChannel(db, later)]);
  expect(await e.one('select enabled from ripresa_v1.result_channel($1)', [now])).toEqual({ enabled: false });

  // The worker's loop without notifications: claim what's ready, then sleep until next_due_at.
  const first = await e.claim('q');
  expect(first.map((t) => t.task_id)).toEqual([now]);
  expect(await e.complete(first[0] ?? { task_id: '', epoch: 0, lease_token: '' })).toBe('ok');
  const { next_due_at } = await e.tick();
  expect(next_due_at?.toISOString()).toBe(new Date(e.now.getTime() + 30_000).toISOString());
  expect(await e.claim('q')).toEqual([]);
  await e.setNow(next_due_at ?? e.now);
  await e.tick();
  const second = await e.claim('q');
  expect(second.map((t) => t.task_id)).toEqual([later]);
  expect(await e.complete(second[0] ?? { task_id: '', epoch: 0, lease_token: '' })).toBe('ok');
  expect(await listener.drain(e.client)).toEqual([]);

  // On again: the next enqueue wakes its shard.
  await configure(e, null, { wake: true, results: true });
  await e.enqueue('q', 'job', { n: 3 });
  expect(await listener.drain(e.client)).toEqual([{ channel: (await wakeChannels(db, ['q'])).get('q'), payload: '' }]);

  const audit = await e.query<{ actor: string; on_behalf_of: string | null; details: Record<string, unknown> }>(
    "select actor, on_behalf_of, details from ripresa.audit where action = 'configure_notifications' order by at, id",
  );
  expect(audit).toEqual([
    {
      actor: 'ripresa',
      on_behalf_of: 'ops@example.com',
      details: { queue: null, from: { wake: true, results: true, streams: true }, to: { wake: false, results: false, streams: true }, reason: 'lock cost' },
    },
    {
      actor: 'ripresa',
      on_behalf_of: null,
      details: { queue: null, from: { wake: false, results: false, streams: true }, to: { wake: true, results: true, streams: true }, reason: null },
    },
  ]);
});

test('a queue switch silences only that queue, and only the kind it turns off', async ({ db }) => {
  const e = await Engine.open(db);
  // Two queues in different shards.
  const names = Array.from({ length: 20 }, (_, i) => `queue-${i}`);
  const map = await wakeChannels(db, names);
  const loud = 'queue-0';
  const quiet = names.find((n) => map.get(n) !== map.get(loud)) ?? '';
  expect(await configure(e, quiet, { wake: false })).toEqual({ queue: quiet, wake: false, results: true, streams: true });
  expect(await configure(e, quiet, {})).toEqual({ queue: quiet, wake: false, results: true, streams: true });
  const rows = await e.query('select queue, enabled from ripresa_v1.queue_channels($1)', [[loud, quiet]]);
  expect(rows).toEqual([
    { queue: loud, enabled: true },
    { queue: quiet, enabled: false },
  ]);
  const listener = await Listener.open(db, ALL_WAKE_CHANNELS);

  const q1 = await e.enqueue(quiet, 'job', {}, { notify_result: true });
  const l1 = await e.enqueue(loud, 'job', {}, { notify_result: true });
  expect(await listener.drain(e.client)).toEqual([{ channel: map.get(loud), payload: '' }]);

  // Results stay on for the quiet queue until turned off.
  await listener.listen([await resultChannel(db, q1), await resultChannel(db, l1)]);
  const [tq] = await e.claim(quiet);
  expect(await e.complete(tq ?? { task_id: '', epoch: 0, lease_token: '' })).toBe('ok');
  expect(await listener.drain(e.client)).toEqual([{ channel: await resultChannel(db, q1), payload: '' }]);
  await configure(e, loud, { results: false });
  const [tl] = await e.claim(loud);
  expect(await e.complete(tl ?? { task_id: '', epoch: 0, lease_token: '' })).toBe('ok');
  expect(await listener.drain(e.client)).toEqual([]);
  expect(await e.one('select enabled from ripresa_v1.result_channel($1)', [l1])).toEqual({ enabled: false });

  // The installation switch wins over a queue that's on.
  await configure(e, null, { wake: false });
  await e.enqueue(loud, 'job', {});
  expect(await listener.drain(e.client)).toEqual([]);
});

test('configure_notifications validates its input', async ({ db }) => {
  const cases: [string | null, unknown, string][] = [
    ['bad name', {}, 'queue: must match ^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$'],
    ['*', {}, 'queue: must match ^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$'],
    [null, { wake: 'no' }, 'options.wake: must be true or false'],
    [null, { results: 1 }, 'options.results: must be true or false'],
    [null, { streams: 'off' }, 'options.streams: must be true or false'],
    [null, { shards: 8 }, 'options.shards: is not a known option (known: wake, results, streams, on_behalf_of, reason)'],
    [null, { on_behalf_of: '' }, 'options.on_behalf_of: must be text of 1 to 255 bytes'],
  ];
  for (const [queue, options, message] of cases) {
    const err = await sqlError(db.query('select * from ripresa_v1.configure_notifications($1, $2)', [queue, JSON.stringify(options)]));
    expect(err).toMatchObject({ code: '22023', message });
  }
  expect(await db.query("select * from ripresa.audit where action = 'configure_notifications'")).toEqual([]);
});

test("two first configurations of a scope racing: the second waits, and audits the first one's switches as its predecessor", async ({ db }) => {
  const first = await Engine.open(db);
  const second = await Engine.open(db);
  const pid = await second.pid();
  await first.query('begin');
  await configure(first, 'race-new', { wake: false });
  const pending = configure(second, 'race-new', { results: false });
  await waitUntilBlocked(db, pid);
  await first.query('commit');
  expect(await pending).toEqual({ queue: 'race-new', wake: false, results: false, streams: true });

  const audit = await db.query<{ details: Record<string, unknown> }>(
    "select details from ripresa.audit where action = 'configure_notifications' order by at, id",
  );
  expect(audit.map((a) => [a.details.from, a.details.to])).toEqual([
    [{ wake: true, results: true, streams: true }, { wake: false, results: true, streams: true }],
    [{ wake: false, results: true, streams: true }, { wake: false, results: false, streams: true }],
  ]);
});
