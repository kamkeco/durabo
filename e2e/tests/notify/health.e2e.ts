// Listener health and channel discovery (E07): ping_listener checks a listener end to end, and
// queue_channels tells an SDK what to LISTEN on (contract, "Notifications").

import { expect, test } from '../../fixtures/index.ts';
import { waitUntil } from '../../support/wait.ts';
import { Engine } from '../engine/helpers.ts';
import { sqlError } from '../security/helpers.ts';
import { ALL_WAKE_CHANNELS, Listener, resultChannel } from './helpers.ts';

test('a ping reaches the listener that LISTENs on its channel, even with notifications off', async ({ db }) => {
  const listener = await Listener.open(db);
  const other = await Listener.open(db);
  await db.query(`select * from ripresa_v1.configure_notifications(null, '{"wake": false, "results": false}')`);
  const ping = await db.one<{ channel: string; queue_usage: number }>('select * from ripresa_v1.ping_listener($1)', [listener.fence]);
  expect(ping.channel).toBe(listener.fence);
  expect(ping.queue_usage).toBeGreaterThan(-1);
  expect(ping.queue_usage).toBeLessThanOrEqual(0.5);
  await waitUntil(() => (listener.seen.length > 0 ? true : undefined), 'the ping');
  expect(listener.seen).toEqual([{ channel: listener.fence, payload: '' }]);
  // Only the channel pinged: another listener's fence stays quiet.
  expect(await other.drain(db.pool)).toEqual([]);

  // A ping inside a transaction arrives when it commits, never when it rolls back.
  const s = await db.session();
  await s.query('begin');
  await s.query('select ripresa_v1.ping_listener($1)', [other.fence]);
  await s.query('rollback');
  expect(await other.drain(db.pool)).toEqual([]);

  for (const channel of [null, 'ripresa_ping_', 'ripresa_wake_1', 'ripresa_ping_UPPER', `ripresa_ping_${'x'.repeat(49)}`, 'other']) {
    const err = await sqlError(db.query('select ripresa_v1.ping_listener($1)', [channel]));
    expect(err).toMatchObject({ code: '22023', message: 'channel: must match ^ripresa_ping_[a-z0-9_]{1,48}$' });
  }
});

test('queue_channels maps every queue to one of 64 wake shards, in request order', async ({ db }) => {
  const names = Array.from({ length: 1000 }, (_, i) => `tenant-${i}.orders`);
  const rows = await db.query<{ queue: string; channel: string; enabled: boolean }>('select * from ripresa_v1.queue_channels($1)', [names]);
  expect(rows.map((r) => r.queue)).toEqual(names);
  expect(rows.every((r) => r.enabled && /^ripresa_wake_([0-9]|[1-5][0-9]|6[0-3])$/.test(r.channel))).toBe(true);
  const shards = new Set(rows.map((r) => r.channel));
  console.log(`1000 queue names over ${shards.size} of 64 wake shards`);
  expect(shards.size).toBe(64);
  // Names new to it take the shards in turn: 1,000 of them put 15 or 16 on each.
  const perShard = new Map<string, number>();
  for (const r of rows) perShard.set(r.channel, (perShard.get(r.channel) ?? 0) + 1);
  expect(new Set(perShard.values())).toEqual(new Set([15, 16]));
  // Stable: the same name always maps to the same shard, and repeats are answered in place.
  const again = await db.query<{ channel: string }>('select channel from ripresa_v1.queue_channels($1)', [['tenant-7.orders', 'x', 'tenant-7.orders']]);
  expect(again[0]?.channel).toBe(rows[7]?.channel);
  expect(again[2]?.channel).toBe(rows[7]?.channel);
  expect(await db.query('select * from ripresa_v1.queue_channels($1)', [[]])).toEqual([]);

  const cases: [unknown, string][] = [
    [null, 'queues: must be an array of at most 1000 queue names'],
    [[...names, 'one-more'], 'queues: must be an array of at most 1000 queue names'],
    [['ok', 'not ok'], 'queues[1]: must match ^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$'],
    [['ok', null], 'queues[1]: must match ^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$'],
  ];
  for (const [queues, message] of cases) {
    const err = await sqlError(db.query('select * from ripresa_v1.queue_channels($1)', [queues]));
    expect(err).toMatchObject({ code: '22023', message });
  }
  const twoDims = await sqlError(db.query("select * from ripresa_v1.queue_channels('{{a,b},{c,d}}')"));
  expect(twoDims).toMatchObject({ code: '22023', message: 'queues: must be an array of at most 1000 queue names' });
  const noTask = await sqlError(db.query('select * from ripresa_v1.result_channel(null)'));
  expect(noTask).toMatchObject({ code: '22023', message: 'task_id: must not be null' });
});

test('above the notification queue limit nothing is sent, and the work still flows', async ({ db }) => {
  // Filling PostgreSQL's notification queue for real would take gigabytes (8 GB by default, a
  // server-start setting) in a queue that every database on the server shares, other worktrees'
  // suites included. So the limit moves instead: at 0, the queue is always past it.
  await db.query(`create or replace function ripresa.notify_queue_limit() returns double precision
                  language sql immutable parallel safe as $$ select 0::double precision $$`);
  const e = await Engine.open(db);
  const listener = await Listener.open(db, ALL_WAKE_CHANNELS);
  const id = await e.enqueue('q', 'job', {}, { notify_result: true });
  await listener.listen([await resultChannel(db, id)]);
  expect(await e.complete(await e.claimOne('q'))).toBe('ok');
  await e.enqueue('q', 'job', {}, { delay_ms: 1_000 });
  await e.advance(1_000);
  await e.tick();
  // Pings ignore the limit: the drain's fence still arrives, and nothing else does.
  expect(await listener.drain(e.client)).toEqual([]);
  expect((await e.task(id)).state).toBe('succeeded');
  expect(await e.claim('q')).toHaveLength(1);
});
