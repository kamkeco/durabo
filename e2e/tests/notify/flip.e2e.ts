// A wake-up suppressed early in a transaction must not suppress the transaction's later ones
// (review finding 1): only a shard whose wake-up was actually sent is marked, so a switch turned on,
// or a notification queue that drained, between two enqueues of one transaction still wakes the
// shard at commit. The switch and the limit change in an independent session, as an administrator
// would change them.

import { expect, test } from '../../fixtures/index.ts';
import { Engine } from '../engine/helpers.ts';
import { ALL_WAKE_CHANNELS, Listener, wakeChannels } from './helpers.ts';

async function configure(e: Engine, queue: string | null, options: Record<string, unknown>) {
  return e.one('select * from ripresa_v1.configure_notifications($1, $2)', [queue, JSON.stringify(options)]);
}

async function setLimit(e: Engine, limit: number) {
  await e.query(`create or replace function ripresa.notify_queue_limit() returns double precision
                 language sql immutable parallel safe as $$ select ${limit}::double precision $$`);
}

for (const scope of [null, 'q'] as const) {
  // The queue switch was never the bug: that case is a positive control, the installation's the regression test.
  test(`${scope === null ? '' : 'positive control: '}wake-ups turned on (${scope === null ? 'installation' : 'queue'} switch) in the middle of a transaction wake the shard at its commit`, async ({ db }) => {
    const producer = await Engine.open(db);
    const admin = await Engine.open(db);
    const listener = await Listener.open(db, ALL_WAKE_CHANNELS);
    const channel = (await wakeChannels(db, ['q'])).get('q');
    await configure(admin, scope, { wake: false });

    // Off for the whole transaction: nothing.
    await producer.query('begin');
    await producer.enqueue('q', 'job', { n: 1 });
    await producer.enqueue('q', 'job', { n: 2 });
    await producer.query('commit');
    expect(await listener.drain(admin.client)).toEqual([]);

    // Off at the first enqueue, on at the second: one wake-up.
    await producer.query('begin');
    await producer.enqueue('q', 'job', { n: 3 });
    await configure(admin, scope, { wake: true });
    expect(await producer.one('select enabled from ripresa_v1.queue_channels($1)', [['q']])).toEqual({ enabled: true });
    await producer.enqueue('q', 'job', { n: 4 });
    await producer.query('commit');
    expect(await listener.drain(admin.client)).toEqual([{ channel, payload: '' }]);

    // The same through the update trigger: a suppressed enqueue, then a release once it's on.
    await configure(admin, scope, { wake: false });
    const lease = await producer.claimOne('q');
    await producer.query('begin');
    await producer.enqueue('q', 'job', { n: 5 });
    await configure(admin, scope, { wake: true });
    expect(await producer.release(lease)).toBe('ok');
    await producer.query('commit');
    expect(await listener.drain(admin.client)).toEqual([{ channel, payload: '' }]);
  });
}

test('a notification queue that drains in the middle of a transaction gets the shard its wake-up at commit', async ({ db }) => {
  const producer = await Engine.open(db);
  const admin = await Engine.open(db);
  const listener = await Listener.open(db, ALL_WAKE_CHANNELS);
  const channel = (await wakeChannels(db, ['q'])).get('q');
  try {
    // At a limit of 0 the queue is always past it (see health.e2e.ts for why the limit moves).
    await setLimit(admin, 0);
    await producer.query('begin');
    await producer.enqueue('q', 'job', { n: 1 });
    await setLimit(admin, 0.5);
    await producer.enqueue('q', 'job', { n: 2 });
    await producer.query('commit');
    expect(await listener.drain(admin.client)).toEqual([{ channel, payload: '' }]);

    // And a batch: suppressed rows of one statement don't stop the next statement's.
    await setLimit(admin, 0);
    await producer.query('begin');
    const items = Array.from({ length: 10 }, (_, i) => ({ queue: 'q', task: 'job', payload: { i } }));
    expect(await producer.query('select * from ripresa_v1.enqueue_many($1)', [JSON.stringify(items)])).toHaveLength(10);
    await setLimit(admin, 0.5);
    expect(await producer.query('select * from ripresa_v1.enqueue_many($1)', [JSON.stringify(items)])).toHaveLength(10);
    await producer.query('commit');
    expect(await listener.drain(admin.client)).toEqual([{ channel, payload: '' }]);
  } finally {
    await setLimit(admin, 0.5);
  }
});
