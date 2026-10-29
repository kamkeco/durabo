// Occurrence keys (ripresa:schedule:...) and headers (ripresa-schedule, ripresa-fire-at) belong to
// the engine: producers can't use keys starting `ripresa:` or header names starting `ripresa-`, at
// any ingress. The schedule's own route checks who holds an occurrence's key, and waits at most
// 10 ms for a lock on it: a key held by a task that isn't the occurrence drops the occurrence
// (recorded), and a key another transaction has locked or is inserting leaves the occurrence due.

import { expect, test } from '../../fixtures/index.ts';
import { Scheduler, sqlError } from './helpers.ts';

const T0 = '2030-01-01T00:00:00.000Z';
const at = (ms: number) => new Date(Date.parse(T0) + ms).toISOString();
const keyOf = (name: string, ms: number) => `ripresa:schedule:${name}@${at(ms).replace('.000Z', '.000000Z')}`;
const every = { every_ms: 1000, queue: 'q', task: 'job' };

test.describe('reserved keys and headers', () => {
  test('producers are refused the ripresa: key prefix and the ripresa- header prefix, and nothing is written', async ({ db }) => {
    const s = await Scheduler.open(db, T0);
    const enqueue = (options: Record<string, unknown>) =>
      sqlError(s.e.query("select * from ripresa_v1.enqueue('q', 'job', '{}', $1)", [JSON.stringify(options)]));
    const refused: [Promise<unknown>, string][] = [
      [enqueue({ idempotency_key: keyOf('nightly', 1000) }), 'options.idempotency_key: keys starting with ripresa: are reserved'],
      [enqueue({ idempotency_key: 'ripresa:' }), 'options.idempotency_key: keys starting with ripresa: are reserved'],
      [enqueue({ headers: { 'ripresa-schedule': 'nightly' } }), 'options.headers: names starting with ripresa- are reserved'],
      [enqueue({ headers: { ok: 'x', 'ripresa-anything': 'x' } }), 'options.headers: names starting with ripresa- are reserved'],
      [
        sqlError(s.e.query('select * from ripresa_v1.enqueue_many($1)', [JSON.stringify([
          { queue: 'q', task: 'job' },
          { queue: 'q', task: 'job', options: { idempotency_key: 'ripresa:x' } },
        ])])),
        'items[1].options.idempotency_key: keys starting with ripresa: are reserved',
      ],
      [sqlError(s.put('nightly', { ...every, options: { headers: { 'ripresa-x': 'y' } } })), 'spec.options.headers: names starting with ripresa- are reserved'],
    ];
    for (const [call, message] of refused) expect(await call).toMatchObject({ code: '22023', message });
    expect(await s.e.query('select count(*)::int as n from ripresa.tasks')).toEqual([{ n: 0 }]);
    // Near misses are a producer's own.
    await s.e.enqueue('q', 'job', {}, { idempotency_key: 'my-ripresa:key', headers: { 'x-ripresa-': 'y', Ripresa: 'z' } });
  });

  test("a key held by a task that isn't the occurrence drops the occurrence, recorded, and the schedule goes on", async ({ db }) => {
    const s = await Scheduler.open(db, T0);
    await s.put('reserved', every);
    await s.put('free', every);
    // As data written before the prefix was reserved: a producer's task holding the occurrence's key.
    const other = await s.e.enqueue('q', 'other', {}, { idempotency_key: 'legacy' });
    await s.e.query('update ripresa.idempotency_keys set key = $1 where key = $2', [keyOf('reserved', 1000), 'legacy']);
    await s.e.query('update ripresa.tasks set idempotency_key = $1 where id = $2', [keyOf('reserved', 1000), other]);

    await s.setNow(at(1000));
    expect((await s.tick()).report).toMatchObject({ fired: 1, existed: 0, dropped: 1, quarantined: 0, errors: 0 });
    expect(await s.get('reserved')).toMatchObject({ state: 'active', dropped: '1', fired: '0', last_task_id: null, next_fire_at: new Date(at(2000)) });
    expect(await s.fired('free')).toEqual([at(1000)]);
    const errors = await s.e.query<{ task_id: string; message: string }>("select task_id, message from ripresa.maintenance_errors where job = 'schedules'");
    expect(errors).toEqual([{ task_id: other, message: expect.stringContaining(`schedule reserved: the key of its occurrence at ${at(1000).replace('.000Z', '.000000Z')} is held by task ${other}`) }]);

    await s.setNow(at(2000));
    expect((await s.tick()).report).toMatchObject({ fired: 2, dropped: 0 });
    expect(await s.fired('reserved')).toEqual([at(2000)]);
  });

  test("firing never waits for a lock on an occurrence's key: the occurrence stays due until it is free", async ({ db, sessions }) => {
    const s = await Scheduler.open(db, T0);
    await s.put('held', every);
    await s.put('free', every);
    await s.setNow(at(1000));
    expect((await s.tick()).report).toMatchObject({ fired: 2 });
    // As after restoring an old copy of the schedule: its first fire time is due again, while
    // another transaction (retention, a resume) holds the key's reservation.
    await s.e.query("update ripresa.schedules set next_fire_at = $1, due_at = $1 where name = 'held'", [at(1000)]);
    const holder = await sessions.holding('holder', 'select 1 from ripresa.idempotency_keys where key = $1 for update', [keyOf('held', 1000)]);
    await s.e.query("set statement_timeout = '10s'"); // a wait would fail the tick, not hang the test

    await s.setNow(at(2000));
    const { report, next_due_at } = await s.tick();
    expect(report).toMatchObject({ fired: 1, contended: 1, quarantined: 0, errors: 0 });
    expect(await s.get('held')).toMatchObject({ state: 'active', next_fire_at: new Date(at(1000)) });
    expect(next_due_at).toEqual(new Date(at(3000)));
    await holder.commit();

    await s.setNow(at(3000));
    expect((await s.tick()).report).toMatchObject({ existed: 1, contended: 0 });
    expect(await s.fired('held')).toEqual([at(1000), at(2000), at(3000)]);
  });

  test("and at most 10 ms for a writer inserting an occurrence's key by hand: the occurrence stays due until that transaction ends", async ({ db, sessions }) => {
    const s = await Scheduler.open(db, T0);
    await s.put('held', every);
    await s.put('free', every);
    // The reservation isn't committed, so the NOWAIT probe can't see it, but the key's unique
    // index makes the occurrence's own reservation wait for the writer's transaction.
    const writer = await sessions.holding(
      'writer',
      "insert into ripresa.idempotency_keys (queue, key, task_id, created_at) values ('q', $1, gen_random_uuid(), now())",
      [keyOf('held', 1000)],
    );
    await s.e.query("set statement_timeout = '10s'"); // a wait would fail the tick, not hang the test

    await s.setNow(at(1000));
    const { report, next_due_at } = await s.tick();
    expect(report).toMatchObject({ fired: 1, contended: 1, quarantined: 0, errors: 0 });
    expect(await s.get('held')).toMatchObject({ state: 'active', fired: '0', next_fire_at: new Date(at(1000)) });
    expect(next_due_at).toEqual(new Date(at(2000)));
    await writer.rollback();

    await s.setNow(at(2000));
    expect((await s.tick()).report).toMatchObject({ fired: 3, contended: 0 });
    expect(await s.fired('held')).toEqual([at(1000), at(2000)]);
  });
});
