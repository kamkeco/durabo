// A retry after a lost reply (contract section 3, OI-15): a lease-owned call that ended an attempt
// and committed, repeated with the same lease token and arguments, gets its original response
// again, retry_at and wake_at included, and changes nothing. Another operation or other arguments
// get lease_lost, and a repeated response grants no lease.

import { expect, test } from '../../fixtures/index.ts';
import { BOOM, type Claimed, Engine, WORKER_B, snapshot } from './helpers.ts';

/** A task claimed with a 60 s lease, on a queue of its own. */
async function claimed(e: Engine, queue: string, options: Record<string, unknown> = {}): Promise<Claimed> {
  await e.enqueue(queue, 'job', {}, options);
  return e.claimOne(queue, { leaseMs: 60_000 });
}

test.describe('repeated calls', () => {
  test('each call that ends an attempt answers a repeat with its original response, and changes nothing', async ({ db }) => {
    const e = await Engine.open(db);
    const retry = { kind: 'exponential', base_ms: 10_000, jitter: 0.5 };
    // [what, the call, its response, a variant with other arguments or operation]
    const cases: [string, Claimed, () => Promise<unknown>, unknown, () => Promise<unknown>][] = [];
    const add = (what: string, c: Claimed, call: (l: Claimed) => Promise<unknown>, other: (l: Claimed) => Promise<unknown>) =>
      cases.push([what, c, () => call(c), undefined, () => other(c)]);

    add('complete', await claimed(e, 'complete'), (l) => e.complete(l, { n: 1 }), (l) => e.complete(l, { n: 2 }));
    add('fail, retry_scheduled', await claimed(e, 'retry', { retry }), (l) => e.fail(l), (l) => e.fail(l, { ...BOOM, message: 'other' }));
    add('fail, failed', await claimed(e, 'failed', { max_attempts: 1 }), (l) => e.fail(l), (l) => e.fail(l, BOOM, false));
    const cancelled = await claimed(e, 'fail-cancelled');
    await e.cancel(cancelled.task_id);
    add('fail, cancelled', cancelled, (l) => e.fail(l), (l) => e.complete(l, null));
    add('release, ok', await claimed(e, 'release'), (l) => e.release(l), (l) => e.acknowledgeCancel(l));
    const releasing = await claimed(e, 'release-cancelled');
    await e.cancel(releasing.task_id);
    add('release, cancelled', releasing, (l) => e.release(l), (l) => e.acknowledgeCancel(l));
    add('acknowledge_cancel', await claimed(e, 'ack'), (l) => e.acknowledgeCancel(l), (l) => e.release(l));
    add('quarantine', await claimed(e, 'quarantine'), (l) => e.quarantine(l), (l) => e.quarantine(l, { type: 'Other', message: 'm' }));
    add('sleep, delay', await claimed(e, 'sleep'), (l) => e.sleep(l, 0, 'nap', { delayMs: 5000 }), (l) =>
      e.sleep(l, 0, 'nap', { delayMs: 5001 }),
    );
    add('sleep, wake_at', await claimed(e, 'sleep-until'), (l) => e.sleep(l, 3, 'nap', { wakeAt: '2030-02-01T00:00:00Z' }), (l) =>
      e.sleep(l, 3, 'other', { wakeAt: '2030-02-01T00:00:00Z' }),
    );
    const sleeping = await claimed(e, 'sleep-cancelled');
    await e.cancel(sleeping.task_id);
    add('sleep, cancelled', sleeping, (l) => e.sleep(l, 0, 'nap', { delayMs: 5000 }), (l) => e.complete(l, null));

    for (const entry of cases) entry[3] = await entry[2]();
    // Time passes, so a call computed again would answer differently (another jitter, another wake).
    await e.advance(1000);
    for (const [what, c, call, response, other] of cases) {
      expect({ what, response }).not.toMatchObject({ response: 'lease_lost' });
      const before = await snapshot(e, c.task_id);
      expect({ what, repeated: await call() }).toEqual({ what, repeated: response });
      expect({ what, again: await call() }).toEqual({ what, again: response });
      // Other arguments, or another operation, are not a repeat.
      const lost = await other();
      expect({ what, lost: typeof lost === 'string' ? lost : (lost as { status: string }).status }).toEqual({ what, lost: 'lease_lost' });
      // A forged token with the same epoch is not one either.
      expect({ what, forged: await e.complete({ ...c, lease_token: '00000000-0000-4000-8000-000000000000' }, { n: 1 }) }).toEqual({
        what,
        forged: 'lease_lost',
      });
      // And a repeated response grants no lease.
      expect({ what, renew: (await e.renew([c]))[0]?.status }).toEqual({ what, renew: 'lost' });
      expect({ what, put: (await e.putCheckpoint(c, 9, 'step', 's', { ok: 1 })).status }).toEqual({ what, put: 'lease_lost' });
      expect({ what, after: await snapshot(e, c.task_id) }).toEqual({ what, after: before });
    }
  });

  test('a repeat whose arguments are equal as jsonb is the same request: numbers by value, keys in any order', async ({ db }) => {
    const e = await Engine.open(db);
    // The JSON goes as text, as an SDK's codec writes it: 1.0, 1.00e1 and -0.0 keep a scale in
    // jsonb's rendering, yet equal 1, 10 and 0 as jsonb.
    const complete = 'select ripresa_v1.complete($1, $2, $3, $4::jsonb) as s';
    const fail = 'select status as s, retry_at from ripresa_v1.fail($1, $2, $3, $4::jsonb, $5)';
    const quarantine = 'select ripresa_v1.quarantine($1, $2, $3, $4::jsonb) as s';
    const release = 'select ripresa_v1.release($1, $2, $3) as s';
    const sleep = 'select status as s, wake_at from ripresa_v1.sleep($1, $2, $3, 0, $4, $5::timestamptz, null)';
    const big = (fill: string) => JSON.stringify({ list: Array(80_000).fill(fill), n: 1.5 });
    // [operation, its SQL, the first call's arguments after the lease, equal repeats, unequal calls]
    const cases: [string, string, unknown[], unknown[][], unknown[][]][] = [
      [
        'complete',
        complete,
        ['{"n": 1.0, "list": [2.50, -0.0, 1.00e1, -0, 1e2], "obj": {"b": 1, "a": 2}}'],
        [
          ['{"obj": {"a": 2, "b": 1}, "list": [2.5, 0, 10, 0, 100], "n": 1}'],
          ['{"n": 1e0, "list": [25e-1, 0.000, 10.0, -0.0e3, 100.00], "obj": {"a": 2.0, "b": 1}}'],
        ],
        [
          ['{"n": 1.5, "list": [2.5, 0, 10, 0, 100], "obj": {"a": 2, "b": 1}}'],
          ['{"n": "1", "list": [2.5, 0, 10, 0, 100], "obj": {"a": 2, "b": 1}}'],
          ['{"n": 1, "list": [0, 2.5, 10, 0, 100], "obj": {"a": 2, "b": 1}}'],
        ],
      ],
      ['complete, 1 MiB', complete, [big('abcdefgh')], [[big('abcdefgh')]], [[big('abcdefgi')]]],
      [
        'fail',
        fail,
        ['{"type": "E", "message": "m", "data": {"n": 1.0, "e": 1.00e1, "z": -0.0}}', true],
        [['{"data": {"z": 0, "e": 10, "n": 1}, "message": "m", "type": "E"}', true]],
        [
          ['{"type": "E", "message": "m", "data": {"n": 1.01, "e": 10, "z": 0}}', true],
          ['{"type": "E", "message": "m", "data": {"n": 1, "e": 10, "z": 0}}', false],
        ],
      ],
      [
        'quarantine',
        quarantine,
        ['{"type": "Nondeterminism", "message": "m", "seq": 3.0, "diff": [1.10, -0.0, 5e-1]}'],
        [['{"diff": [1.1, 0, 0.5], "seq": 3, "message": "m", "type": "Nondeterminism"}']],
        [['{"type": "Nondeterminism", "message": "m", "seq": 3, "diff": [1.1, 1, 0.5]}']],
      ],
      ['release', release, [], [[]], []],
      [
        // A name that looks like a number with a scale stays a string: "nap 1.0" isn't "nap 1".
        'sleep',
        sleep,
        ['nap 1.0', '2030-02-01T00:00:00Z'],
        [
          ['nap 1.0', '2030-02-01T01:00:00+01:00'],
          ['nap 1.0', '2030-01-31T19:00:00.000000-05:00'],
        ],
        [
          ['nap 1.0', '2030-02-01T00:00:00.001Z'],
          ['nap 1', '2030-02-01T00:00:00Z'],
        ],
      ],
    ];
    for (const [op, text, first, repeats, others] of cases) {
      const c = await claimed(e, op.replace(/\W+/g, '-'));
      const lease = [c.task_id, c.epoch, c.lease_token];
      const response = await e.one(text, [...lease, ...first]);
      expect({ op, response }).not.toMatchObject({ response: { s: 'lease_lost' } });
      const before = await snapshot(e, c.task_id);
      for (const args of repeats) {
        expect({ op, repeat: await e.one(text, [...lease, ...args]) }).toEqual({ op, repeat: response });
      }
      for (const [i, args] of others.entries()) {
        expect({ op, i, other: (await e.one<{ s: string }>(text, [...lease, ...args])).s }).toEqual({ op, i, other: 'lease_lost' });
      }
      expect({ op, after: await snapshot(e, c.task_id) }).toEqual({ op, after: before });
    }
  });

  test("a repeat gets its own attempt's response after the task moved on to a new attempt", async ({ db }) => {
    const e = await Engine.open(db);
    const a = await claimed(e, 'q', { retry: { kind: 'fixed', delay_ms: 0 } });
    const first = await e.fail(a);
    expect(first).toEqual({ status: 'retry_scheduled', retry_at: e.now });
    const b = await e.claimOne('q', { worker: WORKER_B, leaseMs: 60_000 });
    expect(b.epoch).toBe('2');

    // A's repeat answers with epoch 1's response, and leaves B's attempt alone.
    expect(await e.fail(a)).toEqual(first);
    expect(await e.task(a.task_id)).toMatchObject({ state: 'running', epoch: '2', failures: 1 });
    expect(await e.complete(b, 'b')).toBe('ok');
    expect(await e.fail(a)).toEqual(first);
    expect(await e.complete(b, 'b')).toBe('ok');
    expect(await e.complete(b, 'c')).toBe('lease_lost');
  });

  test('an attempt tick ended has no response to repeat', async ({ db }) => {
    const e = await Engine.open(db);
    const a = await claimed(e, 'q', { retry: { kind: 'fixed', delay_ms: 0 } });
    await e.advance(60_000);
    expect((await e.tick()).report.running).toMatchObject({ reaped: 1 });
    expect(await e.fail(a)).toEqual({ status: 'lease_lost', retry_at: null });
    expect(await e.complete(a, null)).toBe('lease_lost');
    const attempts = await e.query('select lease_token, operation, request_hash, response_status from ripresa.attempts');
    expect(attempts).toEqual([{ lease_token: null, operation: null, request_hash: null, response_status: null }]);
  });
});
