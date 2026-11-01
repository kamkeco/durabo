// Checkpoints (contract section 5): put_checkpoint writes only steps, whose values are {"ok"} or
// {"error"} envelopes. Every other kind belongs to the engine, written only by its own function,
// and sleep checks the value it reads back.

import { expect, test } from '../../fixtures/index.ts';
import { BOOM, Engine, sqlError } from './helpers.ts';

const ENGINE_KINDS = ['sleep', 'wait', 'spawn', 'send', 'receive', 'patch', 'transaction'];

test.describe('checkpoints', () => {
  test('put_checkpoint writes only steps: every engine-owned kind is rejected and nothing is written', async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {});
    const c = await e.claimOne();
    for (const kind of ENGINE_KINDS) {
      for (const value of [{}, { wake_at: 'tomorrow' }, { wake_at: '2030-01-02T00:00:00Z' }, { ok: 1 }]) {
        const err = await sqlError(e.putCheckpoint(c, 0, kind, 'nap', value));
        expect({ kind, value, code: err?.code, message: err?.message }).toEqual({
          kind,
          value,
          code: '22023',
          message: expect.stringMatching(/^kind: must be step/),
        });
      }
    }
    expect(await e.checkpoints(id)).toEqual([]);
    // So no stored sleep can bypass the database clock: the sleep at seq 0 is the engine's own.
    expect(await e.sleep(c, 0, 'nap', { delayMs: 1000 })).toEqual({
      status: 'suspended',
      wake_at: new Date(e.now.getTime() + 1000),
    });
  });

  test("a step's value is exactly one of {ok} and {error}, checked on write", async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {});
    const c = await e.claimOne();
    const invalid: unknown[] = [
      1,
      'x',
      null,
      [],
      {},
      { value: 1 },
      { ok: 1, extra: 2 },
      { ok: 1, error: BOOM },
      { error: 'boom' },
      { error: { type: 'E' } },
      { error: { type: 'E', message: 5 } },
      { error: { ...BOOM, stack: 'x'.repeat(65_536) } },
      { ok: 9007199254740992 },
    ];
    for (const value of invalid) {
      const err = await sqlError(e.putCheckpoint(c, 0, 'step', 's', value));
      expect({ value, code: err?.code, message: err?.message }).toEqual({
        value,
        code: '22023',
        message: expect.stringMatching(/^value(\.error)?: /),
      });
    }
    const sqlNull = await sqlError(
      e.query("select * from ripresa_v1.put_checkpoint($1, $2, $3, 0, 'step', 's', null)", [c.task_id, c.epoch, c.lease_token]),
    );
    expect(sqlNull?.code).toBe('22023');
    expect(await e.checkpoints(id)).toEqual([]);

    const valid = [{ ok: null }, { ok: { n: 1, list: [1, 'two'] } }, { error: { ...BOOM, stack: 'at f (x.py:1)' } }];
    for (const [seq, value] of valid.entries()) {
      expect(await e.putCheckpoint(c, seq, 'step', `s${seq}`, value)).toEqual({ status: 'stored', value });
    }
    // The first write wins; a replay reads each back as written.
    expect(await e.putCheckpoint(c, 2, 'step', 's2', { ok: 'later' })).toEqual({ status: 'exists', value: valid[2] });
    expect((await e.checkpoints(id)).map((r) => r.value)).toEqual(valid);
  });

  test('a corrupt stored sleep quarantines its task with the reason, rather than raising or waking it at a wrong time', async ({
    db,
    invariants,
  }) => {
    invariants.optOut('stores corrupt sleep checkpoints directly, to see them quarantined', ['I2', 'I4']);
    const e = await Engine.open(db);
    const corrupt: unknown[] = [
      {},
      { wake_at: 'tomorrow' },
      { wake_at: '2030-01-02T00:00:00' },
      { wake_at: 'January 2, 2030 00:00 UTC' },
      { wake_at: 5 },
      { wake_at: 'infinity' },
      { wake_at: '10000-01-01T00:00:00Z' },
      { wake_at: '1969-12-31T23:59:59Z' },
      { wake_at: '2030-01-02T00:00:00Z', extra: 1 },
      'wake',
      [1],
    ];
    /** A task whose seq 0 holds a sleep named nap with this value, as a bug or a manual edit could leave it. */
    const claimedWithStoredSleep = async (value: unknown) => {
      const id = await e.enqueue('q', 'job', {});
      await e.query(
        `insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at)
         values ($1, 0, 'sleep', 'nap', $2, 0, $3)`,
        [id, JSON.stringify(value), e.now],
      );
      const c = await e.claimOne();
      expect(c.task_id).toBe(id);
      return c;
    };

    for (const value of corrupt) {
      const c = await claimedWithStoredSleep(value);
      expect({ value, result: await e.sleep(c, 0, 'nap', { delayMs: 1000 }) }).toEqual({
        value,
        result: { status: 'quarantined', wake_at: null },
      });
      expect({ value, task: await e.task(c.task_id) }).toMatchObject({
        value,
        task: {
          state: 'quarantined',
          failures: 0,
          error: { type: 'corrupt_checkpoint', seq: 0, kind: 'sleep', name: 'nap', message: expect.stringMatching(/^checkpoints\[0\]\.value/) },
        },
      });
      expect(await e.attempts(c.task_id)).toEqual([expect.objectContaining({ outcome: 'quarantined' })]);
      const { leases } = await e.one<{ leases: string }>('select count(*) as leases from ripresa.leases where task_id = $1', [c.task_id]);
      expect(leases).toBe('0');
    }

    // A cancellation that was requested still wins: the task is cancelled, not quarantined.
    const cancelling = await claimedWithStoredSleep({ wake_at: 'tomorrow' });
    expect(await e.cancel(cancelling.task_id)).toBe('cancel_requested');
    expect(await e.sleep(cancelling, 0, 'nap', { delayMs: 1000 })).toEqual({ status: 'cancelled', wake_at: null });

    // A valid stored sleep with an explicit offset wins over the new delay, at that instant.
    const offset = await claimedWithStoredSleep({ wake_at: '2030-01-02T00:00:00+02:00' });
    expect(await e.sleep(offset, 0, 'nap', { delayMs: 1000 })).toEqual({
      status: 'suspended',
      wake_at: new Date('2030-01-01T22:00:00Z'),
    });

    // Tick finds nothing wrong with any of them.
    const { report } = await e.tick();
    for (const job of ['promote', 'running', 'deadlines', 'retention']) {
      expect({ job, quarantined: report[job]?.quarantined ?? 0, errors: report[job]?.errors }).toEqual({ job, quarantined: 0, errors: 0 });
    }
  });

  test("put_checkpoint checks what's stored before returning it: a corrupt checkpoint quarantines the task, on the exists and conflict paths", async ({
    db,
    invariants,
  }) => {
    invariants.optOut('stores corrupt checkpoints directly, to see them quarantined', ['I2', 'I4', 'I8']);
    const e = await Engine.open(db);
    /** A task whose seq 0 holds this checkpoint, as a bug or a manual edit could leave it. */
    const claimedWith = async (kind: string, name: string, value: unknown) => {
      const id = await e.enqueue('q', 'job', {});
      await e.query(
        `insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at)
         values ($1, 0, $2, $3, $4, 0, $5)`,
        [id, kind, name, JSON.stringify(value), e.now],
      );
      const c = await e.claimOne();
      expect(c.task_id).toBe(id);
      return c;
    };
    const corruptSteps: unknown[] = [{}, { ok: 1, extra: 2 }, { error: 'boom' }, { error: { type: 'E' } }, 'x', [1], null, { ok: 9007199254740992 }];
    // [stored kind, stored name, the call's name, corrupt values]: the same kind and name is the
    // exists path; another name or another kind is the conflict path.
    const paths: [string, string, string, unknown[]][] = [
      ['step', 's', 's', corruptSteps],
      ['step', 's', 'other', corruptSteps],
      ['sleep', 's', 's', [{}, { wake_at: 'tomorrow' }, 'wake', { wake_at: '2030-01-02T00:00:00Z', extra: 1 }]],
    ];
    for (const [kind, name, callName, values] of paths) {
      for (const value of values) {
        const what = { kind, name, callName, value };
        const c = await claimedWith(kind, name, value);
        const result = await e.putCheckpoint(c, 0, 'step', callName, { ok: 2 });
        expect({ ...what, result }).toEqual({ ...what, result: { status: 'quarantined', value: null } });
        const error = { type: 'corrupt_checkpoint', seq: 0, kind, name, message: expect.stringMatching(/^checkpoints\[0\]\.value/) };
        expect({ ...what, task: await e.task(c.task_id) }).toMatchObject({ ...what, task: { state: 'quarantined', failures: 0, error } });
        expect({ ...what, attempts: await e.attempts(c.task_id) }).toEqual({ ...what, attempts: [expect.objectContaining({ outcome: 'quarantined' })] });
        const { leases } = await e.one<{ leases: string }>('select count(*) as leases from ripresa.leases where task_id = $1', [c.task_id]);
        expect({ ...what, leases }).toEqual({ ...what, leases: '0' });
        // The quarantine ended the attempt, so it's recorded: a repeat gets it again, another call
        // gets lease_lost, and the lease is gone.
        expect({ ...what, repeat: await e.putCheckpoint(c, 0, 'step', callName, { ok: 2 }) }).toEqual({ ...what, repeat: result });
        expect({ ...what, other: (await e.putCheckpoint(c, 0, 'step', callName, { ok: 3 })).status }).toEqual({ ...what, other: 'lease_lost' });
        expect({ ...what, renew: (await e.renew([c]))[0]?.status }).toEqual({ ...what, renew: 'lost' });
        // The raw read returns what's stored, as it is: SDKs decode it defensively.
        expect({ ...what, raw: (await e.checkpoints(c.task_id)).map((r) => r.value) }).toEqual({ ...what, raw: [value] });
      }
    }

    // The quarantining call is recorded with its arguments, its value included, which a repeat must
    // equal as jsonb: numbers by value, whatever their scale.
    const scaled = await claimedWith('step', 's', {});
    const put = 'select status, value from ripresa_v1.put_checkpoint($1, $2, $3, 0, $4, $5, $6::jsonb)';
    const lease = [scaled.task_id, scaled.epoch, scaled.lease_token];
    const quarantined = { status: 'quarantined', value: null };
    expect(await e.one(put, [...lease, 'step', 's', '{"ok": {"n": [2.50, -0.0, 1.00e1], "s": "1.0"}}'])).toEqual(quarantined);
    expect(await e.one(put, [...lease, 'step', 's', '{"ok": {"s": "1.0", "n": [2.5, 0, 10]}}'])).toEqual(quarantined);
    expect(await e.one(put, [...lease, 'step', 's', '{"ok": {"s": "1", "n": [2.5, 0, 10]}}'])).toEqual({ status: 'lease_lost', value: null });
    expect(await e.one(put, [...lease, 'step', 's', '{"ok": {"s": "1.0", "n": [2.5, 0, 10.5]}}'])).toEqual({ status: 'lease_lost', value: null });

    // Valid stored values are returned as before.
    const valid = await claimedWith('step', 's', { ok: 1 });
    expect(await e.putCheckpoint(valid, 0, 'step', 's', { ok: 2 })).toEqual({ status: 'exists', value: { ok: 1 } });
    expect(await e.putCheckpoint(valid, 0, 'step', 'other', { ok: 2 })).toEqual({ status: 'conflict', value: { ok: 1 } });
    await e.complete(valid);
    const sleeping = await claimedWith('sleep', 'nap', { wake_at: '2030-01-02T00:00:00Z' });
    expect(await e.putCheckpoint(sleeping, 0, 'step', 'nap', { ok: 2 })).toEqual({
      status: 'conflict',
      value: { wake_at: '2030-01-02T00:00:00Z' },
    });
    expect((await e.task(sleeping.task_id)).state).toBe('running');
  });
});
