// Fencing (contract section 3): a worker whose lease is gone changes nothing, even when its call
// was already waiting when another worker took over.

import { expect, test } from '../../fixtures/index.ts';
import { type Claimed, Engine, LEASE_OWNED, WORKER_A, WORKER_B, lost, snapshot, waitUntilBlocked } from './helpers.ts';

/** A task claimed by worker A with a 1 s lease, on a queue that retries at once. */
async function claimedByA(e: Engine) {
  await e.putQueue('q', { default_retry: { kind: 'fixed', delay_ms: 0 } });
  const id = await e.enqueue('q', 'job', {});
  const a = await e.claimOne('q', { leaseMs: 1000 });
  return { id, a };
}

test.describe('fencing', () => {
  for (const [name, call] of LEASE_OWNED) {
    test(`${name} with a lease another worker took over changes nothing`, async ({ db }) => {
      const e = await Engine.open(db);
      const { id, a } = await claimedByA(e);
      await e.advance(1001);
      expect((await e.tick()).report.running).toMatchObject({ reaped: 1 });
      const b = await e.claimOne('q', { worker: WORKER_B });
      expect(b.epoch).toBe('2');

      const before = await snapshot(e, id);
      expect(await call(e, a)).toBe(lost(name));
      expect(await snapshot(e, id)).toEqual(before);
      expect(await e.complete(b, 'b')).toBe('ok');
    });

    // renew never waits for a held row (E03): "renew never waits ..." below.
    if (name === 'renew') continue;
    test(`${name} stalled behind a row lock across a takeover changes nothing`, async ({ db }) => {
      const e = await Engine.open(db);
      const holder = await Engine.open(db);
      const { id, a } = await claimedByA(e);

      // While A's lease is still valid, another session holds the task row.
      await holder.query('begin');
      await holder.query('select 1 from ripresa.tasks where id = $1 for update', [id]);
      const pidA = await e.pid();
      const pending = call(e, a);
      await waitUntilBlocked(db, pidA);

      // In the holder's transaction the lease expires, tick reaps it and worker B claims.
      await holder.advance(1001);
      expect((await holder.tick()).report.running).toMatchObject({ reaped: 1 });
      const b = await holder.claimOne('q', { worker: WORKER_B });
      await holder.query('commit');

      // A's call resumes on B's row and finds its lease gone.
      expect(await pending).toBe(lost(name));
      expect(await holder.task(id)).toMatchObject({ state: 'running', epoch: '2', failures: 0, losses: 1 });
      expect(await holder.attempts(id)).toEqual([
        { epoch: '1', outcome: 'lost', worker_id: WORKER_A },
        { epoch: '2', outcome: 'running', worker_id: WORKER_B },
      ]);
      expect(await holder.checkpoints(id)).toEqual([]);
      expect(await holder.complete(b, 'b')).toBe('ok');
      expect((await holder.task(id)).result).toBe('b');
    });
  }

  test("a stale checkpoint stalled behind the new owner's uncommitted write of the same seq changes nothing", async ({
    db,
  }) => {
    const e = await Engine.open(db);
    const owner = await Engine.open(db);
    const { id, a } = await claimedByA(e);
    await owner.advance(1001);
    await owner.tick();
    const b = await owner.claimOne('q', { worker: WORKER_B });

    await owner.query('begin');
    expect(await owner.putCheckpoint(b, 0, 'step', 's', { ok: 'from-b' })).toEqual({ status: 'stored', value: { ok: 'from-b' } });
    const pidA = await e.pid();
    const pending = e.putCheckpoint(a, 0, 'step', 's', { ok: 'from-a' });
    await waitUntilBlocked(db, pidA);
    await owner.query('commit');

    expect(await pending).toEqual({ status: 'lease_lost', value: null });
    expect(await owner.checkpoints(id)).toEqual([{ seq: 0, kind: 'step', name: 's', value: { ok: 'from-b' } }]);
    const { epoch } = await owner.one<{ epoch: string }>(
      'select epoch from ripresa.checkpoints where task_id = $1 and seq = 0',
      [id],
    );
    expect(epoch).toBe('2');
  });

  test('a checkpoint write stalled behind an uncommitted insert keeps the row, so the takeover waits for it', async ({
    db,
  }) => {
    const e = await Engine.open(db);
    const raw = await Engine.open(db);
    const reaper = await Engine.open(db);
    const { id, a } = await claimedByA(e);

    // A racing writer's uncommitted insert of the same checkpoint (it holds only a key-share lock).
    await raw.query('begin');
    await raw.query(
      `insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at)
       values ($1, 0, 'step', 's', '{"ok": "raw"}', 1, now())`,
      [id],
    );
    // A passes the fence while its lease is valid, then waits on the insert, holding the task row.
    const pidA = await e.pid();
    const pending = e.putCheckpoint(a, 0, 'step', 's', { ok: 'from-a' });
    await waitUntilBlocked(db, pidA);

    // The lease expires, but nobody can take over while A holds the row: tick skips it.
    await reaper.advance(1001);
    expect((await reaper.tick()).report.running).not.toMatchObject({ reaped: 1 });
    expect(await reaper.claim('q', { worker: WORKER_B })).toHaveLength(0);

    await raw.query('rollback');
    // A's write lands under epoch 1, before any takeover.
    expect(await pending).toEqual({ status: 'stored', value: { ok: 'from-a' } });
    expect((await reaper.tick()).report.running).toMatchObject({ reaped: 1 });
    const b = await reaper.claimOne('q', { worker: WORKER_B });
    expect(b.epoch).toBe('2');
    expect(await reaper.putCheckpoint(b, 0, 'step', 's', { ok: 'from-b' })).toEqual({ status: 'exists', value: { ok: 'from-a' } });
    expect(await reaper.checkpoints(id)).toEqual([{ seq: 0, kind: 'step', name: 's', value: { ok: 'from-a' } }]);
  });

  test('an expired lease that tick has not reaped can neither renew nor complete', async ({ db }) => {
    const e = await Engine.open(db);
    const { id, a } = await claimedByA(e);
    await e.advance(999);
    expect((await e.renew([a], 1000))[0]?.status).toBe('ok');
    const renewedUntil = e.now.getTime() + 1000;

    await e.setNow(new Date(renewedUntil));
    // Exactly at expiry the lease is gone, before tick has seen it.
    for (const [name, call] of LEASE_OWNED) {
      expect({ name, status: await call(e, a) }).toEqual({ name, status: lost(name) });
    }
    expect(await e.task(id)).toMatchObject({ state: 'running', epoch: '1', failures: 0, result: null });
    expect(await e.checkpoints(id)).toEqual([]);

    expect((await e.tick()).report.running).toMatchObject({ reaped: 1 });
    expect(await e.task(id)).toMatchObject({ state: 'ready', epoch: '1', failures: 0, losses: 1 });
    expect(await e.attempts(id)).toEqual([{ epoch: '1', outcome: 'lost', worker_id: WORKER_A }]);
  });

  test('renew never waits: a task row another transaction holds is busy and keeps its lease, the rest are renewed, in descending task_id order', async ({ db }) => {
    const e = await Engine.open(db);
    const other = await Engine.open(db);
    await e.enqueue('q', 'job', 'first');
    await e.enqueue('q', 'job', 'second');
    const claimed = await e.claim('q', { limit: 2, leaseMs: 60_000 });
    // UUIDv7 ids sort by creation time: the lower stands for a parent, the higher for its child.
    const [low, high] = [...claimed].sort((x, y) => (x.task_id < y.task_id ? -1 : 1)) as [Claimed, Claimed];
    const expiry = async (id: string) =>
      (await other.query<{ at: Date }>('select expires_at as at from ripresa.leases where task_id = $1', [id]))[0]?.at.getTime();
    const before = await expiry(high.task_id);

    // Another transaction holds the child, as E06's final transition of a child does before it
    // locks the parent. A renew that waited for it would fail on the lock timeout (55P03).
    await other.query('begin');
    await other.query('select 1 from ripresa.tasks where id = $1 for no key update', [high.task_id]);
    await e.query("set lock_timeout = '3s'");
    const renewed = await e.renew([low, high], 30_000);
    await e.query('reset lock_timeout');
    expect(renewed.map((r) => [r.task_id, r.status, r.lease_expires_at === null])).toEqual([
      [high.task_id, 'busy', true],
      [low.task_id, 'ok', false],
    ]);
    // The parent's row is free, so the other transaction goes on to lock it, and nothing deadlocks.
    await other.query('select 1 from ripresa.tasks where id = $1 for no key update', [low.task_id]);
    expect(await expiry(high.task_id)).toBe(before);
    await other.query('rollback');

    // Busy changed nothing: the next renewal renews it.
    expect((await e.renew([high], 30_000)).map((r) => r.status)).toEqual(['ok']);
    expect(await expiry(high.task_id)).not.toBe(before);
    // A task that doesn't exist is still lost, not busy.
    expect((await e.renew([{ ...high, task_id: '00000000-0000-4000-8000-000000000001' }]))[0]?.status).toBe('lost');
  });

  test('a wrong token or epoch is a lost lease even while the lease is valid', async ({ db }) => {
    const e = await Engine.open(db);
    const { id, a } = await claimedByA(e);
    const forged = [
      { ...a, lease_token: '00000000-0000-4000-8000-000000000000' },
      { ...a, epoch: '2' },
      { ...a, task_id: '00000000-0000-4000-8000-000000000001' },
    ];
    for (const lease of forged) {
      for (const [name, call] of LEASE_OWNED) {
        expect({ name, status: await call(e, lease) }).toEqual({ name, status: lost(name) });
      }
    }
    expect(await e.task(id)).toMatchObject({ state: 'running', epoch: '1', failures: 0 });
    expect(await e.complete(a, 'mine')).toBe('ok');
  });
});
