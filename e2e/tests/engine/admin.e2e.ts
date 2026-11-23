// Cancellation, idempotency keys, durable sleep, quarantine and administrative resume.

import { expect, test } from '../../fixtures/index.ts';
import { Engine, WORKER_A, WORKER_B, snapshot, waitUntilBlocked } from './helpers.ts';

test.describe('cancellation', () => {
  test('pending tasks cancel at once; a running one at its next renewal', async ({ db }) => {
    const e = await Engine.open(db);
    const pending = await e.enqueue('q', 'job', 'pending');
    const later = await e.enqueue('q', 'job', 'later', { delay_ms: 60_000 });
    expect(await e.cancel(pending)).toBe('cancelled');
    expect(await e.cancel(later)).toBe('cancelled');
    expect(await e.task(later)).toMatchObject({ state: 'cancelled', cancel_requested: true });

    const running = await e.enqueue('q', 'job', 'running');
    const c = await e.claimOne();
    expect(c.task_id).toBe(running);
    expect(await e.cancel(running)).toBe('cancel_requested');
    expect(await e.task(running)).toMatchObject({ state: 'running', cancel_requested: true });
    // The lease holder learns at its next renewal, which still renews.
    const [renewed] = await e.renew([c]);
    expect(renewed).toMatchObject({ task_id: running, status: 'cancel_requested' });
    expect(await e.acknowledgeCancel(c)).toBe('cancelled');
    expect(await e.task(running)).toMatchObject({ state: 'cancelled' });
    expect((await e.attempts(running)).map((a) => a.outcome)).toEqual(['cancelled']);

    expect(await e.cancel(running)).toBe('already_finished');
    expect(await e.cancel('00000000-0000-4000-8000-000000000123')).toBe('not_found');
    // The template's own row (migrate_install) aside: the cancels, one per call that changed a task.
    const audit = await e.query<{ action: string; task_id: string }>(
      "select action, task_id from ripresa.audit where action = 'cancel' order by seq",
    );
    expect(audit).toHaveLength(3);
  });

  test('a cancel-requested task ends cancelled when its lease is lost, fails or is released', async ({ db }) => {
    const e = await Engine.open(db);
    const reaped = await e.enqueue('q', 'job', 'reaped');
    const failing = await e.enqueue('q', 'job', 'failing');
    const released = await e.enqueue('q', 'job', 'released');
    const byId = new Map((await e.claim('q', { limit: 3, leaseMs: 5000 })).map((c) => [c.task_id, c]));
    for (const id of [reaped, failing, released]) expect(await e.cancel(id)).toBe('cancel_requested');

    expect((await e.fail(byId.get(failing)!)).status).toBe('cancelled');
    expect(await e.release(byId.get(released)!)).toBe('cancelled');
    await e.advance(5000);
    expect((await e.tick()).report.running).toMatchObject({ reaped: 1 });
    for (const id of [reaped, failing, released]) expect((await e.task(id)).state).toBe('cancelled');
  });
});

test.describe('idempotency keys', () => {
  test('a repeated key returns the original task, scoped to its queue', async ({ db }) => {
    const e = await Engine.open(db);
    const enqueue = (queue: string, key: string, payload: unknown) =>
      e.one<{ task_id: string; created: boolean }>('select * from ripresa_v1.enqueue($1, $2, $3, $4)', [
        queue,
        'job',
        JSON.stringify(payload),
        JSON.stringify({ idempotency_key: key }),
      ]);
    const first = await enqueue('q', 'order-1', 1);
    expect(first.created).toBe(true);
    expect(await enqueue('q', 'order-1', 2)).toEqual({ task_id: first.task_id, created: false });
    const other = await enqueue('other', 'order-1', 3);
    expect(other.created).toBe(true);
    expect(other.task_id).not.toBe(first.task_id);

    // Still reserved after the task finishes.
    expect(await e.complete(await e.claimOne('q'), 'done')).toBe('ok');
    expect(await enqueue('q', 'order-1', 4)).toEqual({ task_id: first.task_id, created: false });
  });

  // E17 B3: finished tasks leave by the row-delete cursor once a retention fence covers them: the
  // first tick past their expiry publishes the fence, the next one's seal settles it and deletes.
  test("the reservation outlives the task's history by the queue's retention", async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { retention_ms: 10_000 });
    const enqueue = () =>
      e.one<{ task_id: string; created: boolean }>(
        "select * from ripresa_v1.enqueue('q', 'job', '{}', '{\"idempotency_key\": \"k\"}')",
      );
    const first = await enqueue();
    expect(await e.complete(await e.claimOne(), 'done')).toBe('ok');

    await e.advance(10_000);
    expect((await e.tick()).report.retention).toMatchObject({ fence_published: true, deleted: 0 });
    expect((await e.tick()).report.retention).toMatchObject({ deleted: 1 });
    expect(await e.query('select * from ripresa_v1.task($1)', [first.task_id])).toHaveLength(0);
    // The history is gone, the key is still reserved.
    expect(await enqueue()).toEqual({ task_id: first.task_id, created: false });

    await e.advance(9999);
    await e.tick();
    expect(await enqueue()).toEqual({ task_id: first.task_id, created: false });
    await e.advance(1);
    expect((await e.tick()).report.retention).toMatchObject({ keys_expired: 1 });
    const again = await enqueue();
    expect(again.created).toBe(true);
    expect(again.task_id).not.toBe(first.task_id);
  });

  /** A key whose task retention deleted and whose reservation has run out, not yet dropped by tick. */
  async function expiredReservation(e: Engine) {
    await e.putQueue('q', { retention_ms: 1000 });
    const enqueue = () =>
      e.one<{ task_id: string; created: boolean }>(
        "select * from ripresa_v1.enqueue('q', 'job', '{}', '{\"idempotency_key\": \"k\"}')",
      );
    const first = await enqueue();
    expect(await e.complete(await e.claimOne(), 'done')).toBe('ok');
    await e.advance(1000);
    expect((await e.tick()).report.retention).toMatchObject({ fence_published: true, deleted: 0 });
    expect((await e.tick()).report.retention).toMatchObject({ deleted: 1 });
    await e.advance(1000);
    const keyed = () =>
      e.query<{ task_id: string; live: boolean }>(
        `select k.task_id, exists (select 1 from ripresa.tasks as t where t.id = k.task_id) as live
         from ripresa.idempotency_keys as k where k.queue = 'q' and k.key = 'k'`,
      );
    expect(await keyed()).toEqual([{ task_id: first.task_id, live: false }]);
    return { first, enqueue, keyed };
  }

  test('an enqueue waiting on an expired reservation that is deleted meanwhile reserves the key once', async ({ db }) => {
    const e = await Engine.open(db);
    const holder = await Engine.open(db);
    const { first, enqueue, keyed } = await expiredReservation(e);

    // The holder locks the expired reservation; the enqueue finds it taken and waits for its lock.
    await holder.query('begin');
    await holder.query("select 1 from ripresa.idempotency_keys where queue = 'q' and key = 'k' for update");
    const pid = await e.pid();
    const pending = enqueue();
    await waitUntilBlocked(db, pid);
    // Then drops it, as tick does with expired reservations, and commits.
    await holder.query("delete from ripresa.idempotency_keys where queue = 'q' and key = 'k'");
    await holder.query('commit');

    const second = await pending;
    expect(second.created).toBe(true);
    expect(second.task_id).not.toBe(first.task_id);
    // Its task holds the reservation, so a repeat finds it rather than creating another.
    expect(await keyed()).toEqual([{ task_id: second.task_id, live: true }]);
    expect(await enqueue()).toEqual({ task_id: second.task_id, created: false });
    const { count } = await e.one<{ count: string }>("select count(*) from ripresa.tasks where idempotency_key = 'k'");
    expect(count).toBe('1');
  });

  test('an enqueue waiting on an expired reservation that another enqueue takes over returns that task', async ({ db }) => {
    const e = await Engine.open(db);
    const other = await Engine.open(db);
    const { enqueue, keyed } = await expiredReservation(e);
    await other.setNow(e.now);

    // Another producer takes the expired reservation over, in a transaction still open.
    await other.query('begin');
    const theirs = await other.one<{ task_id: string; created: boolean }>(
      "select * from ripresa_v1.enqueue('q', 'job', '{}', '{\"idempotency_key\": \"k\"}')",
    );
    expect(theirs.created).toBe(true);
    const pid = await e.pid();
    const pending = enqueue();
    await waitUntilBlocked(db, pid);
    await other.query('commit');

    expect(await pending).toEqual({ task_id: theirs.task_id, created: false });
    expect(await keyed()).toEqual([{ task_id: theirs.task_id, live: true }]);
  });

  test('an enqueue that waited for a reservation while it ran out decides with the time it got the lock', async ({ db }) => {
    // On a virtual clock: retention deletes the task and keeps its key reserved until 2030.
    const e = await Engine.open(db);
    await e.putQueue('q', { retention_ms: 1000 });
    const enqueue = () =>
      e.one<{ task_id: string; created: boolean }>(
        "select * from ripresa_v1.enqueue('q', 'job', '{}', '{\"idempotency_key\": \"k\"}')",
      );
    const first = await enqueue();
    expect(await e.complete(await e.claimOne(), 'done')).toBe('ok');
    await e.advance(1000);
    expect((await e.tick()).report.retention).toMatchObject({ fence_published: true, deleted: 0 });
    expect((await e.tick()).report.retention).toMatchObject({ deleted: 1 });

    // Then on the database's real clock, the reservation is still live, and a holder locks it.
    await e.client.query("select set_config('ripresa.fake_now', '', false)");
    const holder = await Engine.openRealClock(db);
    await holder.query('begin');
    await holder.query("select 1 from ripresa.idempotency_keys where queue = 'q' and key = 'k' for update");
    const pid = await e.pid();
    const pending = enqueue();
    await waitUntilBlocked(db, pid);
    // The reservation now runs out 200 ms after the enqueue started waiting, so the enqueue's
    // statement began while it was live however slowly this runs; the holder commits once it's past.
    await holder.query(
      "update ripresa.idempotency_keys set expires_at = clock_timestamp() + interval '200 milliseconds' where queue = 'q' and key = 'k'",
    );
    for (let past = false; !past; ) {
      past = (
        await holder.one<{ past: boolean }>(
          "select clock_timestamp() > expires_at as past from ripresa.idempotency_keys where queue = 'q' and key = 'k'",
        )
      ).past;
    }
    await holder.query('commit');

    // The enqueue found the reservation run out when it got its lock: it took the key over for a
    // new task, rather than answering with the deleted one.
    const second = await pending;
    expect(second.created).toBe(true);
    expect(second.task_id).not.toBe(first.task_id);
    expect(await e.task(second.task_id)).toMatchObject({ state: 'ready' });
    const keyed = await e.query<{ task_id: string }>("select task_id from ripresa.idempotency_keys where queue = 'q' and key = 'k'");
    expect(keyed).toEqual([{ task_id: second.task_id }]);
  });
});

test.describe('durable sleep', () => {
  test('a sleep wakes at a time from the database clock, and a replay keeps the first wake time', async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {});
    const first = await e.claimOne();
    const wake = new Date(e.now.getTime() + 60_000);
    expect(await e.sleep(first, 0, 'nap', { delayMs: 60_000 })).toEqual({ status: 'suspended', wake_at: wake });
    expect(await e.task(id)).toMatchObject({ state: 'scheduled', run_at: wake });
    expect(await e.checkpoints(id)).toEqual([
      { seq: 0, kind: 'sleep', name: 'nap', value: { wake_at: '2030-01-01T00:01:00.000000Z' } },
    ]);
    // The lease is gone with the suspension.
    expect(await e.complete(first, 'too late')).toBe('lease_lost');

    await e.advance(59_999);
    await e.tick();
    expect(await e.claim()).toHaveLength(0);
    await e.advance(1);
    await e.tick();
    const second = await e.claimOne();
    expect(second.epoch).toBe('2');
    // The replay reaches the same sleep at its stored wake time, which wins: the sleep is over,
    // so it answers elapsed and the attempt goes on.
    expect(await e.sleep(second, 0, 'nap', { delayMs: 60_000 })).toEqual({ status: 'elapsed', wake_at: wake });
    expect((await e.task(id)).state).toBe('running');

    const until = '2030-01-02T00:00:00.000Z';
    expect(await e.sleep(second, 1, 'until', { wakeAt: until })).toEqual({ status: 'suspended', wake_at: new Date(until) });
    // Repeated, as after a lost reply, it gets the same response; any other call is a lost lease.
    expect(await e.sleep(second, 1, 'until', { wakeAt: until })).toEqual({ status: 'suspended', wake_at: new Date(until) });
    expect(await e.sleep(second, 2, 'later', { delayMs: 1 })).toMatchObject({ status: 'lease_lost' });
    expect((await e.attempts(id)).map((a) => a.outcome)).toEqual(['suspended', 'suspended']);
  });

  test('a replayed sleep answers elapsed from its stored wake time on, and suspends until it before; cancellation comes first', async ({
    db,
  }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {});
    const first = await e.claimOne();
    const wake = new Date(e.now.getTime() + 60_000);
    expect(await e.sleep(first, 0, 'nap', { delayMs: 60_000 })).toEqual({ status: 'suspended', wake_at: wake });

    // An operator cancels the sleeping task 1 ms before it wakes, then resumes it. Its replay is
    // before the stored wake time, so it suspends again until that same time, whatever it asks.
    await e.advance(59_999);
    expect(await e.cancel(id)).toBe('cancelled');
    expect((await e.one<{ s: string }>('select ripresa_v1.resume($1) as s', [id])).s).toBe('resumed');
    const resumed = await e.claimOne();
    expect(await e.sleep(resumed, 0, 'nap', { delayMs: 1 })).toEqual({ status: 'suspended', wake_at: wake });
    expect(await e.task(id)).toMatchObject({ state: 'scheduled', run_at: wake });

    // At the wake time the task is due; its replay of the sleep answers elapsed, writes nothing,
    // and the attempt keeps its lease, also when the call is repeated.
    await e.advance(1);
    await e.tick();
    const woken = await e.claimOne();
    const before = await snapshot(e, id);
    for (let i = 0; i < 2; i++) {
      expect(await e.sleep(woken, 0, 'nap', { delayMs: 60_000 })).toEqual({ status: 'elapsed', wake_at: wake });
    }
    expect(await snapshot(e, id)).toEqual(before);
    expect((await e.renew([woken]))[0]?.status).toBe('ok');
    // Another name at that seq is still a conflict.
    expect(await e.sleep(woken, 0, 'other', { delayMs: 1 })).toEqual({ status: 'conflict', wake_at: null });
    expect(await e.complete(woken, 'done')).toBe('ok');
    expect((await e.attempts(id)).map((a) => a.outcome)).toEqual(['suspended', 'suspended', 'succeeded']);

    // A requested cancellation is checked first: the replay cancels the task.
    const other = await e.enqueue('q', 'job', {});
    const sleeper = await e.claimOne();
    expect(await e.sleep(sleeper, 0, 'nap', { delayMs: 0 })).toEqual({ status: 'suspended', wake_at: e.now });
    const replaying = await e.claimOne();
    expect(replaying.task_id).toBe(other);
    expect(await e.cancel(other)).toBe('cancel_requested');
    expect(await e.sleep(replaying, 0, 'nap', { delayMs: 0 })).toEqual({ status: 'cancelled', wake_at: null });
    expect((await e.task(other)).state).toBe('cancelled');
  });

  test('a sleep on a seq that holds another operation is a conflict and changes nothing', async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {});
    const c = await e.claimOne();
    expect((await e.putCheckpoint(c, 0, 'step', 'charge', { ok: 1 })).status).toBe('stored');
    expect(await e.sleep(c, 0, 'nap', { delayMs: 1000 })).toEqual({ status: 'conflict', wake_at: null });
    expect(await e.task(id)).toMatchObject({ state: 'running' });
    expect(await e.complete(c, 'done')).toBe('ok');
  });
});

test.describe('quarantine and resume', () => {
  test('a quarantined task waits for an operator, who resumes it with its checkpoints', async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {}, { max_attempts: 1 });
    const c = await e.claimOne();
    expect((await e.putCheckpoint(c, 0, 'step', 'a', { ok: 1 })).status).toBe('stored');
    expect(await e.putCheckpoint(c, 0, 'step', 'b', { ok: 2 })).toEqual({ status: 'conflict', value: { ok: 1 } });
    const reason = { type: 'Nondeterminism', message: 'seq 0 was step a, now step b' };
    expect(await e.quarantine(c, reason)).toBe('quarantined');
    expect(await e.task(id)).toMatchObject({ state: 'quarantined', error: reason, failures: 0 });
    expect(await e.claim()).toHaveLength(0);
    expect(await e.tick()).toMatchObject({ next_due_at: null });

    const resume = (taskId: string) =>
      e.one<{ s: string }>("select ripresa_v1.resume($1, '{\"on_behalf_of\": \"duy\", \"reason\": \"fixed\"}') as s", [taskId]);
    expect((await resume(id)).s).toBe('resumed');
    expect(await e.task(id)).toMatchObject({ state: 'ready', failures: 0 });
    const again = await e.claimOne('q', { worker: WORKER_B });
    expect(again.epoch).toBe('2');
    expect(await e.checkpoints(id)).toEqual([{ seq: 0, kind: 'step', name: 'a', value: { ok: 1 } }]);
    expect((await resume(id)).s).toBe('not_resumable');
    expect((await resume('00000000-0000-4000-8000-000000000123')).s).toBe('not_found');

    // A failed task resumes with a fresh attempt budget.
    expect((await e.fail(again)).status).toBe('failed');
    expect((await resume(id)).s).toBe('resumed');
    expect(await e.task(id)).toMatchObject({ state: 'ready', failures: 0 });

    const audit = await e.query<{ actor: string; on_behalf_of: string; action: string; details: { from: string } }>(
      "select actor, on_behalf_of, action, details from ripresa.audit where action = 'resume' order by seq",
    );
    expect(audit.map((a) => [a.action, a.on_behalf_of, a.details.from])).toEqual([
      ['resume', 'duy', 'quarantined'],
      ['resume', 'duy', 'failed'],
    ]);
    expect(audit[0]?.actor).toBe('ripresa');
  });

  test('a cancelled task can be resumed too', async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {});
    expect(await e.cancel(id)).toBe('cancelled');
    expect((await e.one<{ s: string }>('select ripresa_v1.resume($1) as s', [id])).s).toBe('resumed');
    expect(await e.task(id)).toMatchObject({ state: 'ready', cancel_requested: false, finished_at: null });
    expect((await e.claimOne()).task_id).toBe(id);
  });
});

test.describe('workers and protocol', () => {
  test('register, heartbeat and drain a worker; the protocol range is 1..1', async ({ db }) => {
    const e = await Engine.open(db);
    expect(await e.one('select * from ripresa_v1.protocol_range()')).toEqual({ min: 1, max: 1 });
    await e.query('select ripresa_v1.register_worker($1, $2)', [
      WORKER_A,
      JSON.stringify({ queues: ['q'], capabilities: [{ task: 'job', version: 1 }], sdk: 'python/0.1', host: 'h', pid: 42 }),
    ]);
    await e.advance(1000);
    await e.query('select ripresa_v1.heartbeat_worker($1, true)', [WORKER_A]);
    const worker = await e.one<{ queues: string[]; draining: boolean; last_seen_at: Date; pid: string }>(
      'select queues, draining, last_seen_at, pid from ripresa.workers where id = $1',
      [WORKER_A],
    );
    expect(worker).toEqual({ queues: ['q'], draining: true, last_seen_at: e.now, pid: '42' });
    const { protocol } = await e.one<{ protocol: number }>('select protocol from ripresa.installation');
    expect(protocol).toBe(1);
  });
});
