import { expect, test } from '../../fixtures/index.ts';
import { INVARIANTS } from '../../support/invariant-catalog.ts';
import { overBothPlaces } from '../../support/invariants.ts';
import { Engine, sqlError } from '../engine/helpers.ts';
import { checkpointAt, mailbox, receive, send, sendDurable, waitRow } from './helpers.ts';

test.describe('mailboxes', () => {
  test('a message sent before anyone waits is kept, and receive takes it without suspending', async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {});
    expect(await send(e, id, 'decision', { approved: true })).toEqual({ status: 'queued', task_id: id });
    expect(await mailbox(e, id)).toEqual([{ approved: true }]);

    const c = await e.claimOne();
    const r = await receive(e, c, 0, 'approval', 'decision', 60_000);
    expect(r).toMatchObject({ status: 'resolved', outcome: { outcome: 'value', value: { approved: true } } });
    expect((await e.task(id)).state).toBe('running');
    expect(await mailbox(e, id)).toEqual([]);
    expect(await checkpointAt(e, id, 0)).toEqual({
      kind: 'receive',
      name: 'approval',
      value: { outcome: 'value', value: { approved: true } },
    });

    // A replay of the same seq gets the same message, and takes nothing else.
    await send(e, id, 'decision', { approved: false });
    const again = await receive(e, c, 0, 'approval', 'decision', 60_000);
    expect(again).toMatchObject({ status: 'exists', outcome: { outcome: 'value', value: { approved: true } } });
    expect(await mailbox(e, id)).toEqual([{ approved: false }]);
  });

  test('receive with nothing queued suspends the task, gives up its lease, and a send wakes it', async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {});
    const c = await e.claimOne();
    const r = await receive(e, c, 0, 'approval', 'decision');
    expect(r).toEqual({ status: 'waiting', outcome: null, deadline_at: null });
    expect((await e.task(id)).state).toBe('waiting');
    expect(await e.query('select * from ripresa.leases where task_id = $1', [id])).toEqual([]);
    expect(await e.attempts(id)).toEqual([expect.objectContaining({ epoch: '1', outcome: 'waiting' })]);
    expect(await waitRow(e, id)).toMatchObject({ seq: 0, kind: 'receive', topic: 'decision' });
    // The old lease is dead.
    expect(await e.complete(c)).toBe('lease_lost');

    // A message on another topic doesn't wake it.
    expect((await send(e, id, 'other', 1)).status).toBe('queued');
    expect((await e.task(id)).state).toBe('waiting');

    expect((await send(e, id, 'decision', { approved: true })).status).toBe('delivered');
    const t = await e.task(id);
    expect(t.state).toBe('ready');
    expect(t.run_at).toEqual(e.now);
    expect(await waitRow(e, id)).toBeUndefined();
    expect(await mailbox(e, id, 'decision')).toEqual([]);
    expect(await checkpointAt(e, id, 0)).toMatchObject({ value: { outcome: 'value', value: { approved: true } } });

    const c2 = await e.claimOne();
    expect(c2.epoch).toBe('2');
    expect(await receive(e, c2, 0, 'approval', 'decision')).toMatchObject({
      status: 'exists',
      outcome: { outcome: 'value', value: { approved: true } },
    });
    expect(await e.complete(c2, 'done')).toBe('ok');
  });

  test('messages queue in send order per task and topic, and each receive takes the oldest', async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {});
    await send(e, id, 'a', { n: 1 });
    await send(e, id, 'b', { n: 'b1' });
    await send(e, id, 'a', { n: 2 });
    await send(e, id, 'a', { n: 3 });
    const c = await e.claimOne();
    const got = [];
    for (let seq = 0; seq < 3; seq++) got.push((await receive(e, c, seq, `r${seq}`, 'a')).outcome);
    expect(got).toEqual([1, 2, 3].map((n) => ({ outcome: 'value', value: { n } })));
    expect(await mailbox(e, id)).toEqual([{ n: 'b1' }]);
  });

  test('a JSON null message and a timeout are distinguishable', async ({ db }) => {
    const e = await Engine.open(db);
    const a = await e.enqueue('q', 'job', { n: 'a' });
    const b = await e.enqueue('q', 'job', { n: 'b' });
    const [ca, cb] = await e.claim('q', { limit: 2 });
    expect((await receive(e, ca!, 0, 'maybe', 'maybe-null', 30_000)).status).toBe('waiting');
    expect((await receive(e, cb!, 0, 'maybe', 'maybe-null', 1_000)).status).toBe('waiting');
    expect((await send(e, a, 'maybe-null', null)).status).toBe('delivered');
    await e.advance(1_000);
    expect((await e.tick(60_000)).report.waits).toMatchObject({ resolved: 1 });
    expect((await checkpointAt(e, a, 0))?.value).toEqual({ outcome: 'value', value: null });
    expect((await checkpointAt(e, b, 0))?.value).toEqual({ outcome: 'timeout' });
    // A timeout of 0 polls: no message, so it resolves as a timeout at once, keeping the lease.
    const c = await e.enqueue('poll', 'job', {});
    const cc = await e.claimOne('poll');
    expect(cc.task_id).toBe(c);
    expect(await receive(e, cc, 0, 'poll', 'nothing', 0)).toMatchObject({ status: 'resolved', outcome: { outcome: 'timeout' } });
    expect((await e.task(c)).state).toBe('running');
  });

  test('send reaches a task by queue and idempotency key, so a webhook finds its workflow', async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('orders', 'job', {}, { idempotency_key: 'order-42' });
    const c = await e.claimOne('orders');
    expect((await receive(e, c, 0, 'paid', 'payment')).status).toBe('waiting');
    expect(await send(e, { queue: 'orders', idempotency_key: 'order-42' }, 'payment', { ok: true })).toEqual({
      status: 'delivered',
      task_id: id,
    });
    expect(await send(e, { queue: 'orders', idempotency_key: 'order-43' }, 'payment', {})).toEqual({
      status: 'not_found',
      task_id: null,
    });
    expect(await send(e, { queue: 'other', idempotency_key: 'order-42' }, 'payment', {})).toMatchObject({ status: 'not_found' });
    expect(await send(e, '00000000-0000-4000-8000-000000000000', 'payment', {})).toMatchObject({ status: 'not_found' });

    // A finished task stores nothing.
    const c2 = await e.claimOne('orders');
    expect(await e.complete(c2)).toBe('ok');
    expect(await send(e, id, 'payment', { late: true })).toEqual({ status: 'finished', task_id: id });
    expect(await mailbox(e, id)).toEqual([]);
  });

  test('a send from inside a workflow is a durable operation, so a replay does not send twice', async ({ db }) => {
    const e = await Engine.open(db);
    const target = await e.enqueue('q', 'job', { role: 'target' });
    const sender = await e.enqueue('q', 'job', { role: 'sender' });
    const [, cs] = await e.claim('q', { limit: 2 });
    expect(cs!.task_id).toBe(sender);
    const first = await sendDurable(e, cs!, 0, 'notify', target, 'hello', { from: 'sender' });
    expect(first).toEqual({ status: 'stored', value: { task_id: target, delivery: 'queued' } });
    const replay = await sendDurable(e, cs!, 0, 'notify', target, 'hello', { from: 'sender' });
    expect(replay).toEqual({ status: 'exists', value: { task_id: target, delivery: 'queued' } });
    expect(await mailbox(e, target)).toEqual([{ from: 'sender' }]);
    expect(await e.query('select sender_id from ripresa.messages where task_id = $1', [target])).toEqual([{ sender_id: sender }]);
    expect(await checkpointAt(e, sender, 0)).toMatchObject({ kind: 'send', name: 'notify' });
    // Another kind or name at that seq has diverged.
    expect((await sendDurable(e, cs!, 0, 'other', target, 'hello', {})).status).toBe('conflict');
    expect((await receive(e, cs!, 0, 'notify', 'hello')).status).toBe('conflict');
    expect(await mailbox(e, target)).toEqual([{ from: 'sender' }]);
    // A stale lease sends nothing.
    await e.release(cs!);
    expect((await sendDurable(e, cs!, 1, 'again', target, 'hello', {})).status).toBe('lease_lost');
    expect(await mailbox(e, target)).toHaveLength(1);
  });

  test('cancelling a waiting task resolves its wait as cancelled; a receive with a cancel pending cancels', async ({ db }) => {
    const e = await Engine.open(db);
    const a = await e.enqueue('q', 'job', {});
    const ca = await e.claimOne();
    await receive(e, ca, 0, 'approval', 'decision');
    expect(await e.cancel(a)).toBe('cancelled');
    expect(await waitRow(e, a)).toBeUndefined();
    expect((await checkpointAt(e, a, 0))?.value).toEqual({ outcome: 'cancelled' });
    expect((await send(e, a, 'decision', {})).status).toBe('finished');

    const b = await e.enqueue('q', 'job', {});
    const cb = await e.claimOne();
    await send(e, b, 'decision', { approved: true });
    expect(await e.cancel(b)).toBe('cancel_requested');
    expect(await receive(e, cb, 0, 'approval', 'decision')).toMatchObject({
      status: 'cancelled',
      outcome: { outcome: 'cancelled' },
    });
    expect((await e.task(b)).state).toBe('cancelled');
    expect(await e.attempts(b)).toEqual([expect.objectContaining({ outcome: 'cancelled' })]);
    // The message wasn't taken.
    expect(await mailbox(e, b)).toEqual([{ approved: true }]);
  });

  test('send and receive validate their input before locking anything', async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {});
    const c = await e.claimOne();
    const cases: Array<[() => Promise<unknown>, RegExp]> = [
      [() => send(e, id, '', {}), /^topic: /],
      [() => send(e, { task_id: id, queue: 'q', idempotency_key: 'k' } as never, 't', {}), /^target: /],
      [() => send(e, { queue: 'q' } as never, 't', {}), /^target\.idempotency_key: /],
      [() => send(e, { task_id: 'nope' } as never, 't', {}), /^target\.task_id: /],
      [() => e.query("select ripresa_v1.send('{\"task_id\": null, \"x\": 1}'::jsonb, 't', '{}')"), /^target\.x: /],
      [() => send(e, id, 't', { n: 2 ** 60 }), /^payload/],
      [() => receive(e, c, 0, 'n', 't', -1), /^timeout_ms: /],
      [() => receive(e, c, -1, 'n', 't'), /^seq: /],
      [() => receive(e, c, 0, '', 't'), /^name: /],
      [() => receive(e, c, 0, 'n', 'x'.repeat(256)), /^topic: /],
    ];
    for (const [call, message] of cases) {
      const err = await sqlError(call());
      expect(err?.code).toBe('22023');
      expect(err?.message).toMatch(message);
    }
    expect((await e.task(id)).state).toBe('running');
    expect(await mailbox(e, id)).toEqual([]);
  });

  test("a resolved wait's registration keeps its seq and name on the attempt, so I2r catches a resolver row at another seq or under another name", async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {});
    const c = await e.claimOne();
    expect((await receive(e, c, 3, 'approval', 'decision')).status).toBe('waiting');
    expect((await send(e, id, 'decision', 1)).status).toBe('delivered');
    expect(await waitRow(e, id)).toBeUndefined();
    // The wait row is gone; the attempt that ended waiting keeps what it registered.
    expect(await e.query('select epoch::text, outcome, wait_seq, wait_name from ripresa.attempts where task_id = $1', [id])).toEqual([
      { epoch: '1', outcome: 'waiting', wait_seq: 3, wait_name: 'approval' },
    ]);

    const i2r = INVARIANTS.find((inv) => inv.id === 'I2r');
    if (!i2r) throw new Error('no I2r in the catalog');
    const queries = typeof i2r.violations === 'string' ? [i2r.violations] : [...i2r.violations];
    const violations = async () => (await Promise.all(queries.map((q) => e.query(`select * from (${q}) as v where v.task_id = $1`, [id])))).flat();
    expect(await violations()).toEqual([]);
    for (const corrupt of ["set seq = 7 where task_id = $1 and seq = 3", "set name = 'other' where task_id = $1 and seq = 3"]) {
      await e.query('begin');
      await e.query(`update ripresa.checkpoints ${corrupt}`, [id]);
      expect({ corrupt, rows: (await violations()).length }).toEqual({ corrupt, rows: 1 });
      await e.query('rollback');
    }
    expect(await violations()).toEqual([]);

    // Once the task finishes into a bucket, its attempts move with it to the history layout's twins
    // (E17; without a bucket it goes to the overflow table with its history left live): the moved
    // attempt keeps its seq and name, and I2r, read over both places, still holds.
    await e.query('select ripresa.history_ensure_buckets(ripresa.now())');
    const again = await e.claimOne();
    expect(await e.complete(again, null)).toBe('ok');
    expect(await e.query('select place from ripresa_test.tasks where id = $1', [id])).toEqual([{ place: 'bucket' }]);
    expect(await e.query('select finished, epoch::text, outcome, wait_seq, wait_name from ripresa_test.attempts where task_id = $1 order by epoch', [id])).toEqual([
      { finished: true, epoch: '1', outcome: 'waiting', wait_seq: 3, wait_name: 'approval' },
      { finished: true, epoch: '2', outcome: 'succeeded', wait_seq: null, wait_name: null },
    ]);
    const both = queries.map((q) => overBothPlaces(q, ['tasks', 'attempts', 'checkpoints']));
    expect((await Promise.all(both.map((q) => e.query(`select * from (${q}) as v where v.task_id = $1`, [id])))).flat()).toEqual([]);
  });
});
