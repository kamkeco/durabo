// Topics starting `ripresa:` are reserved (contract "Durable AI agents (E22)", agents.md 2.5):
// approvals receive on `ripresa:approval:<name>` and only `decide` may send there, so both forms of
// `send` refuse such a topic with 22023 before writing anything, and the durable form before
// taking its seq. A receive on such a topic stays allowed.

import { expect, test } from '../../fixtures/index.ts';
import { Engine, sqlError } from '../engine/helpers.ts';
import { checkpointAt, mailbox, receive, send, sendDurable, waitRow } from '../waits/helpers.ts';

const RESERVED = ['ripresa:approval:refund', 'ripresa:', 'ripresa:x'];

test.describe('send refuses ripresa: topics', () => {
  test("the producer's send refuses a ripresa: topic with 22023 and stores nothing", async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {});
    for (const topic of RESERVED) {
      const err = await sqlError(send(e, id, topic, { forged: true }));
      expect(err, topic).toMatchObject({ code: '22023', message: expect.stringMatching(/^topic: .*ripresa:/) });
    }
    // Refused before the target is resolved: a missing target gets the same error, not not_found.
    const missing = '00000000-0000-4000-8000-000000000000';
    expect(await sqlError(send(e, missing, 'ripresa:approval:refund', 1))).toMatchObject({ code: '22023' });
    expect(await mailbox(e, id)).toEqual([]);
    // Close relatives of the prefix are ordinary topics.
    for (const topic of ['ripresa', 'Ripresa:x', 'ripresa-x', ' ripresa:x', 'my:ripresa:x']) {
      expect(await send(e, id, topic, topic), topic).toEqual({ status: 'queued', task_id: id });
    }
    expect((await mailbox(e, id)).length).toBe(5);
  });

  test('the durable send refuses a ripresa: topic before taking its seq; the seq stays free', async ({ db }) => {
    const e = await Engine.open(db);
    const target = await e.enqueue('q', 'job', {});
    const sender = await e.enqueue('s', 'job', {});
    const c = await e.claimOne('s');
    for (const topic of RESERVED) {
      const err = await sqlError(sendDurable(e, c, 0, 'n', target, topic, { forged: true }));
      expect(err, topic).toMatchObject({ code: '22023', message: expect.stringMatching(/^topic: /) });
    }
    expect(await checkpointAt(e, sender, 0)).toBeUndefined();
    expect(await mailbox(e, target)).toEqual([]);
    expect(await e.query('select operation, response_status from ripresa.attempts where task_id = $1', [sender])).toEqual([
      { operation: null, response_status: null },
    ]);
    expect((await e.task(sender)).state).toBe('running');
    // The seq is still free: an ordinary send takes it, under the same lease.
    expect(await sendDurable(e, c, 0, 'n', target, 'decision', { ok: 1 })).toEqual({
      status: 'stored',
      value: { task_id: target, delivery: 'queued' },
    });
    expect(await checkpointAt(e, sender, 0)).toMatchObject({ kind: 'send', name: 'n' });
    expect(await mailbox(e, target)).toEqual([{ ok: 1 }]);
  });

  test('a receive on a ripresa: topic still waits, and an ordinary topic is unchanged', async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {});
    const c = await e.claimOne();
    expect(await receive(e, c, 0, 'refund', 'ripresa:approval:refund', 60_000)).toMatchObject({ status: 'waiting', outcome: null });
    expect(await waitRow(e, id)).toMatchObject({ seq: 0, kind: 'receive', topic: 'ripresa:approval:refund' });
    expect((await e.task(id)).state).toBe('waiting');
    // No send can answer it.
    expect(await sqlError(send(e, id, 'ripresa:approval:refund', { decision: 'approve' }))).toMatchObject({ code: '22023' });
    expect((await e.task(id)).state).toBe('waiting');

    const other = await e.enqueue('q', 'job', {});
    const c2 = await e.claimOne();
    expect(c2.task_id).toBe(other);
    expect((await receive(e, c2, 0, 'n', 'approval:refund')).status).toBe('waiting');
    expect(await send(e, other, 'approval:refund', 1)).toEqual({ status: 'delivered', task_id: other });
  });
});
