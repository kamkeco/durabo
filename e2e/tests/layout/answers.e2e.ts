// What a call answers about a finished task over the history layout (E17, L2, the build's item 2):
// send, cancel and resume find a moved task by one statement over both places (P1, LeaseCall, review
// F13: 070_history.sql's history_place), the public task read reads both places, and a claim's
// parent probe (200_claim.sql) reads a moved parent as gone, as a deleted one, so it fails a child
// past its deadline instead of leaving it to tick.

import { expect, test } from '../../fixtures/index.ts';
import { CAPS, Engine } from '../engine/helpers.ts';
import { buckets, place, running } from './helpers.ts';

test.describe('answers about a moved task', () => {
  test('send answers finished, cancel already_finished, task reads the finished row, and resume moves it back', async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', {});
    const { id, lease } = await running(e, 1);
    expect(await e.complete(lease, { ok: 1 })).toBe('ok');
    expect((await place(e, id)).place).toBe('bucket');
    expect(await e.one('select status, task_id from ripresa_v1.send($1, $2, $3)', [JSON.stringify({ task_id: id }), 'topic', '{}'])).toEqual({ status: 'finished', task_id: id });
    expect(await e.query('select 1 from ripresa_test.messages where task_id = $1', [id])).toEqual([]);
    expect(await e.cancel(id)).toBe('already_finished');
    expect(await e.task(id)).toMatchObject({ task_id: id, state: 'succeeded', result: { ok: 1 } });
    // An unknown task stays unknown everywhere.
    const missing = '00000000-0000-4000-8000-000000000002';
    expect(await e.one('select status from ripresa_v1.send($1, $2, $3)', [JSON.stringify({ task_id: missing }), 'topic', '{}'])).toEqual({ status: 'not_found' });
    expect(await e.cancel(missing)).toBe('not_found');
    expect(await e.query('select * from ripresa_v1.task($1)', [missing])).toEqual([]);
    // A failed one resumes from its bucket; one in the overflow table too.
    const failed = await running(e, 0);
    expect((await e.fail(failed.lease, { type: 'boom', message: 'boom' }, false)).status).toBe('failed');
    await e.query("update ripresa.history_buckets set state = 'closing' where state = 'open'");
    const over = await running(e, 0);
    expect((await e.fail(over.lease, { type: 'boom', message: 'boom' }, false)).status).toBe('failed');
    expect((await place(e, over.id)).place).toBe('overflow');
    for (const t of [failed.id, over.id]) {
      expect(await e.one<{ s: string }>('select ripresa_v1.resume($1) as s', [t])).toEqual({ s: 'resumed' });
      expect(await place(e, t)).toEqual({ place: 'active', state: 'ready', pending: false });
    }
    expect(await e.one<{ s: string }>('select ripresa_v1.resume($1) as s', [id])).toEqual({ s: 'not_resumable' });
  });

  test("a claim reads a moved parent as gone: it fails a child past its deadline at once, the parent's row untouched", async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', {});
    const parent = await e.enqueue('q', 'job', {});
    const lease = await e.claimOne('q', { caps: CAPS });
    const child = (await e.one<{ child_id: string }>("select child_id from ripresa_v1.spawn($1, $2, $3, 0, 'c', 'job', '{}', '{}')", [parent, lease.epoch, lease.lease_token])).child_id;
    await e.query('update ripresa.tasks set start_deadline_at = ripresa.now() + interval \'1 second\' where id = $1', [child]);
    expect(await e.complete(lease, { ok: 1 })).toBe('ok');
    expect((await place(e, parent)).place).toBe('bucket');
    await e.advance(2000);
    expect(await e.claim('q', { caps: CAPS })).toEqual([]);
    expect(await place(e, child)).toMatchObject({ place: 'bucket', state: 'failed' });
    expect(await place(e, parent)).toMatchObject({ place: 'bucket', state: 'succeeded' });
  });
});
