// Admission limits (E09, contract: "Flow control (E09)"): a queue caps its outstanding tasks, and enqueue
// refuses more with RP001, the code schedules (E10) treat as "full, try later".

import { expect, test } from '../../fixtures/index.ts';
import { Engine, sqlError } from '../engine/helpers.ts';
import { flowStatus, lease } from './helpers.ts';

const outstanding = async (e: Engine, queue = 'q') =>
  Number((await flowStatus(e, queue)).find((r) => r.kind === 'admission')?.in_use);

test.describe('admission limits', () => {
  test('enqueue refuses a task with RP001 while the queue has max_outstanding tasks, and accepts again once one finishes', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { max_outstanding: 3 });
    for (let i = 0; i < 3; i++) await e.enqueue('q', 'job', i);
    const err = await sqlError(e.enqueue('q', 'job', 3));
    expect(err?.code).toBe('RP001');
    expect(err?.message).toContain('queue q is full: 3 outstanding tasks, at most 3');
    expect(await outstanding(e)).toBe(3);
    // Running and scheduled tasks count; an idempotent repeat of a live task isn't a new one.
    const [c] = await e.claim('q', { limit: 1 });
    expect((await sqlError(e.enqueue('q', 'job', 4, { delay_ms: 60_000 })))?.code).toBe('RP001');
    await e.complete(lease(c as never));
    expect(await outstanding(e)).toBe(2);
    const id = await e.enqueue('q', 'job', 5, { idempotency_key: 'once' });
    expect(await e.enqueue('q', 'job', 5, { idempotency_key: 'once' })).toBe(id);
    expect((await sqlError(e.enqueue('q', 'job', 6)))?.code).toBe('RP001');
    // A cancellation finishes a task too; a resume brings it back into the count.
    expect(await e.cancel(id)).toBe('cancelled');
    expect(await outstanding(e)).toBe(2);
    await e.query("select * from ripresa_v1.resume($1, '{}')", [id]);
    expect(await outstanding(e)).toBe(3);
    // Other queues are unaffected.
    await e.enqueue('other', 'job', 0);
  });

  test('enqueue_many is all or nothing: a batch that would pass the limit enqueues none of its tasks', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { max_outstanding: 5 });
    await e.enqueue('q', 'job', 0);
    const items = (n: number, queue = 'q') => JSON.stringify(Array.from({ length: n }, (_, i) => ({ queue, task: 'job', payload: i })));
    const err = await sqlError(e.query('select * from ripresa_v1.enqueue_many($1)', [items(5)]));
    expect(err?.code).toBe('RP001');
    expect(await e.query("select count(*)::int as n from ripresa.tasks where queue = 'q'")).toEqual([{ n: 1 }]);
    expect(await outstanding(e)).toBe(1);
    expect(await e.query('select * from ripresa_v1.enqueue_many($1)', [items(4)])).toHaveLength(4);
    expect(await outstanding(e)).toBe(5);
  });

  test('a limit set on a busy queue counts the tasks it already has, and removing it lets everything in', async ({ db }) => {
    const e = await Engine.open(db);
    for (let i = 0; i < 4; i++) await e.enqueue('q', 'job', i);
    await e.putQueue('q', { max_outstanding: 4 });
    // put_queue only records the limit; tick's flow job counts what the queue has.
    expect(await outstanding(e)).toBe(0);
    expect((await e.tick()).report.flow).toMatchObject({ counted: 4, established: 1 });
    expect(await outstanding(e)).toBe(4);
    expect((await sqlError(e.enqueue('q', 'job', 4)))?.code).toBe('RP001');
    const [c] = await e.claim('q', { limit: 1 });
    await e.fail(lease(c as never), { type: 'Boom', message: 'boom' }, false);
    expect(await outstanding(e)).toBe(3);
    await e.enqueue('q', 'job', 5);
    await e.putQueue('q', { max_outstanding: null });
    await e.enqueue('q', 'job', 6);
    expect((await flowStatus(e)).filter((r) => r.kind === 'admission')).toEqual([]);
  });

  test("the count stays exact with concurrent producers: rows they can't lock are left alone, and tick folds them", async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { max_outstanding: 100 });
    const producers = await Promise.all([1, 2, 3].map(() => Engine.open(db)));
    for (const p of producers) await p.client.query('begin');
    for (const [i, p] of producers.entries()) await p.enqueue('q', 'job', i);
    for (const p of producers) await p.client.query('commit');
    expect(await outstanding(e)).toBe(3);
    const rows = async () => (await e.query<{ n: number }>("select count(*)::int as n from ripresa.flow_counts where queue = 'q'"))[0]?.n;
    expect(await rows()).toBe(3);
    const { report } = await e.tick();
    expect(report.flow).toMatchObject({ counts_folded: 2 });
    expect(await rows()).toBe(1);
    expect(await outstanding(e)).toBe(3);
  });
});
