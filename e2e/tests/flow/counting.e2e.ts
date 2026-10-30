// The admission count's establishing pass (E09, contract: "Flow control (E09)", Admission; review F5
// and F9): put_queue setting max_outstanding marks no task, and tick's flow job counts the queue's
// outstanding tasks in bounded batches, walking each region from the end its consumers don't take
// from. Tasks running when the limit was set, tasks that moved during the pass and enqueues in
// flight count from their next claim.

import { expect, test } from '../../fixtures/index.ts';
import { Engine, sqlError } from '../engine/helpers.ts';
import { receive } from '../waits/helpers.ts';
import { flowStatus, lease } from './helpers.ts';

const outstanding = async (e: Engine, queue = 'q') =>
  Number((await flowStatus(e, queue)).find((r) => r.kind === 'admission')?.in_use);

async function enqueueMany(e: Engine, n: number, queue = 'q', options: Record<string, unknown> = {}): Promise<void> {
  const items = Array.from({ length: n }, (_, i) => ({ queue, task: 'job', payload: i, options }));
  await e.query('select * from ripresa_v1.enqueue_many($1)', [JSON.stringify(items)]);
}

/** Ticks until the flow job reports no pass left (once, on an engine without the pass). */
async function establish(e: Engine): Promise<void> {
  for (let i = 0; i < 100; i++) {
    await e.tick();
    const [t] = await e.query<{ ok: boolean }>("select to_regclass('ripresa.flow_establish') is not null as ok");
    if (!t?.ok || (await e.query('select 1 from ripresa.flow_establish')).length === 0) return;
  }
  throw new Error('the pass did not finish in 100 ticks');
}

test.describe('the admission count', () => {
  test('a task enqueued while put_queue sets the limit is counted by the pass, so the limit holds (review F5, d.sh D1)', async ({ db }) => {
    const e = await Engine.open(db);
    await enqueueMany(e, 3);
    const producer = await Engine.open(db);
    await producer.client.query('begin');
    await producer.enqueue('q', 'job', 'in flight');
    await e.putQueue('q', { max_outstanding: 4 });
    await producer.client.query('commit');
    await establish(e);
    expect(await outstanding(e)).toBe(4);
    expect((await sqlError(e.enqueue('q', 'job', 'fifth')))?.code).toBe('RP001');
  });

  test('put_queue setting the limit on a busy queue, held open, stops no claim, renew or complete (review F9, f.sh)', async ({ db }) => {
    const e = await Engine.open(db);
    await enqueueMany(e, 3);
    const [running] = await e.claim('q', { limit: 1 });
    const admin = await Engine.open(db);
    await admin.client.query('begin');
    await admin.putQueue('q', { max_outstanding: 100 });
    await e.query("set lock_timeout = '500ms'");
    expect(await e.claim('q', { limit: 2 })).toHaveLength(2);
    expect((await e.renew([lease(running as never)]))[0]?.status).toBe('ok');
    expect(await e.complete(lease(running as never))).toBe('ok');
    await admin.client.query('commit');
  });

  test('a task running when the limit was set is counted from its next claim, after a retry', async ({ db }) => {
    const e = await Engine.open(db);
    await enqueueMany(e, 2);
    const [running] = await e.claim('q', { limit: 1 });
    await e.putQueue('q', { max_outstanding: 10 });
    await establish(e);
    expect(await outstanding(e)).toBe(1);
    await e.fail(lease(running as never), { type: 'Boom', message: 'retry' }, true);
    await e.advance(60_000);
    await e.tick();
    const again = await e.claim('q', { limit: 10 });
    expect(again.map((c) => c.task_id)).toContain(running?.task_id);
    expect(await outstanding(e)).toBe(2);
  });

  test('the pass counts ready, held, scheduled, waiting and quarantined tasks, and leaves other queues alone', async ({ db, invariants }) => {
    invariants.optOut('quarantines a task by UPDATE, without the error the engine would record', ['S']);
    const e = await Engine.open(db);
    await e.putQueue('q', { max_running_per_key: 1 });
    // A waiting task: it receives on a topic nobody sends to.
    await e.enqueue('q', 'job', 'waiter');
    const [w] = await e.claim('q', { limit: 1 });
    expect((await receive(e, lease(w as never), 0, 'r', 'never')).status).toBe('waiting');
    // Held: a key at its limit with two more behind it.
    await enqueueMany(e, 3, 'q', { concurrency_key: 'k' });
    expect(await e.claim('q', { limit: 10 })).toHaveLength(1);
    await enqueueMany(e, 2, 'q', { delay_ms: 60_000 });
    await enqueueMany(e, 3, 'other', { delay_ms: 60_000 });
    await enqueueMany(e, 2);
    await e.query("update ripresa.tasks set state = 'quarantined' where id = (select id from ripresa.tasks where queue = 'q' and state = 'ready' limit 1)");
    await e.putQueue('q', { max_outstanding: 100 });
    await establish(e);
    // waiter, 2 held, 2 scheduled, 1 ready and 1 quarantined; not the running one.
    expect(await outstanding(e)).toBe(7);
    expect(await e.query("select state, count(*)::int as n from ripresa.tasks where queue = 'q' and not counted group by state")).toEqual([
      { state: 'running', n: 1 },
    ]);
    expect(await e.query("select count(*)::int as n from ripresa.tasks where queue = 'other' and counted")).toEqual([{ n: 0 }]);
  });

  test('with more than 10 passes to step, the flow job takes the 10 queues that got their limit first (review round 2, follow-up 4)', async ({ db }) => {
    const e = await Engine.open(db);
    // Eleven queues get max_outstanding a second apart, in reverse name order: q11 first, q01 last.
    for (let i = 11; i >= 1; i--) {
      const queue = `q${String(i).padStart(2, '0')}`;
      await e.putQueue(queue, {});
      await enqueueMany(e, 1, queue);
      await e.putQueue(queue, { max_outstanding: 100 });
      await e.advance(1_000);
    }
    expect((await e.tick()).report.flow).toMatchObject({ established: 10 });
    expect(await e.query('select queue from ripresa.flow_establish')).toEqual([{ queue: 'q01' }]);
    expect((await e.tick()).report.flow).toMatchObject({ established: 1 });
    expect(await outstanding(e, 'q11')).toBe(1);
    expect(await outstanding(e, 'q01')).toBe(1);
  });

  test("during the pass's ticks the queue's claims keep taking tasks with no give-up row, and renew and complete don't wait", async ({ db }) => {
    const e = await Engine.open(db);
    await enqueueMany(e, 1_000);
    const [running] = await e.claim('q', { limit: 1 });
    await e.putQueue('q', { max_outstanding: 10_000 });
    // A tick whose transaction stays open holds the rows its first batch counted: the far end.
    const ticker = await Engine.open(db);
    await ticker.client.query('begin');
    expect((await ticker.tick()).report.flow).toMatchObject({ counted: 500 });
    await e.query("set lock_timeout = '500ms'");
    const claimed = await e.claim('q', { limit: 10 });
    expect(claimed).toHaveLength(10);
    expect(claimed.every((c) => c.task_id !== null && (c as { more?: boolean }).more === false)).toBe(true);
    expect((await e.renew([lease(running as never)]))[0]?.status).toBe('ok');
    expect(await e.complete(lease(running as never))).toBe('ok');
    await ticker.client.query('commit');
    await establish(e);
    // 999 waiting to run, of which the 10 claimed count from their claim.
    expect(await outstanding(e)).toBe(999);
  });
});
