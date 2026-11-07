// The admission count at every isolation level (E09, contract: "Flow control (E09)", Admission;
// 750_flow.sql, flow_count_add). A producer or a worker whose snapshot predates another enqueue's commit
// adds to its queue's count without 40001, and the count stays exact: under READ COMMITTED in the row
// it locks, updated by id, so no row is added; under REPEATABLE READ and SERIALIZABLE in a new row,
// which tick's flow job folds back.

import { expect, test } from '../../fixtures/index.ts';
import { Engine } from '../engine/helpers.ts';
import { lease } from './helpers.ts';
import { callBuffers, record } from "../claims/helpers.ts";

const LEVELS = ['read committed', 'repeatable read', 'serializable'] as const;

/** The count's rows and their sum for queue q, and the outstanding tasks it should equal. */
async function count(e: Engine): Promise<{ rows: number; sum: number; outstanding: number }> {
  return e.one(`
    select (select count(*)::int from ripresa.flow_counts where queue = 'q') as rows,
           (select coalesce(sum(n), 0)::int from ripresa.flow_counts where queue = 'q') as sum,
           (select count(*)::int from ripresa.tasks
            where queue = 'q' and state not in ('succeeded', 'failed', 'cancelled')) as outstanding`);
}

test.describe('the admission count at every isolation level', () => {
  for (const level of LEVELS) {
    test(`a producer and a worker at ${level} whose snapshot predates another enqueue's commit count without 40001, and the count stays exact`, async ({ db }) => {
      const e = await Engine.open(db);
      await e.putQueue('q', { max_outstanding: 100 });
      for (let i = 0; i < 3; i++) await e.enqueue('q', 'job', `w${i}`);
      const claimed = await e.claim('q', { limit: 3, leaseMs: 3_600_000 });
      expect(claimed).toHaveLength(3);
      await e.tick();
      expect(await count(e)).toEqual({ rows: 1, sum: 3, outstanding: 3 });
      const other = await Engine.open(db);
      const a = await Engine.open(db);
      for (let i = 0; i < 3; i++) {
        await a.client.query(`begin isolation level ${level}`);
        // a's snapshot, then another producer's enqueue commits, updating the count's row.
        await a.query('select count(*) from ripresa.tasks');
        await other.client.query('begin isolation level read committed');
        await other.enqueue('q', 'job', `other${i}`);
        await other.client.query('commit');
        await a.enqueue('q', 'job', `a${i}`);
        expect(await a.complete(lease(claimed[i] as never))).toBe('ok');
        await a.client.query('commit');
      }
      const after = await count(e);
      expect(after.sum).toBe(after.outstanding);
      expect(after.outstanding).toBe(6);
      // READ COMMITTED updates the row it locked; the stronger levels add a row a call (an enqueue,
      // a complete), which the flow job folds back into one.
      expect(after.rows).toBe(level === 'read committed' ? 1 : 7);
      await e.tick();
      expect(await count(e)).toEqual({ rows: 1, sum: 6, outstanding: 6 });
    });
  }

  test('two serializable producers whose enqueues into one queue overlap: the count read is a read, so one gets 40001, and the count stays exact', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { max_outstanding: 100 });
    const [a, b] = [await Engine.open(db), await Engine.open(db)];
    await a.client.query('begin isolation level serializable');
    await b.client.query('begin isolation level serializable');
    await a.enqueue('q', 'job', 'a');
    await b.enqueue('q', 'job', 'b');
    const outcome = async (p: Promise<unknown>) => p.then(() => 'ok', (err: { code?: string }) => err.code ?? String(err));
    const results = [await outcome(a.client.query('commit')), await outcome(b.client.query('commit'))];
    expect(results.filter((r) => r === 'ok')).toHaveLength(1);
    expect(results.filter((r) => r === '40001')).toHaveLength(1);
    await e.tick();
    expect(await count(e)).toEqual({ rows: 1, sum: 1, outstanding: 1 });
  });

  // Review S1 of slice 4: a fold removes at most 999 rows a queue a call, and a REPEATABLE READ
  // producer adds a row an item, so with one tick a round the rows grew by about 500 a round. While a
  // queue's batch is full the flow job reports more (due now, rule e), and a tick runner that ticks
  // again while a tick is due keeps the rows at one.
  test('sustained REPEATABLE READ producers: the flow job is due again while a queue has rows beyond a batch, so the rows stay at one', async ({ db }) => {
    const e = await Engine.open(db);
    const w = await Engine.open(db);
    await e.putQueue('q', { max_outstanding: 1_000_000 });
    await e.tick();
    const items = JSON.stringify(Array.from({ length: 750 }, () => ({ queue: 'q', task: 'job', payload: null })));
    for (let round = 1; round <= 4; round++) {
      await w.client.query('begin isolation level repeatable read');
      for (let batch = 0; batch < 2; batch++) await w.query('select * from ripresa_v1.enqueue_many($1)', [items]);
      await w.client.query('commit');
      expect((await count(e)).rows, `round ${round}`).toBeGreaterThanOrEqual(1500);
      // The tick runner: one tick, and again at once while the flow job has more.
      const first = await e.tick();
      expect(first.report.flow, `round ${round}`).toMatchObject({ more: true });
      let ticks = 1;
      for (let more = true; more && ticks < 10; ticks++) more = (await e.tick()).report.flow?.more === true;
      expect(ticks, `round ${round}`).toBeLessThanOrEqual(3);
      expect(await count(e), `round ${round}`).toEqual({ rows: 1, sum: 1500 * round, outstanding: 1500 * round });
    }
  });

  test("admission's read at 10,000 unfolded count rows, and the ticks that fold them, each due again until they are one", async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('big', { max_outstanding: 1_000_000_000 });
    await e.tick();
    const admit = "select ripresa.flow_count_admit('big', 1000000000)";
    const rows = async () => (await e.one<{ n: number }>("select count(*)::int as n from ripresa.flow_counts where queue = 'big'")).n;
    await e.query('vacuum analyze ripresa.flow_counts');
    const small = await callBuffers(e.client, admit);
    await e.query("insert into ripresa.flow_counts (queue, n) select 'big', 0 from generate_series(1, $1::int)", [10_000 - (await rows())]);
    expect(await rows()).toBe(10_000);
    await e.query('vacuum analyze ripresa.flow_counts');
    const big = await callBuffers(e.client, admit);
    record({ test: 'admission at unfolded count rows', rows: 10_000, buffers: big, buffers_at_one_row: small });
    // Admission sums every row: its cost grows with the backlog the fold hasn't reached, which is why
    // the fold must keep up. 10,000 rows of a queue fit in well under 200 pages.
    expect(big).toBeLessThan(small + 200);
    // Each tick folds a batch of 1,000 and is due again at once while a batch was full.
    let ticks = 0;
    for (let more = true; more && ticks < 20; ticks++) more = (await e.tick()).report.flow?.more === true;
    expect(ticks).toBeLessThanOrEqual(12);
    expect(await rows()).toBe(1);
  });
});
