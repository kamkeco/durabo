// The admission count at every isolation level (E09, contract: "Flow control (E09)", Admission;
// 750_flow.sql, flow_count_add). A producer or a worker whose snapshot predates another enqueue's commit
// adds to its queue's count without 40001, and the count stays exact: under READ COMMITTED in the row
// it locks, updated by id, so no row is added; under REPEATABLE READ and SERIALIZABLE in a new row,
// which tick's flow job folds back.

import { expect, test } from '../../fixtures/index.ts';
import { Engine } from '../engine/helpers.ts';
import { lease } from './helpers.ts';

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
});
