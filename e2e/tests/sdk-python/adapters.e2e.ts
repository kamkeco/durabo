// Producer adapters (E08; core contract, "Transactional steps (E08)"): enqueueing inside the
// application's own transaction, from SQLAlchemy (sync and asyncio, on psycopg 3) and Django. Each
// adapter's example in sdk/python/examples places an order and enqueues its charge task in one
// transaction: rolled back, it leaves neither; committed, both.

import { expect, test } from '../../fixtures/index.ts';

interface Placed {
  readonly task_id: string;
  readonly orders: number;
  readonly task: string | null;
}

const EXAMPLES = [
  ['sqlalchemy_orders', 'sync'],
  ['sqlalchemy_orders', 'async'],
  ['django_orders', 'sync'],
] as const;

test.describe('python sdk: enqueue in the application transaction', () => {
  for (const [example, flavor] of EXAMPLES) {
    test(`${example} (${flavor}): rolling the application's transaction back leaves no task; committing it leaves the task with the order`, { timeout: 90_000 }, async ({ db, python }) => {
      const rolled = await python.run('adapters.py', [example, 'rollback', flavor], { timeoutMs: 60_000 });
      expect(rolled.code).toBe(0);
      const back = JSON.parse(rolled.stdout.trim().split('\n').at(-1) ?? '{}') as Placed;
      expect(back).toMatchObject({ orders: 0, task: null });
      expect(back.task_id).toMatch(/^[0-9a-f-]{36}$/);
      expect(await db.query('select count(*)::int as n from ripresa_test.tasks')).toEqual([{ n: 0 }]);
      expect(await db.query('select count(*)::int as n from ripresa.idempotency_keys')).toEqual([{ n: 0 }]);

      const committed = await python.run('adapters.py', [example, 'commit', flavor], { timeoutMs: 60_000 });
      expect(committed.code).toBe(0);
      const kept = JSON.parse(committed.stdout.trim().split('\n').at(-1) ?? '{}') as Placed;
      expect(kept).toMatchObject({ orders: 1, task: 'ready' });
      expect(await db.query('select id::text, queue, task, state from ripresa_test.tasks')).toEqual([
        { id: kept.task_id, queue: 'orders', task: 'charge-order', state: 'ready' },
      ]);
    });
  }
});
