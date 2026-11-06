// Fresh concurrency keys and MultiXacts (E09 round 4; contract: "Flow control (E09)", Costs). A claim
// making a key's limit under READ COMMITTED locks no row of the queue's: it reads the queue's settings
// in a statement after the queue's flow lock, which put_queue holds until it commits, and flow_keys
// has no foreign key to the queue, whose check would share-lock the row. Concurrent share locks of
// one row make a MultiXact each: about one a fresh key with 32 claimers (bench, :55442). Under
// REPEATABLE READ and SERIALIZABLE the claim still locks the row FOR SHARE, to see put_queue's
// changes as committed.

import { expect, test } from '../../fixtures/index.ts';
import { Engine, sqlError } from '../engine/helpers.ts';

test.describe('fresh keys and MultiXacts', () => {
  test('flow_keys has no foreign key to the queue', async ({ db }) => {
    const e = await Engine.open(db);
    expect(await e.query("select conname from pg_constraint where conrelid = 'ripresa.flow_keys'::regclass and contype = 'f'")).toEqual([]);
  });

  for (const level of ['read committed', 'repeatable read'] as const) {
    test(`a claim making a key's limit at ${level} ${level === 'read committed' ? 'locks no row of the queue' : "share-locks the queue's row"}`, async ({ db }) => {
      const e = await Engine.open(db);
      await e.putQueue('q', { max_running_per_key: 2 });
      await e.enqueue('q', 'job', 'a', { concurrency_key: 'fresh' });
      const w = await Engine.open(db);
      await w.client.query(`begin isolation level ${level}`);
      expect(await w.claim('q', { limit: 1 })).toHaveLength(1);
      expect(await w.query("select 1 from ripresa.flow_keys where key = 'fresh'")).toHaveLength(1);
      const err = await sqlError(e.query("select 1 from ripresa.queues where name = 'q' for update nowait"));
      expect(err?.code).toBe(level === 'read committed' ? undefined : '55P03');
      await w.client.query('commit');
    });
  }
});
