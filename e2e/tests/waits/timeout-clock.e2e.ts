// The clock a wait's timeout counts from (contract section 2, receive and wait_tasks; final review
// C4): ripresa.fence_now() sampled after the task's row lock, as the two-clock rule has it, never the
// statement's start. A call that waited for the lock counts from the moment it got it. The test reads
// the real clock (no fake_now) and asserts only orderings: the deadline minus the timeout is no
// earlier than the instant the lock's holder committed, which was after the call's statement began.

import { expect, test } from '../../fixtures/index.ts';
import { Engine, type Lease, waitUntilBlocked } from '../engine/helpers.ts';
import { spawn } from './helpers.ts';

const TIMEOUT_MS = 1_000;

const CALLS: Record<string, (e: Engine, lease: Lease) => Promise<string>> = {
  receive: async () => `select statement_timestamp() as began, r.* from ripresa_v1.receive($1, $2, $3, 0, 'r', 'topic', ${TIMEOUT_MS}) as r`,
  wait_tasks: async (e, lease) => {
    const child = (await spawn(e, lease, 0, 'child', 'job', {}, { queue: 'kids' })).child_id as string;
    return `select statement_timestamp() as began, r.* from ripresa_v1.wait_tasks($1, $2, $3, 1, 'w', array['${child}']::uuid[], 'all', ${TIMEOUT_MS}) as r`;
  },
};

test.describe('a wait timeout counts from the clock sampled after the row lock', () => {
  for (const [name, prepare] of Object.entries(CALLS)) {
    test(`${name}: a call that waited for the task's row lock has its deadline counted from when it got the lock, not from the statement's start`, async ({ db }) => {
      const e = await Engine.open(db);
      const holder = await Engine.open(db);
      await e.query('reset ripresa.fake_now');
      await holder.query('reset ripresa.fake_now');
      const id = await e.enqueue('q', 'job', {});
      const lease = await e.claimOne('q', { leaseMs: 60_000 });
      const sql = await prepare(e, lease);
      const pid = await e.pid();
      await holder.query('begin');
      await holder.query('select 1 from ripresa.tasks where id = $1 for update', [id]);
      const waiting = e.one<{ began: Date; status: string; deadline_at: Date }>(sql, [id, lease.epoch, lease.lease_token]);
      await waitUntilBlocked(db, pid);
      await holder.query('select pg_sleep(0.25)');
      const { released } = await holder.one<{ released: Date }>('select clock_timestamp() as released');
      await holder.query('commit');
      const row = await waiting;
      expect(row.status).toBe('waiting');
      // Counted from the lock: at least the holder's commit, so at least 250 ms after the statement began.
      expect(row.deadline_at.getTime() - TIMEOUT_MS).toBeGreaterThanOrEqual(released.getTime());
      expect(row.deadline_at.getTime() - row.began.getTime()).toBeGreaterThanOrEqual(TIMEOUT_MS + 250);
    });
  }
});
