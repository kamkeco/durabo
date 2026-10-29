// The fence of E06's lease-owned calls: a call that waited for the task's row checks the lease
// against the time after it got the lock, on the real database clock, and a repeat of a call that
// ended the attempt gets its original response (OI-15).

import { expect, test } from '../../fixtures/index.ts';
import { CAPS, Engine, WORKER_A } from '../engine/helpers.ts';
import { receive } from './helpers.ts';

const CALLS: Record<string, string> = {
  receive: "select status from ripresa_v1.receive($1, $2, $3, 0, 'r', 't', 60000)",
  wait_tasks: "select status from ripresa_v1.wait_tasks($1, $2, $3, 0, 'w', array[gen_random_uuid()])",
  spawn: "select status from ripresa_v1.spawn($1, $2, $3, 0, 's', 'job', '{}')",
  send: "select status from ripresa_v1.send($1, $2, $3, 0, 'n', jsonb_build_object('task_id', $1::uuid), 't', '1')",
  continue_as_new: "select status from ripresa_v1.continue_as_new($1, $2, $3, '{}')",
};

test.describe('the fence of waits and child workflows', () => {
  for (const [name, sql] of Object.entries(CALLS)) {
    test(`${name} that waited for the row past its lease's expiry gets lease_lost`, async ({ db, sessions }) => {
      // The real clock: the lease expires while the call waits for the row.
      const worker = await sessions.open('worker');
      const id = (await worker.one<{ task_id: string }>("select * from ripresa_v1.enqueue('q', 'job', '{}')")).task_id;
      const [c] = await worker.query<{ epoch: string; lease_token: string; lease_expires_at: Date }>(
        'select * from ripresa_v1.claim($1, $2, $3, 1, 1000)',
        [WORKER_A, 'q', JSON.stringify(CAPS)],
      );
      const holder = await sessions.holding('holder', 'select 1 from ripresa.tasks where id = $1 for update', [id]);
      const call = worker.start<{ status: string }>(sql, [id, c!.epoch, c!.lease_token]);
      await worker.expectBlocked({ by: holder });
      // Hold the row until the lease has expired on the database clock, then let the call go.
      await holder.query('select pg_sleep_until($1::timestamptz + interval \'50 milliseconds\')', [c!.lease_expires_at]);
      await holder.commit();
      expect(await call).toEqual([{ status: 'lease_lost' }]);
      expect(await db.query('select seq from ripresa.checkpoints where task_id = $1', [id])).toEqual([]);
      expect(await db.query('select 1 from ripresa.waits where task_id = $1', [id])).toEqual([]);
    });
  }

  test('a repeated receive whose reply was lost gets the original response; other arguments get lease_lost', async ({ db }) => {
    const e = await Engine.open(db);
    await e.enqueue('q', 'job', {});
    const c = await e.claimOne('q');
    const first = await receive(e, c, 0, 'r', 't', 5_000);
    expect(first).toMatchObject({ status: 'waiting' });
    expect(await receive(e, c, 0, 'r', 't', 5_000)).toEqual(first);
    expect(await receive(e, c, 0, 'r', 't', 6_000)).toEqual({ status: 'lease_lost', outcome: null, deadline_at: null });
  });

  test("a repeat whose arguments are equal as jsonb, whatever their key order or numbers' scale, gets the original response", async ({ db }) => {
    const e = await Engine.open(db);
    await e.enqueue('q', 'job', {});
    const c = await e.claimOne('q');
    const sql = 'select status from ripresa_v1.continue_as_new($1, $2, $3, $4::jsonb, $5::jsonb)';
    const call = (payload: string, options: string) => e.one(sql, [c.task_id, c.epoch, c.lease_token, payload, options]);
    expect(await call('{"n": 1.50, "k": [1.0, 2]}', '{"delay_ms": 1000}')).toEqual({ status: 'continued' });
    expect(await call('{"k": [1, 2.000], "n": 1.5}', '{"delay_ms": 1000.0}')).toEqual({ status: 'continued' });
    expect(await call('{"k": [1, 2], "n": 1.51}', '{"delay_ms": 1000}')).toEqual({ status: 'lease_lost' });
  });
});
