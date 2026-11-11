// Engine review, finding 1: a claim that runs late (here an earlier part of the calling statement
// sleeps) judges deadlines and mints its lease from the time it takes the task, after the lock,
// never from the statement's start. Real clock: no ripresa.fake_now.

import { expect, test } from '../../fixtures/index.ts';
import { WORKER_A } from '../engine/helpers.ts';

const CAPS = JSON.stringify([{ task: 'job', version: 1 }]);
/** A claim that starts 1.5 s after its statement: LATERAL makes it wait for the sleep. */
const LATE_CLAIM = `
  select c.* from (select pg_sleep(1.5), 1 as one) as s
  cross join lateral ripresa_v1.claim($1, 'q', $2, s.one, $3) as c`;

test.describe('late claims', () => {
  test('a claim that runs past a start deadline fails the task instead of handing it out', async ({ db }) => {
    const { task_id } = await db.one<{ task_id: string }>(
      `select task_id from ripresa_v1.enqueue('q', 'job', '{}', '{"deadlines": {"start_ms": 1000}}')`,
    );
    const claimed = await db.query(LATE_CLAIM, [WORKER_A, CAPS, 30_000]);
    expect(claimed).toEqual([]);
    const task = await db.one<{ state: string; error: { deadline: string } }>(
      'select state, error from ripresa_test.tasks where id = $1',
      [task_id],
    );
    expect(task).toMatchObject({ state: 'failed', error: { type: 'deadline_exceeded', deadline: 'start' } });
  });

  // Hot-path review, F10: on a production install, ripresa.now() ignores ripresa.fake_now (the
  // security stream's test-install gate), and the clock a claim decides with after its lock must
  // never branch on that caller-set setting. Here the test's own database gets such a now().
  test('a caller-set ripresa.fake_now that a production clock ignores never makes a late claim judge by its statement start', async ({
    db,
  }) => {
    const s = await db.session();
    await s.query(`create or replace function ripresa.now() returns timestamptz
                   language sql stable as $$ select statement_timestamp() $$`);
    // Both clocks take a fake time only from ripresa.fake_now(), which a production install's gate
    // makes NULL whatever the setting holds (000_schemas.sql): that is the production clock here.
    await s.query(`create or replace function ripresa.fake_now() returns timestamptz
                   language sql stable as $$ select null::timestamptz $$`);
    await s.query("set ripresa.fake_now = 'anything'");
    const { rows } = await s.query<{ task_id: string }>(
      `select task_id from ripresa_v1.enqueue('q', 'job', '{}', '{"deadlines": {"start_ms": 1000, "total_ms": 1000}}')`,
    );
    const claimed = await s.query(LATE_CLAIM, [WORKER_A, CAPS, 30_000]);
    expect(claimed.rows).toEqual([]);
    const task = await db.one<{ state: string; error: { deadline: string } }>(
      'select state, error from ripresa_test.tasks where id = $1',
      [rows[0]?.task_id],
    );
    expect(task).toMatchObject({ state: 'failed', error: { type: 'deadline_exceeded' } });
  });

  test('a late claim mints a lease that runs from when it took the task', async ({ db }) => {
    await db.query("select ripresa_v1.enqueue('q', 'job', '{}')");
    const [c] = await db.query<{ task_id: string; epoch: string; lease_token: string; lease_expires_at: Date; now: Date }>(LATE_CLAIM, [
      WORKER_A,
      CAPS,
      1000,
    ]);
    expect(c).toBeDefined();
    const { started } = await db.one<{ started: Date }>('select started_at as started from ripresa_test.attempts where task_id = $1', [
      c?.task_id,
    ]);
    // The lease runs 1 s from the attempt's start, which is after the statement's 1.5 s sleep, and
    // the claim returns that time as now.
    expect(c?.now.getTime()).toBe(started.getTime());
    expect((c?.lease_expires_at.getTime() ?? 0) - (c?.now.getTime() ?? 0)).toBe(1000);
    const { stmt } = await db.one<{ stmt: Date }>('select enqueued_at as stmt from ripresa_test.tasks where id = $1', [c?.task_id]);
    expect(started.getTime() - stmt.getTime()).toBeGreaterThanOrEqual(1500);
    // So it is still live after the statement: renewing it works, unless a loaded server took the
    // whole lease to get the renewal to the row, which only a database clock past the expiry shows.
    const [renewed] = await db.query<{ status: string; past: boolean }>(
      'select r.status, clock_timestamp() >= $3 as past from ripresa_v1.renew($1, $2, 1000) as r',
      [WORKER_A, JSON.stringify([{ task_id: c?.task_id, epoch: Number(c?.epoch), lease_token: c?.lease_token }]), c?.lease_expires_at],
    );
    expect(renewed?.status === 'ok' || renewed?.past === true).toBe(true);
  });
});
