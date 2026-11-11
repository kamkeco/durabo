// The harness over both places (E17, L2, round B2c item 1): the teardown check reads ripresa.tasks
// and every history member through its ripresa_test view (e2e/support/invariants.ts, overBothPlaces),
// so a moved task corrupted in its partition, its overflow row or a twin fails the check that every
// test's teardown runs; and the template's name covers the views' SQL, so changing the views alone
// builds new templates (e2e/fixtures/db.ts, templateName).

import { engineSql, TEST_VIEWS, templateName } from '../../fixtures/db.ts';
import { expect, test } from '../../fixtures/index.ts';
import { INVARIANTS } from '../../support/invariant-catalog.ts';
import { checkInvariants, overBothPlaces, teardownCheckOptions } from '../../support/invariants.ts';
import { Engine } from '../engine/helpers.ts';
import { buckets, place, running } from './helpers.ts';

test.describe('the teardown check over both places', () => {
  test('reads tasks and the history members through the test views, and nothing else', () => {
    const sql = "select * from ripresa.tasks t join ripresa.attempts a on a.task_id = t.id, ripresa.waits w where 'ripresa.tasks'::regclass is not null and ripresa.fence_now() is not null";
    expect(overBothPlaces(sql, ['tasks', 'attempts', 'checkpoints'])).toBe(
      "select * from ripresa_test.tasks t join ripresa_test.attempts a on a.task_id = t.id, ripresa.waits w where 'ripresa_test.tasks'::regclass is not null and ripresa.fence_now() is not null",
    );
    expect(overBothPlaces(sql, [])).toBe(sql);
  });

  test("a moved task's expire_at wrong in its partition, or in the overflow table, fails I9", async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', {});
    const a = await running(e, 1);
    expect(await e.complete(a.lease, { ok: 1 })).toBe('ok');
    expect((await place(e, a.id)).place).toBe('bucket');
    await e.query("update ripresa.history_buckets set state = 'closing' where state = 'open'");
    const b = await running(e, 0);
    expect(await e.complete(b.lease, { ok: 2 })).toBe('ok');
    expect((await place(e, b.id)).place).toBe('overflow');
    const client = await db.pool.connect();
    try {
      const check = async () => (await checkInvariants(client, INVARIANTS, { ...teardownCheckOptions(), only: ['I9'] })).results[0];
      expect((await check())?.status).toBe('holds');
      for (const [table, id] of [['ripresa.finished', a.id], ['ripresa.finished_overflow', b.id]] as const) {
        await e.query(`update ${table} set expire_at = finished_at - interval '1 millisecond' where id = $1`, [id]);
        const r = await check();
        expect(r?.status).toBe('violated');
        expect(r?.rows.map((row) => row.task_id)).toEqual([id]);
        // The catalog's own query, on the live table alone, finds nothing: the views are what see it.
        const raw = INVARIANTS.find((inv) => inv.id === 'I9')?.violations as string;
        expect(await e.query(`select * from (${raw}) v where task_id = $1`, [id])).toEqual([]);
        await e.query(`update ${table} set expire_at = finished_at where id = $1`, [id]);
      }
      expect((await check())?.status).toBe('holds');
    } finally {
      client.release();
    }
  });

  test("a history row orphaned in a twin fails I2, and an attempt lost from a twin fails I5", async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', {});
    const { id, lease } = await running(e, 2);
    expect(await e.complete(lease, { ok: 1 })).toBe('ok');
    expect(await place(e, id)).toMatchObject({ place: 'bucket', pending: false });
    const client = await db.pool.connect();
    try {
      const check = async (only: string) => (await checkInvariants(client, INVARIANTS, { ...teardownCheckOptions(), only: [only] })).results[0];
      expect((await check('I2'))?.status).toBe('holds');
      expect((await check('I5'))?.status).toBe('holds');
      // A checkpoint of no attempt: its epoch names none.
      await e.query('update ripresa.finished_checkpoints set epoch = epoch + 100 where task_id = $1 and seq = 0', [id]);
      const orphan = await check('I2');
      expect(orphan?.status).toBe('violated');
      expect(orphan?.rows.map((row) => [row.task_id, row.seq])).toEqual([[id, 0]]);
      await e.query('update ripresa.finished_checkpoints set epoch = epoch - 100 where task_id = $1 and seq = 0', [id]);
      // The task's epoch with no attempt of it in the twin.
      await e.query('update ripresa.finished_attempts set epoch = epoch + 1 where task_id = $1', [id]);
      const lost = await check('I5');
      expect(lost?.status).toBe('violated');
      expect(lost?.rows.map((row) => row.task_id)).toContain(id);
      await e.query('update ripresa.finished_attempts set epoch = epoch - 1 where task_id = $1', [id]);
      expect((await check('I2'))?.status).toBe('holds');
      expect((await check('I5'))?.status).toBe('holds');
    } finally {
      client.release();
    }
  });

  test('I5 counts a loss reaped after a cancel request as uncharged after the task is resumed, and still finds a counter off by one', async ({ db }) => {
    // The generative run's seed 475167406 (E17 B2c resume): a lease reaped after a cancel request
    // isn't charged (contract section 2, expire), the task ends cancelled. Since main's revised
    // OI-14 (merged in the B3 round) lost leases count in losses and a reset is reset_epoch, so the
    // check reads the finished task's counters against its attempts above reset_epoch.
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', { default_max_attempts: 3, default_retry: { kind: 'fixed', delay_ms: 0 } });
    const id = await e.enqueue('q', 'job', {});
    const reap = async () => {
      // Past any recovery retry's delay, and promoted (a retry after the first is scheduled).
      await e.advance(600_000);
      await e.tick(60_000);
      const c = await e.claimOne('q', { leaseMs: 1_000 });
      expect(c.task_id).toBe(id);
      await e.advance(2_000);
      expect((await e.tick(60_000)).report.running).toMatchObject({ errors: 0, quarantined: 0 });
    };
    await e.claimOne('q', { leaseMs: 1_000 });
    expect(await e.cancel(id)).toBe('cancel_requested');
    await e.advance(2_000);
    await e.tick(60_000);
    expect(await place(e, id)).toMatchObject({ place: 'bucket', state: 'cancelled' });
    expect((await e.one<{ s: string }>('select ripresa_v1.resume($1) as s', [id])).s).toBe('resumed');
    for (let i = 0; i < 3; i++) await reap();
    expect(await e.cancel(id)).toBe('cancelled');
    expect(await place(e, id)).toMatchObject({ place: 'bucket', state: 'cancelled' });
    expect(await e.one('select failures, losses, reset_epoch, epoch from ripresa.finished where id = $1', [id]))
      .toEqual({ failures: 0, losses: 3, reset_epoch: '1', epoch: '4' });
    const client = await db.pool.connect();
    try {
      const check = async () => (await checkInvariants(client, INVARIANTS, { ...teardownCheckOptions(), only: ['I5'] })).results[0];
      expect((await check())?.status).toBe('holds');
      // Negative controls: one charge too few, or too many, is still a violation.
      for (const losses of [2, 4]) {
        await e.query('update ripresa.finished set losses = $2 where id = $1', [id, losses]);
        const r = await check();
        expect(r?.status).toBe('violated');
        expect(r?.rows.map((row) => row.task_id)).toContain(id);
      }
      await e.query('update ripresa.finished set losses = 3 where id = $1', [id]);
      expect((await check())?.status).toBe('holds');
    } finally {
      client.release();
    }
  });

  test("the template's name covers the test views' SQL", () => {
    const sql = engineSql();
    expect(templateName(sql)).toBe(templateName(sql, TEST_VIEWS));
    expect(templateName(sql, `${TEST_VIEWS}\n-- changed`)).not.toBe(templateName(sql));
    expect(templateName(sql)).not.toBe(`ripresa_tpl_${sql.hash}`);
  });
});
