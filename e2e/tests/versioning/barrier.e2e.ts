// The allocation barrier (E11): ripresa.xact_barrier, which drain_status and E17's sealing call
// (design docs/design/versioning.md, section 2.6, "The barrier function"; contract section
// "Changing workflow code (E11)"), driven with real sessions. Each case commits a change whose mark
// is its own transaction's xid, as drain_version records it, while another session holds what the
// barrier must wait for. On a shared server other databases' transactions can make any snapshot's
// xmin old, so a case asserts that the barrier passes only when no session of the test's database
// holds a snapshot.

import { randomBytes } from 'node:crypto';

import { expect, test } from '../../fixtures/index.ts';
import { Engine, type PgError, sqlError } from '../engine/helpers.ts';
import { type Runner, sessionAt } from '../waits/helpers.ts';
import { barrier, change, xid32, xidOf } from './helpers.ts';

const ENQUEUE = "select * from ripresa_v1.enqueue('q', 'job', '{}')";

test.describe('xact_barrier waits for every transaction that could have missed a committed change', () => {
  test('READ COMMITTED: an enqueue idle in its transaction holds step 4 at its xid until it commits', async ({ db, sessions }) => {
    const e = await Engine.open(db);
    const producer = await sessionAt(sessions, 'producer', 'read committed');
    await producer.begin();
    await producer.query(ENQUEUE);
    const pxid = await xidOf(producer);
    const mark = await change(e);
    // Idle in its transaction: no snapshot, so step 2 passes; its xid is older than the horizon.
    const first = await barrier(e, mark);
    expect(first).toMatchObject({ passed: false, waiting_for: { pid: producer.pid, xmin: null, xid: xid32(pxid) } });
    expect(BigInt(first.horizon as string) > BigInt(mark)).toBe(true);
    // A later call resumes at step 4 from the recorded horizon, and waits the same.
    expect(await barrier(e, mark, first.horizon)).toEqual(first);
    await producer.commit();
    expect(await barrier(e, mark, first.horizon)).toEqual({ horizon: first.horizon, passed: true, waiting_for: null });
    const again = await barrier(e, mark);
    expect(again).toMatchObject({ passed: true, waiting_for: null });
    expect(BigInt(again.horizon as string) > BigInt(first.horizon as string)).toBe(true);
  });

  test('REPEATABLE READ: a snapshot held from before the change holds step 2, without an xid, until its transaction ends', async ({
    db,
    sessions,
  }) => {
    const e = await Engine.open(db);
    const reader = await sessionAt(sessions, 'reader', 'repeatable read');
    await reader.begin();
    await reader.query('select count(*) from ripresa.tasks');
    const mark = await change(e);
    const held = await barrier(e, mark);
    expect(held).toMatchObject({ horizon: null, passed: false, waiting_for: { pid: reader.pid, xid: null } });
    expect(held.waiting_for?.xmin).not.toBeNull();
    // Its next statements keep the snapshot.
    await reader.query("select * from ripresa_v1.task('00000000-0000-4000-8000-000000000001')");
    expect(await barrier(e, mark)).toMatchObject({ horizon: null, passed: false, waiting_for: { pid: reader.pid } });
    await reader.commit();
    expect(await barrier(e, mark)).toMatchObject({ passed: true, waiting_for: null });
  });

  test("Astra's case: a producer whose snapshot predates the change takes its xid after the mark and idles; the new xid horizon waits for it", async ({
    db,
    sessions,
  }) => {
    const e = await Engine.open(db);
    const producer = await sessionAt(sessions, 'producer', 'read committed');
    await producer.begin();
    // The cursor holds its statement's snapshot, as the enqueue call's statement would (probe P3).
    await producer.query('declare held cursor for select id from ripresa.tasks');
    const mark = await change(e);
    expect(await barrier(e, mark)).toMatchObject({ horizon: null, passed: false, waiting_for: { pid: producer.pid, xid: null } });
    await producer.query(ENQUEUE);
    const pxid = await xidOf(producer);
    await producer.query('close held');
    expect(BigInt(pxid) > BigInt(mark)).toBe(true);
    // Round 1's horizon, latestCompletedXid + 1: at or below the producer's running xid whenever no
    // newer xid of the cluster has completed (the exact case; other databases' traffic may move it).
    const { xmax } = await e.one<{ xmax: string }>('select pg_snapshot_xmax(pg_current_snapshot())::text as xmax');
    console.log(`producer xid ${pxid}, snapshot xmax ${xmax}: ${BigInt(pxid) >= BigInt(xmax) ? 'the exact case' : 'a newer xid completed'}`);
    const r = await barrier(e, mark);
    expect(r).toMatchObject({ passed: false, waiting_for: { pid: producer.pid, xmin: null, xid: xid32(pxid) } });
    expect(BigInt(r.horizon as string) > BigInt(pxid)).toBe(true);
    const tasks = await e.one<{ n: number }>('select count(*)::int as n from ripresa.tasks');
    expect(tasks.n).toBe(0);
    await producer.commit();
    expect(await barrier(e, mark, r.horizon)).toEqual({ horizon: r.horizon, passed: true, waiting_for: null });
    expect((await e.one<{ n: number }>('select count(*)::int as n from ripresa.tasks')).n).toBe(1);
  });

  test('with p_xids false it waits for snapshots alone (E17 detach wait), and takes no horizon', async ({ db, sessions }) => {
    const e = await Engine.open(db);
    const writer = await sessionAt(sessions, 'writer', 'read committed');
    await writer.begin();
    await writer.query(ENQUEUE);
    const reader = await sessionAt(sessions, 'reader', 'repeatable read');
    await reader.begin();
    await reader.query('select 1');
    const mark = await change(e);
    expect(await barrier(e, mark, null, false)).toMatchObject({ horizon: null, passed: false, waiting_for: { pid: reader.pid } });
    await reader.commit();
    // The writer's xid is older than any horizon, but step 4 doesn't run.
    expect(await barrier(e, mark, null, false)).toEqual({ horizon: null, passed: true, waiting_for: null });
    expect(await barrier(e, mark)).toMatchObject({ passed: false, waiting_for: { pid: writer.pid } });
    await writer.rollback();
  });

  test('a prepared producer holds step 4 until COMMIT PREPARED (where max_prepared_transactions is above 0)', async ({ db, sessions }) => {
    const e = await Engine.open(db);
    const { n } = await e.one<{ n: number }>("select current_setting('max_prepared_transactions')::int as n");
    test.skip(n === 0, 'max_prepared_transactions is 0 on this server: a prepared producer needs two-phase commit');
    const gid = `e11_barrier_${randomBytes(6).toString('hex')}`;
    const producer = await sessionAt(sessions, 'producer', 'read committed');
    try {
      await producer.begin();
      await producer.query(ENQUEUE);
      const pxid = await xidOf(producer);
      await producer.query(`prepare transaction '${gid}'`);
      // The backend has let its xid go; the prepared transaction holds it.
      expect(await e.one('select backend_xid from pg_stat_activity where pid = $1', [producer.pid])).toEqual({ backend_xid: null });
      const mark = await change(e);
      const r = await barrier(e, mark);
      expect(r).toMatchObject({ passed: false, waiting_for: { prepared: gid, xid: xid32(pxid) } });
      await e.query(`commit prepared '${gid}'`);
      expect(await barrier(e, mark, r.horizon)).toEqual({ horizon: r.horizon, passed: true, waiting_for: null });
    } finally {
      const left = await e.query('select gid from pg_prepared_xacts where gid = $1', [gid]);
      if (left.length > 0) await e.query(`rollback prepared '${gid}'`);
    }
  });
});

test.describe("xact_barrier's refusals", () => {
  for (const level of ['repeatable read', 'serializable'] as const) {
    test(`${level}: 25000 before it reads anything`, async ({ db, sessions }) => {
      const e = await Engine.open(db);
      const mark = await change(e);
      const s = await sessionAt(sessions, 'caller', level);
      const err = (await sqlError(barrier(s as Runner, mark, null, true, false))) as PgError | null;
      expect(err?.code).toBe('25000');
      expect(err?.message).toContain(`xact_barrier must run at READ COMMITTED, not ${level}`);
    });
  }

  test('a horizon taken in a transaction that already holds an xid: 25000; resuming from a given horizon there is allowed', async ({
    db,
    sessions,
  }) => {
    const e = await Engine.open(db);
    const mark = await change(e);
    const s = await sessionAt(sessions, 'caller', 'read committed');
    await s.begin();
    await s.query('select pg_current_xact_id()');
    const err = (await sqlError(barrier(s, mark, null, true, false))) as PgError | null;
    expect(err?.code).toBe('25000');
    expect(err?.message).toContain('already holds one');
    await s.rollback();
    const r = await barrier(e, mark);
    expect(r.passed).toBe(true);
    await s.begin();
    await s.query('select pg_current_xact_id()');
    expect(await barrier(s, mark, r.horizon, true, false)).toEqual({ horizon: r.horizon, passed: true, waiting_for: null });
    await s.rollback();
    expect((await sqlError(barrier(e, null as unknown as string)))?.code).toBe('22023');
  });
});
