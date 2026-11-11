// Retention keeps a finished task while its parent may still wait for it, or while it has
// children, and the delete guard enforces that for any delete, race-safely against spawn and wait
// registration at every isolation level. A child gone without a record is an error, never null.

import { expect, test } from '../../fixtures/index.ts';
import { type Claimed, Engine, sqlError } from '../engine/helpers.ts';
import { LEVELS, childWaitAt, deleteTask, sessionAt, spawn, waitTasks } from './helpers.ts';

const CAPS = [
  { task: 'parent', version: 1 },
  { task: 'child', version: 1 },
];
const WAIT_SQL = 'select * from ripresa_v1.wait_tasks($1, $2, $3, $4, $5, $6::uuid[])';
const TICK_SQL = 'select * from ripresa_v1.tick(null, 60000)';

type Report = Record<string, Record<string, unknown>>;

/**
 * The retention fence settled at now (E17, 430: the row-delete cursor deletes nothing past the
 * settled fence): a throwaway task of queue `fence` (retention 0) finished, the tick that publishes
 * the fence, and the one whose seal settles it. A task finishing at this instant registers itself in
 * the cursor's deferrals, which the next tick takes, at any isolation level, as L1's sweep did.
 */
async function settleFence(e: Engine): Promise<void> {
  await e.putQueue('fence', { retention_ms: 0 });
  await e.enqueue('fence', 'child', {});
  expect(await e.complete(await e.claimOne('fence', { caps: CAPS }), null)).toBe('ok');
  expect((await e.tick(60_000)).report.retention).toMatchObject({ fence_published: true });
  expect((await e.tick(60_000)).report.retention).toMatchObject({ deleted: 1 });
}

/** A parent with two children on a queue whose finished tasks retention may delete at once. */
async function family(e: Engine) {
  await settleFence(e);
  await e.putQueue('q', { retention_ms: 0 });
  const parent = await e.enqueue('q', 'parent', {});
  const p = await e.claimOne('q', { caps: CAPS });
  const kids = [(await spawn(e, p, 0, 's0', 'child', {})).child_id as string, (await spawn(e, p, 1, 's1', 'child', {})).child_id as string];
  const claimed = await e.claim('q', { caps: CAPS, limit: 2 });
  const leases = kids.map((id) => claimed.find((c) => c.task_id === id) as Claimed);
  return { parent, p, kids, leases };
}

const exists = async (e: Engine, id: string) => (await e.query('select 1 from ripresa_test.tasks where id = $1', [id])).length === 1;

test.describe('retention of waits and child workflows', () => {
  test("a finished child stays while its parent may wait for it, and goes once a wait recorded it", async ({ db }) => {
    const e = await Engine.open(db);
    const { parent, p, kids, leases } = await family(e);
    expect(await e.complete(leases[0]!, 'first')).toBe('ok');
    await e.tick(60_000);
    expect(await exists(e, kids[0]!)).toBe(true);
    // Deleting it any other way is refused too.
    await e.query('delete from ripresa.finished_overflow where id = $1', [kids[0]]);
    expect(await exists(e, kids[0]!)).toBe(true);

    expect((await waitTasks(e, p, 2, 'all', kids)).status).toBe('waiting');
    expect(await e.complete(leases[1]!, 'second')).toBe('ok');
    expect(await childWaitAt(e, parent, 2)).toEqual({
      outcome: 'value',
      value: [
        { task_id: kids[0], state: 'succeeded', result: 'first', error: null },
        { task_id: kids[1], state: 'succeeded', result: 'second', error: null },
      ],
    });
    // Recorded: the parent no longer needs them, though it isn't finished. The child retention kept
    // is asked again a minute later (contract section 8, "Retention").
    await e.advance(60_000);
    await e.tick(60_000);
    expect([await exists(e, kids[0]!), await exists(e, kids[1]!), await exists(e, parent)]).toEqual([false, false, true]);
  });

  test('a finished root with a live descendant is kept, and a tree goes leaves first', async ({ db }) => {
    const e = await Engine.open(db);
    await settleFence(e);
    await e.putQueue('q', { retention_ms: 0 });
    const root = await e.enqueue('q', 'parent', {});
    const p = await e.claimOne('q', { caps: CAPS });
    const child = (await spawn(e, p, 0, 's', 'child', {})).child_id as string;
    const c = await e.claimOne('q', { caps: CAPS });
    expect(await e.complete(p, null)).toBe('ok');
    // The cascade asks the running child to cancel; retention keeps the root it still has.
    await e.tick(60_000);
    await e.tick(60_000);
    expect(await exists(e, root)).toBe(true);
    const grandchild = (await spawn(e, c, 0, 'g', 'child', {})).child_id as string;
    expect(await e.query('select root_id, parent_id from ripresa.tasks where id = $1', [grandchild])).toEqual([{ root_id: root, parent_id: child }]);
    expect(await e.acknowledgeCancel(c)).toBe('cancelled');
    // Each pass deletes what nothing needs any more, never a task whose descendants remain. A kept
    // task is asked again a minute later, doubling up to an hour: each pass comes an hour later.
    for (let pass = 0; pass < 6; pass++) {
      await e.advance(3_600_000);
      await e.tick(60_000);
      const left = await e.query<{ id: string; parent_id: string | null }>("select id, parent_id from ripresa_test.tasks where queue = 'q'");
      const ids = new Set(left.map((t) => t.id));
      for (const t of left) if (t.parent_id) expect(ids.has(t.parent_id)).toBe(true);
    }
    expect(await e.query("select id from ripresa_test.tasks where queue = 'q'")).toEqual([]);
  });

  for (const level of LEVELS) {
    test(`${level}: retention racing a wait's registration never deletes the child the wait needs`, async ({ db, sessions }) => {
      const e = await Engine.open(db);
      const { parent, p, kids, leases } = await family(e);
      expect(await e.complete(leases[0]!, 'first')).toBe('ok');
      const worker = await sessionAt(sessions, 'worker', level);
      const ticker = await sessionAt(sessions, 'ticker', level);
      // The ticker's snapshot predates the registration, which retention runs against uncommitted.
      await ticker.begin();
      await ticker.query('select 1');
      await worker.begin();
      expect(await worker.query(WAIT_SQL, [p.task_id, p.epoch, p.lease_token, 2, 'all', kids])).toMatchObject([{ status: 'waiting' }]);
      // The parent the registration holds is taken SKIP LOCKED: the tick doesn't wait, and keeps it.
      const [held] = await ticker.query<{ report: Report }>(TICK_SQL);
      expect(held!.report.retention).toMatchObject({ kept: 1, deleted: 0 });
      await ticker.rollback();
      await worker.commit();
      await ticker.query(TICK_SQL);
      expect(await exists(e, kids[0]!)).toBe(true);
      expect(await e.complete(leases[1]!, 'second')).toBe('ok');
      expect(await childWaitAt(e, parent, 2)).toMatchObject({ outcome: 'value', value: [{ task_id: kids[0], result: 'first' }, { task_id: kids[1] }] });
    });

    test(`${level}: retention racing a spawn and the wait it leads to keeps the finished child the parent's wait needs`, async ({ db, sessions }) => {
      const e = await Engine.open(db);
      const { parent, p, kids, leases } = await family(e);
      expect(await e.complete(leases[0]!, 'first')).toBe('ok');
      const worker = await sessionAt(sessions, 'worker', level);
      const ticker = await sessionAt(sessions, 'ticker', level);
      // The ticker's snapshot predates the worker's transaction, which spawns a third child, then
      // waits for it and the finished one, and is still open while retention runs.
      await ticker.begin();
      await ticker.query('select 1');
      await worker.begin();
      const third = (await spawn(worker, p, 2, 's2', 'child', {})).child_id as string;
      expect(await worker.query(WAIT_SQL, [p.task_id, p.epoch, p.lease_token, 3, 'w', [kids[0], third]])).toMatchObject([{ status: 'waiting' }]);
      const [held] = await ticker.query<{ report: Report }>(TICK_SQL);
      expect(held!.report.retention).toMatchObject({ kept: 1, deleted: 0 });
      await ticker.rollback();
      await worker.commit();
      // Asked again a minute later, with the wait committed: kept, the parent waits for it.
      await e.advance(60_000);
      await ticker.query("select set_config('ripresa.fake_now', $1, false)", [e.now.toISOString()]);
      const [after] = await ticker.query<{ report: Report }>(TICK_SQL);
      expect(after!.report.retention).toMatchObject({ kept: 1, deleted: 0 });
      expect(await exists(e, kids[0]!)).toBe(true);
      const t = await e.claimOne('q', { caps: CAPS });
      expect(t.task_id).toBe(third);
      expect(await e.complete(t, 'third')).toBe('ok');
      expect(await childWaitAt(e, parent, 3)).toMatchObject({ outcome: 'value', value: [{ task_id: kids[0], result: 'first' }, { task_id: third, result: 'third' }] });
    });
  }

  for (const level of ['repeatable read', 'serializable'] as const) {
    test(`${level}: a tick whose snapshot predates a committed registration fails with 40001 in retention, and its rerun keeps the child`, async ({ db, sessions }) => {
      const e = await Engine.open(db);
      const { parent, p, kids, leases } = await family(e);
      expect(await e.complete(leases[0]!, 'first')).toBe('ok');
      const ticker = await sessionAt(sessions, 'ticker', level);
      await ticker.begin();
      await ticker.query('select 1');
      // The registration commits after the ticker's snapshot and writes the parent's row.
      expect((await waitTasks(e, p, 2, 'all', kids)).status).toBe('waiting');
      // Retention's keep rule takes the parent FOR SHARE: 40001, which tick never catches.
      expect((await sqlError(ticker.query(TICK_SQL)))?.code).toBe('40001');
      await ticker.rollback();
      const [rerun] = await ticker.query<{ report: Report }>(TICK_SQL);
      expect(rerun!.report.retention).toMatchObject({ kept: 1, deleted: 0 });
      expect(await exists(e, kids[0]!)).toBe(true);
      expect(await e.complete(leases[1]!, 'second')).toBe('ok');
      expect(await childWaitAt(e, parent, 2)).toMatchObject({ outcome: 'value', value: [{ task_id: kids[0], result: 'first' }, { task_id: kids[1] }] });
    });
  }

  test('a child deleted behind the guard leaves its waiting parent quarantined, never a null result', async ({ db }) => {
    const e = await Engine.open(db);
    const { parent, p, kids, leases } = await family(e);
    expect((await waitTasks(e, p, 2, 'all', kids)).status).toBe('waiting');
    expect(await e.complete(leases[0]!, 'first')).toBe('ok');
    // The child has moved to its bucket (E17's history layout): deleted there, every trigger off
    // (the finished rows' retention guard included), with its history.
    await e.query('set session_replication_role = replica');
    for (const m of ['checkpoints', 'attempts', 'messages', 'wait_results']) {
      await e.query(`delete from ripresa.finished_${m} where task_id = $1`, [kids[0]]);
    }
    await e.query('delete from ripresa.finished where id = $1', [kids[0]]);
    await e.query('delete from ripresa.finished_overflow where id = $1', [kids[0]]);
    await e.query('set session_replication_role = origin');
    expect(await e.query('select 1 from ripresa_test.tasks where id = $1', [kids[0]])).toEqual([]);
    expect(await e.complete(leases[1]!, 'second')).toBe('ok');
    expect(await e.one('select state, error ->> $2 as type from ripresa.tasks where id = $1', [parent, 'type'])).toEqual({
      state: 'quarantined',
      type: 'missing_child',
    });
    expect(await e.query('select * from ripresa.wait_results where task_id = $1', [parent])).toEqual([]);
    expect(await e.query('select 1 from ripresa.waits where task_id = $1', [parent])).toEqual([]);
  });

  test('a new first-wait over children retention deleted compares the completion times their records kept', async ({ db }) => {
    const e = await Engine.open(db);
    const { parent, p, kids, leases } = await family(e);
    const [a, b] = kids as [string, string];
    // b finishes first, a two seconds later.
    await e.advance(2_000);
    expect(await e.complete(leases[1]!, 'b')).toBe('ok');
    await e.advance(2_000);
    expect(await e.complete(leases[0]!, 'a')).toBe('ok');
    const winnerB = { outcome: 'value', value: { index: 1, task_id: b, state: 'succeeded', result: 'b', error: null } };
    // A wait records a, and a first-wait over both picks b, the earlier.
    expect((await waitTasks(e, p, 2, 'w2', [a], 'all')).status).toBe('resolved');
    expect((await waitTasks(e, p, 3, 'w3', [a, b], 'first')).status).toBe('resolved');
    expect(await childWaitAt(e, parent, 3)).toEqual(winnerB);
    // a goes (recorded, so the guard lets it): a new first-wait still picks b, against a's record.
    await deleteTask(e, a);
    expect([await exists(e, a), await exists(e, b)]).toEqual([false, true]);
    expect((await waitTasks(e, p, 4, 'w4', [a, b], 'first')).status).toBe('resolved');
    expect(await childWaitAt(e, parent, 4)).toEqual(winnerB);
    // Retention deletes b too: between two records, still b. (E17: b finished after the settled
    // fence, so the first tick publishes the next one, and the second's seal settles it.)
    for (let i = 0; i < 2 && (await exists(e, b)); i++) await e.tick(60_000);
    expect(await exists(e, b)).toBe(false);
    expect((await waitTasks(e, p, 5, 'w5', [a, b], 'first')).status).toBe('resolved');
    expect(await childWaitAt(e, parent, 5)).toEqual(winnerB);
    const kept = await e.query<{ seq: number; child_id: string; finished_at: Date }>(
      'select seq, child_id, finished_at from ripresa.wait_results where task_id = $1 order by seq, idx',
      [parent],
    );
    const at = (s: number) => new Date(Date.parse(e.now.toISOString()) - s * 1000);
    expect(kept).toEqual([
      { seq: 2, child_id: a, finished_at: at(0) },
      { seq: 3, child_id: b, finished_at: at(2) },
      { seq: 4, child_id: b, finished_at: at(2) },
      { seq: 5, child_id: b, finished_at: at(2) },
    ]);
  });

  test('a new wait over a deleted child that was recorded more than once uses the most recent record', async ({ db }) => {
    const e = await Engine.open(db);
    const { parent, p, kids, leases } = await family(e);
    const a = kids[0]!;
    expect((await e.fail(leases[0]!, { type: 'x', message: 'first run' }, false)).status).toBe('failed');
    expect((await waitTasks(e, p, 2, 'w2', [a], 'all')).status).toBe('resolved');
    // Resumed, it runs again and succeeds: a second wait records that.
    expect((await e.one<{ s: string }>('select ripresa_v1.resume($1) as s', [a])).s).toBe('resumed');
    const again = await e.claimOne('q', { caps: CAPS });
    expect(again.task_id).toBe(a);
    expect(await e.complete(again, 'second run')).toBe('ok');
    expect((await waitTasks(e, p, 3, 'w3', [a], 'all')).status).toBe('resolved');
    // Deleted, the child is known only by its two records; a new wait takes the later one.
    await deleteTask(e, a);
    expect(await exists(e, a)).toBe(false);
    expect((await waitTasks(e, p, 4, 'w4', [a], 'all')).status).toBe('resolved');
    const second = [expect.objectContaining({ task_id: a, state: 'succeeded', result: 'second run' })];
    expect(await childWaitAt(e, parent, 4)).toEqual({ outcome: 'value', value: second });
    // The records themselves never change.
    expect(await childWaitAt(e, parent, 2)).toEqual({
      outcome: 'value',
      value: [{ task_id: a, state: 'failed', result: null, error: expect.objectContaining({ type: 'x', message: 'first run' }) }],
    });
    expect(await childWaitAt(e, parent, 3)).toEqual({ outcome: 'value', value: second });
  });
});
