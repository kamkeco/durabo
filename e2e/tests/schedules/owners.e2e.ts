// Changes to one owner's schedules serialize on the owner's row: reconcile_schedules, and
// put_schedule and delete_schedule on an owned schedule, lock and write it before they read the
// owner's set. Concurrent calls queue up and end as one of their serial orders, never the union of
// two lists, even while the owner has no schedules; and a REPEATABLE READ snapshot older than
// another call's change fails with 40001 instead of acting on the set it saw.

import { expect, test } from '../../fixtures/index.ts';
import type { TestDb } from '../../fixtures/index.ts';
import { sqlError } from './helpers.ts';

const job = { every_ms: 60_000, queue: 'q', task: 'job' };
const items = (...names: string[]) => JSON.stringify(names.map((name) => ({ name, ...job })));
const RECONCILE = 'select name, status from ripresa_v1.reconcile_schedules($1, $2) order by name';
const PUT = 'select name, status from ripresa_v1.put_schedule($1, $2)';

/**
 * The queue exists beforehand, as in a running application: otherwise the first declaration's
 * uncommitted queue would make the others wait for it, and serialize them by accident.
 */
async function withQueue(db: TestDb): Promise<void> {
  await db.query("select from ripresa_v1.put_queue('q')");
}

async function owned(db: TestDb, owner: string): Promise<string[]> {
  const rows = await db.query<{ name: string }>('select name from ripresa_v1.schedules($1) order by name', [owner]);
  return rows.map((r) => r.name);
}

test.describe("an owner's schedules", () => {
  test('two reconciles of one owner queue up, and the later list is the result, not the union', async ({ db, sessions }) => {
    await withQueue(db);
    const a = await sessions.open('reconcile-a');
    const b = await sessions.open('reconcile-b');
    await a.begin();
    expect(await a.query(RECONCILE, ['app', items('a1', 'a2')])).toEqual([
      { name: 'a1', status: 'created' },
      { name: 'a2', status: 'created' },
    ]);
    const second = b.start(RECONCILE, ['app', items('b1', 'b2')]);
    await b.expectBlocked({ by: a, on: 'transactionid' });
    await a.commit();
    expect(await second).toEqual([
      { name: 'a1', status: 'deleted' },
      { name: 'a2', status: 'deleted' },
      { name: 'b1', status: 'created' },
      { name: 'b2', status: 'created' },
    ]);
    expect(await owned(db, 'app')).toEqual(['b1', 'b2']);
  });

  test('an owner with no schedules serializes too, whichever list is empty', async ({ db, sessions }) => {
    await withQueue(db);
    const a = await sessions.open('reconcile-a');
    const b = await sessions.open('reconcile-b');
    // Neither has anything to lock but the owner's row.
    await a.begin();
    expect(await a.query(RECONCILE, ['app', items()])).toEqual([]);
    const second = b.start(RECONCILE, ['app', items('b')]);
    await b.expectBlocked({ by: a, on: 'transactionid' });
    await a.commit();
    expect(await second).toEqual([{ name: 'b', status: 'created' }]);

    await a.begin();
    expect(await a.query(RECONCILE, ['app', items('a')])).toEqual([
      { name: 'a', status: 'created' },
      { name: 'b', status: 'deleted' },
    ]);
    const emptying = b.start(RECONCILE, ['app', items()]);
    await b.expectBlocked({ by: a, on: 'transactionid' });
    await a.commit();
    expect(await emptying).toEqual([{ name: 'a', status: 'deleted' }]);
    expect(await owned(db, 'app')).toEqual([]);
  });

  test('put_schedule and delete_schedule of an owned schedule queue up with a reconcile of its owner', async ({ db, sessions }) => {
    await withQueue(db);
    const a = await sessions.open('writer');
    const b = await sessions.open('reconcile');
    // A schedule put for the owner, not yet committed, is in the owner's set when the reconcile
    // runs: the reconcile waits for it, then deletes it.
    await a.begin();
    expect(await a.query(PUT, ['c', JSON.stringify({ ...job, owner: 'app' })])).toEqual([{ name: 'c', status: 'created' }]);
    const reconcile = b.start(RECONCILE, ['app', items('a')]);
    await b.expectBlocked({ by: a, on: 'transactionid' });
    await a.commit();
    expect(await reconcile).toEqual([
      { name: 'a', status: 'created' },
      { name: 'c', status: 'deleted' },
    ]);

    // A deletion, not yet committed: the reconcile waits, then declares the schedule again.
    await a.begin();
    expect(await a.query("select ripresa_v1.delete_schedule('a') as s")).toEqual([{ s: 'deleted' }]);
    const again = b.start(RECONCILE, ['app', items('a')]);
    await b.expectBlocked({ by: a, on: 'transactionid' });
    await a.commit();
    expect(await again).toEqual([{ name: 'a', status: 'created' }]);

    // And the other way round: the put waits for the reconcile that deletes its schedule.
    await b.begin();
    expect(await b.query(RECONCILE, ['app', items('z')])).toEqual([
      { name: 'a', status: 'deleted' },
      { name: 'z', status: 'created' },
    ]);
    const put = a.start(PUT, ['a', JSON.stringify({ ...job, owner: 'app' })]);
    await a.expectBlocked({ by: b, on: 'transactionid' });
    await b.commit();
    expect(await put).toEqual([{ name: 'a', status: 'created' }]);
    expect(await owned(db, 'app')).toEqual(['a', 'z']);
  });

  test('a REPEATABLE READ snapshot older than another change of the owner fails with 40001 instead of acting', async ({ db, sessions }) => {
    const stale = await sessions.open('stale');
    const calls: [string, string, unknown[]][] = [
      // The owner doesn't exist yet in the snapshot: an empty owner.
      ['reconcile, first declaration', RECONCILE, ['app', items('a')]],
      ['reconcile', RECONCILE, ['app', items('a')]],
      ['put', PUT, ['c', JSON.stringify({ ...job, owner: 'app' })]],
      ['delete', 'select ripresa_v1.delete_schedule($1)', ['b']],
    ];
    for (const [what, sql, params] of calls) {
      await stale.begin('isolation level repeatable read');
      await stale.query('select 1'); // the snapshot
      await db.query(RECONCILE, ['app', items('b')]);
      const error = await sqlError(stale.query(sql, params));
      expect([what, error?.code]).toEqual([what, '40001']);
      await stale.rollback();
      expect(await owned(db, 'app')).toEqual(['b']);
    }
  });
});
