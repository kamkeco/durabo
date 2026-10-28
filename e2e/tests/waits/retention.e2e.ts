// Retention keeps a finished task while its parent may still wait for it, or while it has
// children, and the delete guard enforces that for any delete, race-safely against spawn and wait
// registration at every isolation level. A child gone without a record is an error, never null.

import { expect, test } from '../../fixtures/index.ts';
import { type Claimed, Engine } from '../engine/helpers.ts';
import { LEVELS, childWaitAt, sessionAt, spawn, waitTasks } from './helpers.ts';

const CAPS = [
  { task: 'parent', version: 1 },
  { task: 'child', version: 1 },
];
const WAIT_SQL = 'select * from ripresa_v1.wait_tasks($1, $2, $3, $4, $5, $6::uuid[])';

/** A parent with two children on a queue whose finished tasks retention may delete at once. */
async function family(e: Engine) {
  await e.putQueue('q', { retention_ms: 0 });
  const parent = await e.enqueue('q', 'parent', {});
  const p = await e.claimOne('q', { caps: CAPS });
  const kids = [(await spawn(e, p, 0, 's0', 'child', {})).child_id as string, (await spawn(e, p, 1, 's1', 'child', {})).child_id as string];
  const claimed = await e.claim('q', { caps: CAPS, limit: 2 });
  const leases = kids.map((id) => claimed.find((c) => c.task_id === id) as Claimed);
  return { parent, p, kids, leases };
}

const exists = async (e: Engine, id: string) => (await e.query('select 1 from ripresa.tasks where id = $1', [id])).length === 1;

test.describe('retention of waits and child workflows', () => {
  test("a finished child stays while its parent may wait for it, and goes once a wait recorded it", async ({ db }) => {
    const e = await Engine.open(db);
    const { parent, p, kids, leases } = await family(e);
    expect(await e.complete(leases[0]!, 'first')).toBe('ok');
    await e.tick();
    expect(await exists(e, kids[0]!)).toBe(true);
    // Deleting it any other way is refused too.
    await e.query('delete from ripresa.tasks where id = $1', [kids[0]]);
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
    // Recorded: the parent no longer needs them, though it isn't finished.
    await e.tick();
    expect([await exists(e, kids[0]!), await exists(e, kids[1]!), await exists(e, parent)]).toEqual([false, false, true]);
  });

  test('a finished root with a live descendant is kept, and a tree goes leaves first', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { retention_ms: 0 });
    const root = await e.enqueue('q', 'parent', {});
    const p = await e.claimOne('q', { caps: CAPS });
    const child = (await spawn(e, p, 0, 's', 'child', {})).child_id as string;
    const c = await e.claimOne('q', { caps: CAPS });
    expect(await e.complete(p, null)).toBe('ok');
    // The cascade asks the running child to cancel; retention keeps the root it still has.
    await e.tick();
    await e.tick();
    expect(await exists(e, root)).toBe(true);
    const grandchild = (await spawn(e, c, 0, 'g', 'child', {})).child_id as string;
    expect(await e.query('select root_id, parent_id from ripresa.tasks where id = $1', [grandchild])).toEqual([{ root_id: root, parent_id: child }]);
    expect(await e.acknowledgeCancel(c)).toBe('cancelled');
    // Each pass deletes what nothing needs any more, never a task whose descendants remain.
    for (let pass = 0; pass < 6; pass++) {
      await e.tick();
      const left = await e.query<{ id: string; parent_id: string | null }>('select id, parent_id from ripresa.tasks');
      const ids = new Set(left.map((t) => t.id));
      for (const t of left) if (t.parent_id) expect(ids.has(t.parent_id)).toBe(true);
    }
    expect(await e.query('select id from ripresa.tasks')).toEqual([]);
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
      await ticker.query('select * from ripresa_v1.tick(null, 1000)').catch(() => undefined);
      await ticker.rollback();
      await worker.commit();
      await ticker.query('select * from ripresa_v1.tick(null, 1000)');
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
    await e.query('alter table ripresa.tasks disable trigger tasks_retention_guard');
    await e.query('delete from ripresa.tasks where id = $1', [kids[0]]);
    await e.query('alter table ripresa.tasks enable trigger tasks_retention_guard');
    expect(await e.complete(leases[1]!, 'second')).toBe('ok');
    expect(await e.one('select state, error ->> $2 as type from ripresa.tasks where id = $1', [parent, 'type'])).toEqual({
      state: 'quarantined',
      type: 'missing_child',
    });
    expect(await e.query('select * from ripresa.wait_results where task_id = $1', [parent])).toEqual([]);
    expect(await e.query('select 1 from ripresa.waits where task_id = $1', [parent])).toEqual([]);
  });
});
