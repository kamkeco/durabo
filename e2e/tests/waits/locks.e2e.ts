// tick never waits on a row that names a task (contract section 8, rule c): a lock another
// transaction holds on a wait row alone, or on a message of an expired task, doesn't conflict with
// the task's row lock, so taking the task isn't enough. Each job that deletes such a row takes it
// without waiting first and leaves its unit for later, counted as locked, while the rest moves on.

import { expect, test } from '../../fixtures/index.ts';
import { Engine } from '../engine/helpers.ts';
import { receive, send, spawn, tickWatched, waitTasks } from './helpers.ts';

const CAPS = [
  { task: 'parent', version: 1 },
  { task: 'child', version: 1 },
  { task: 'job', version: 1 },
];
const WAIT_ROW = 'select 1 from ripresa.waits where task_id = $1 for update';
const stateOf = async (e: Engine, id: string) => (await e.one<{ state: string }>('select state from ripresa_test.tasks where id = $1', [id])).state;

/** A parent waiting for all of its one child, which `childOptions` configures; both ids. */
async function waitingParent(e: Engine, childOptions: Record<string, unknown>) {
  const parent = await e.enqueue('q', 'parent', {});
  const p = await e.claimOne('q', { caps: CAPS });
  const child = (await spawn(e, p, 0, 'spawn', 'child', {}, { queue: 'kids', ...childOptions })).child_id as string;
  expect((await waitTasks(e, p, 1, 'kids', [child])).status).toBe('waiting');
  return { parent, child };
}

test.describe('a row that names a task never makes tick wait', () => {
  test('waits: a held wait row leaves its timeout for later, and the tick goes on', async ({ db, sessions }) => {
    const e = await Engine.open(db);
    await e.enqueue('q', 'job', {});
    await e.enqueue('q', 'job', {});
    const [held, free] = await e.claim('q', { caps: CAPS, limit: 2 });
    for (const c of [held!, free!]) expect((await receive(e, c, 0, 'r', 't', 1_000)).status).toBe('waiting');
    const holder = await sessions.holding('holder', WAIT_ROW, [held!.task_id]);
    await e.advance(2_000);
    const watched = await tickWatched(db, e);
    expect(watched.blocked).toBeNull();
    expect(watched.report!.waits).toMatchObject({ resolved: 1, locked: 1, errors: 0, quarantined: 0 });
    expect([await stateOf(e, held!.task_id), await stateOf(e, free!.task_id)]).toEqual(['waiting', 'ready']);
    await holder.rollback();
    expect((await e.tick(60_000)).report.waits).toMatchObject({ resolved: 1, locked: 0 });
    expect(await stateOf(e, held!.task_id)).toBe('ready');
  });

  test("deadlines: a held wait row, the task's own or its parent's, leaves the failure for later", async ({ db, sessions }) => {
    const e = await Engine.open(db);
    // A waiting task past its total deadline, and a child past its own whose parent waits for it.
    await e.enqueue('q', 'job', {}, { deadlines: { total_ms: 1_000 } });
    const own = await e.claimOne('q', { caps: CAPS });
    expect((await receive(e, own, 0, 'r', 't')).status).toBe('waiting');
    const { parent, child } = await waitingParent(e, { deadlines: { total_ms: 1_000 } });
    const holders = [await sessions.holding('own', WAIT_ROW, [own.task_id]), await sessions.holding('parent', WAIT_ROW, [parent])];
    await e.advance(2_000);
    const watched = await tickWatched(db, e);
    expect(watched.blocked).toBeNull();
    expect(watched.report!.deadlines).toMatchObject({ failed: 0, locked: 2, errors: 0, quarantined: 0 });
    expect([await stateOf(e, own.task_id), await stateOf(e, child), await stateOf(e, parent)]).toEqual(['waiting', 'ready', 'waiting']);
    for (const h of holders) await h.rollback();
    expect((await e.tick(60_000)).report.deadlines).toMatchObject({ failed: 2, locked: 0 });
    expect([await stateOf(e, own.task_id), await stateOf(e, child), await stateOf(e, parent)]).toEqual(['failed', 'failed', 'ready']);
  });

  test("running: a held wait row of the parent a reaped child's failure resolves leaves the reap for later", async ({ db, sessions }) => {
    const e = await Engine.open(db);
    // The child's lease and total deadline both pass: the reaper fails it (a lost lease alone retries,
    // charged to the recovery budget, revised OI-14).
    const { parent, child } = await waitingParent(e, { max_attempts: 1, deadlines: { total_ms: 1_500 } });
    await e.claimOne('kids', { caps: CAPS, leaseMs: 1_000 });
    const holder = await sessions.holding('parent', WAIT_ROW, [parent]);
    await e.advance(2_000);
    const watched = await tickWatched(db, e);
    expect(watched.blocked).toBeNull();
    expect(watched.report!.running).toMatchObject({ processed: 0, locked: 1, errors: 0, quarantined: 0 });
    expect([await stateOf(e, child), await stateOf(e, parent)]).toEqual(['running', 'waiting']);
    await holder.rollback();
    expect((await e.tick(60_000)).report.running).toMatchObject({ deadline_total: 1, locked: 0 });
    expect([await stateOf(e, child), await stateOf(e, parent)]).toEqual(['failed', 'ready']);
  });

  test("cascade: a held wait row of a child to cancel, a final parent's or an abandoned one, leaves it for later", async ({ db, sessions }) => {
    const e = await Engine.open(db);
    // A parent that finished with a child waiting on a message, and one whose wait with a timeout of
    // 0 abandoned another such child.
    const finished = await e.enqueue('q', 'parent', {});
    const f = await e.claimOne('q', { caps: CAPS });
    const orphan = (await spawn(e, f, 0, 'spawn', 'child', {}, { queue: 'kids' })).child_id as string;
    expect(await e.complete(f, null)).toBe('ok');
    await e.enqueue('q', 'parent', {});
    const a = await e.claimOne('q', { caps: CAPS });
    const abandoned = (await spawn(e, a, 0, 'spawn', 'child', {}, { queue: 'kids' })).child_id as string;
    for (const c of await e.claim('kids', { caps: CAPS, limit: 2 })) expect((await receive(e, c, 0, 'r', 't')).status).toBe('waiting');
    expect((await waitTasks(e, a, 1, 'kids', [abandoned], 'all', 0)).outcome).toEqual({ outcome: 'timeout' });
    const holders = [await sessions.holding('orphan', WAIT_ROW, [orphan]), await sessions.holding('abandoned', WAIT_ROW, [abandoned])];
    const watched = await tickWatched(db, e);
    expect(watched.blocked).toBeNull();
    expect(watched.report!.cascade).toMatchObject({ cancelled: 0, queued: 1, errors: 0, quarantined: 0 });
    expect(Number(watched.report!.cascade!.locked)).toBeGreaterThanOrEqual(2);
    expect([await stateOf(e, orphan), await stateOf(e, abandoned)]).toEqual(['waiting', 'waiting']);
    for (const h of holders) await h.rollback();
    await e.advance(1_000);
    expect((await e.tick(60_000)).report.cascade).toMatchObject({ cancelled: 2, errors: 0 });
    expect([await stateOf(e, orphan), await stateOf(e, abandoned), await stateOf(e, finished)]).toEqual(['cancelled', 'cancelled', 'succeeded']);
  });

  test("cascade: a held final parent at the head is counted as locked and set aside, the families behind it go on, and the next tick passes over it", async ({ db, sessions }) => {
    const e = await Engine.open(db);
    // Three parents that finish in turn, each leaving a ready child: the first is the cascade's head.
    const families: { parent: string; child: string }[] = [];
    for (let i = 0; i < 3; i++) {
      const parent = await e.enqueue('q', 'parent', {});
      const p = await e.claimOne('q', { caps: CAPS });
      const child = (await spawn(e, p, 0, 'spawn', 'child', {}, { queue: 'kids' })).child_id as string;
      expect(await e.complete(p, null)).toBe('ok');
      families.push({ parent, child });
      await e.advance(10);
    }
    const [head, ...rest] = families;
    // The row the cascade locks for a final parent: its ripresa.final_parents row (E17's layout).
    const holder = await sessions.holding('head', 'select 1 from ripresa.final_parents where task_id = $1 for no key update', [head!.parent]);
    const watched = await tickWatched(db, e);
    expect(watched.blocked).toBeNull();
    // Rule (c): the held family is skipped and counted; rule (d): set aside for a second.
    expect(watched.report!.cascade).toMatchObject({ cancelled: 2, locked: 1, errors: 0 });
    expect(await Promise.all(families.map((f) => stateOf(e, f.child)))).toEqual(['ready', 'cancelled', 'cancelled']);
    expect(await e.query('select reason from ripresa.tick_deferrals where job = 11 and task_id = $1', [head!.parent])).toEqual([{ reason: 'locked' }]);
    // Still held, within the second: the next tick's selector passes over it, examining nothing.
    expect((await e.tick(60_000)).report.cascade).toMatchObject({ cancelled: 0, locked: 0, errors: 0 });
    expect(await stateOf(e, head!.child)).toBe('ready');
    await holder.rollback();
    await e.advance(1_000);
    expect((await e.tick(60_000)).report.cascade).toMatchObject({ cancelled: 1, locked: 0, errors: 0 });
    expect(await stateOf(e, head!.child)).toBe('cancelled');
    expect(rest).toHaveLength(2);
  });

  test('retention: a held message of an expired task keeps the task, and the tick goes on', async ({ db, sessions }) => {
    const e = await Engine.open(db);
    // E17: a retention fence settled at now first (a throwaway task, the tick that publishes the
    // fence and the one that settles it): a held row's xid would hold the seal's barrier, and the
    // tasks finishing at this instant register themselves in the cursor's deferrals instead.
    await e.putQueue('fence', { retention_ms: 0 });
    await e.enqueue('fence', 'job', {});
    expect(await e.complete(await e.claimOne('fence', { caps: CAPS }), null)).toBe('ok');
    expect((await e.tick(60_000)).report.retention).toMatchObject({ fence_published: true });
    expect((await e.tick(60_000)).report.retention).toMatchObject({ deleted: 1 });
    await e.putQueue('q', { retention_ms: 0 });
    const ids = [await e.enqueue('q', 'job', {}), await e.enqueue('q', 'job', {})];
    for (const id of ids) expect((await send(e, id, 't', 1)).status).toBe('queued');
    for (const c of await e.claim('q', { caps: CAPS, limit: 2 })) expect(await e.complete(c, null)).toBe('ok');
    const holder = await sessions.holding('holder', 'select 1 from ripresa.messages where task_id = $1 for update', [ids[0]]);
    const watched = await tickWatched(db, e);
    expect(watched.blocked).toBeNull();
    expect(watched.report!.retention).toMatchObject({ deleted: 1, errors: 0 });
    expect(await e.query("select id from ripresa_test.tasks where queue = 'q'")).toEqual([{ id: ids[0] }]);
    await holder.rollback();
    await e.advance(1_000);
    expect((await e.tick(60_000)).report.retention).toMatchObject({ deleted: 1, errors: 0 });
    expect(await e.query("select id from ripresa_test.tasks where queue = 'q'")).toEqual([]);
  });
});
