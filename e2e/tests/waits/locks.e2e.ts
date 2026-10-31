// tick never waits on a row that names a task (contract section 8, rule c): a lock another
// transaction holds on a wait row alone, or on a message of an expired task, doesn't conflict with
// the task's row lock, so taking the task isn't enough. Each job that deletes such a row takes it
// without waiting first and leaves its unit for later, counted as locked, while the rest moves on.

import { expect, test } from '../../fixtures/index.ts';
import type { TestDb } from '../../fixtures/index.ts';
import { Engine, pause } from '../engine/helpers.ts';
import { receive, send, spawn, waitTasks } from './helpers.ts';

const CAPS = [
  { task: 'parent', version: 1 },
  { task: 'child', version: 1 },
  { task: 'job', version: 1 },
];
const WAIT_ROW = 'select 1 from ripresa.waits where task_id = $1 for update';
type Report = Record<string, Record<string, unknown>>;

/**
 * Runs a tick on `e` with no lock_timeout, watching its backend from another connection: if it ever
 * waits on a heavyweight lock, the wait event is recorded and the tick cancelled, so a regression
 * fails here instead of hanging. Returns the wait event (null when it never waited) and the report.
 */
async function tickWatched(db: TestDb, e: Engine): Promise<{ blocked: string | null; report: Report | null }> {
  await e.query('set lock_timeout = 0');
  expect((await e.one<{ v: string }>("select current_setting('lock_timeout') as v")).v).toBe('0');
  const pid = await e.pid();
  let settled = false;
  const pending = e.tick(60_000).then(
    (t) => t.report as Report,
    () => null,
  );
  void pending.finally(() => {
    settled = true;
  });
  let blocked: string | null = null;
  while (!settled) {
    const [row] = await db.query<{ type: string | null; event: string | null }>(
      'select wait_event_type as type, wait_event as event from pg_stat_activity where pid = $1',
      [pid],
    );
    if (row?.type === 'Lock') {
      blocked = row.event;
      await db.query('select pg_cancel_backend($1)', [pid]);
      break;
    }
    await pause(5);
  }
  return { blocked, report: await pending };
}

const stateOf = async (e: Engine, id: string) => (await e.one<{ state: string }>('select state from ripresa.tasks where id = $1', [id])).state;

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
    const { parent, child } = await waitingParent(e, { max_attempts: 1 });
    await e.claimOne('kids', { caps: CAPS, leaseMs: 1_000 });
    const holder = await sessions.holding('parent', WAIT_ROW, [parent]);
    await e.advance(2_000);
    const watched = await tickWatched(db, e);
    expect(watched.blocked).toBeNull();
    expect(watched.report!.running).toMatchObject({ processed: 0, locked: 1, errors: 0, quarantined: 0 });
    expect([await stateOf(e, child), await stateOf(e, parent)]).toEqual(['running', 'waiting']);
    await holder.rollback();
    expect((await e.tick(60_000)).report.running).toMatchObject({ reaped: 1, locked: 0 });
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

  test('retention: a held message of an expired task keeps the task, and the tick goes on', async ({ db, sessions }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { retention_ms: 0 });
    const ids = [await e.enqueue('q', 'job', {}), await e.enqueue('q', 'job', {})];
    for (const id of ids) expect((await send(e, id, 't', 1)).status).toBe('queued');
    for (const c of await e.claim('q', { caps: CAPS, limit: 2 })) expect(await e.complete(c, null)).toBe('ok');
    const holder = await sessions.holding('holder', 'select 1 from ripresa.messages where task_id = $1 for update', [ids[0]]);
    const watched = await tickWatched(db, e);
    expect(watched.blocked).toBeNull();
    expect(watched.report!.retention).toMatchObject({ deleted: 1, errors: 0 });
    expect(await e.query('select id from ripresa.tasks')).toEqual([{ id: ids[0] }]);
    await holder.rollback();
    await e.advance(1_000);
    expect((await e.tick(60_000)).report.retention).toMatchObject({ deleted: 1, errors: 0 });
    expect(await e.query('select id from ripresa.tasks')).toEqual([]);
  });
});
