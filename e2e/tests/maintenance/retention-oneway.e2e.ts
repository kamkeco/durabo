// A task's deletion is one-way once it starts (B4-R3; contract section 8, "Retention", **A deletion
// is one-way once it starts**). Retention deletes a task's history in bounded chunks and the task row
// only once nothing names it, so a task whose history spans batches stays in ripresa.tasks with part
// of its history between ticks. At 742c615 resume answered `resumed` for it, and its handler would
// replay without the deleted checkpoints, repeating their effects (GPT-6 Astra's
// partial_history_then_resume_existing_engine: 501 checkpoints, a batch deletes 496, 5 left). Now
// the transaction that deletes its first row of history marks the row (tasks.deleting), and from
// that commit resume and rerun answer not_found, at every isolation level, the keep rule never keeps
// it again, and task_detail says so. A task deleted whole in one batch is never marked.

import { expect, test } from '../../fixtures/index.ts';
import type { TestDb } from '../../fixtures/index.ts';
import { BOOM, Engine } from '../engine/helpers.ts';
import { settlePublished } from '../layout/helpers.ts';
import { LEVELS, sessionAt, settle, spawn } from '../waits/helpers.ts';

const CAPS = [
  { task: 'parent', version: 1 },
  { task: 'child', version: 1 },
  { task: 'job', version: 1 },
];
const TICK_SQL = 'select * from ripresa_v1.tick(null, 60000)';
const ACTIONS = {
  resume: 'select ripresa_v1.resume($1) as s',
  rerun: 'select status as s from ripresa_v1.rerun($1)',
} as const;

/** Writes n checkpoints for a claimed task, as its handler would have. */
async function checkpoints(e: Engine, id: string, n: number): Promise<void> {
  await e.query(
    `insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at)
     select $1, g, 'step', 's', '{"outcome": "value", "value": 1}', 1, ripresa.now() from generate_series(0, $2::int - 1) as g`,
    [id, n],
  );
}

/** A task in queue `queue` (retention 0) with n checkpoints and one attempt, failed for good. */
async function failedWith(e: Engine, n: number, queue = 'q', task = 'job'): Promise<string> {
  const id = await e.enqueue(queue, task, {});
  const lease = await e.claimOne(queue, { caps: CAPS });
  expect(lease.task_id).toBe(id);
  await checkpoints(e, id, n);
  expect((await e.fail(lease, BOOM, false)).status).toBe('failed');
  return id;
}

async function history(e: Engine, id: string): Promise<number> {
  return (await e.one<{ n: number }>('select count(*)::int as n from ripresa.checkpoints where task_id = $1', [id])).n;
}

/** Records every write of the mark in the test database, so a test can count them. */
async function recordMarks(db: TestDb): Promise<void> {
  await db.query(`create table public.marks (task_id uuid);
    create function public.record_mark() returns trigger language plpgsql as $$
      begin insert into public.marks values (new.id); return null; end $$;
    create trigger record_mark after update of deleting on ripresa.finished
      for each row when (new.deleting and not old.deleting) execute function public.record_mark();
    create trigger record_mark after update of deleting on ripresa.finished_overflow
      for each row when (new.deleting and not old.deleting) execute function public.record_mark();`);
}

test.describe('a deletion is one-way once it starts', () => {
  for (const level of LEVELS) {
    for (const [action, sql] of Object.entries(ACTIONS)) {
      test(`${action} at ${level}, waiting on the batch that deletes part of a failed task's history, answers not_found, and the next tick finishes the deletion`, async ({
        db,
        sessions,
      }) => {
        const e = await Engine.open(db);
        await e.putQueue('q', { retention_ms: 0 });
        const id = await failedWith(e, 501);
        // The fence's publication and settlement first (E17, 430): the cursor deletes nothing past a
        // settled fence, and the admin's snapshot, taken next, mustn't be the one the barrier waits on.
        expect((await e.tick(60_000)).report.retention).toMatchObject({ fence_published: true, deleted: 0 });
        await settlePublished(db, e);

        // The admin's snapshot predates the batch; the batch deletes 495 checkpoints, marks the task
        // and holds its row while the admin's call waits on it.
        const admin = await sessionAt(sessions, 'admin', level);
        await admin.begin();
        expect(await admin.query('select state from ripresa_test.tasks where id = $1', [id])).toEqual([{ state: 'failed' }]);
        const ticker = await sessionAt(sessions, 'ticker', 'read committed');
        await ticker.begin();
        const [tick] = await ticker.query<{ report: Record<string, Record<string, unknown>> }>(TICK_SQL);
        expect(tick!.report.retention).toMatchObject({ deleted: 0, history: 495, errors: 0 });
        const pending = admin.start<{ s: string }>(sql, [id]);
        await admin.expectBlocked();
        await ticker.commit();
        expect(await settle(level, admin, pending, sql, [id])).toEqual([{ s: 'not_found' }]);

        // Nothing revived it: still failed, its checkpoints still 6, no new task.
        expect(await e.query("select id, state from ripresa_test.tasks where queue = 'q'")).toEqual([{ id, state: 'failed' }]);
        expect(await history(e, id)).toBe(6);
        expect(await e.query('select action from ripresa.audit where task_id = $1', [id])).toEqual([]);

        // The next tick deletes the rest, and the task.
        expect((await e.tick(60_000)).report.retention).toMatchObject({ deleted: 1, history: 7, errors: 0 });
        expect(await e.query('select id from ripresa_test.tasks where id = $1', [id])).toEqual([]);
        expect(await e.query(sql, [id])).toEqual([{ s: 'not_found' }]);
      });
    }
  }

  test('a task deleted whole in one batch is never marked; one whose history spans batches is marked once, and task_detail says it is being deleted', async ({ db }) => {
    await recordMarks(db);
    const e = await Engine.open(db);
    await e.putQueue('q', { retention_ms: 0 });
    const small = await failedWith(e, 10);
    expect((await e.tick(60_000)).report.retention).toMatchObject({ fence_published: true, deleted: 0 });
    expect((await e.one<{ t: { deleting: boolean } }>('select ripresa_v1.task_detail($1) as t', [small])).t.deleting).toBe(false);
    expect((await e.tick(60_000)).report.retention).toMatchObject({ deleted: 1, history: 11, errors: 0 });
    expect(await e.query('select task_id from public.marks')).toEqual([]);

    // Finished at the settled fence's instant: its transition registered it (E17, 430), so the
    // deferrals take it, a batch of one candidate (496 rows) each time.
    const big = await failedWith(e, 1200);
    expect((await e.tick(60_000)).report.retention).toMatchObject({ deleted: 0, history: 496 });
    expect((await e.one<{ t: { state: string; deleting: boolean } }>('select ripresa_v1.task_detail($1) as t', [big])).t).toMatchObject({
      state: 'failed',
      deleting: true,
    });
    expect((await e.tick(60_000)).report.retention).toMatchObject({ deleted: 0, history: 496 });
    expect(await history(e, big)).toBe(1200 - 496 - 496);
    expect((await e.tick(60_000)).report.retention).toMatchObject({ deleted: 1, history: 1200 + 1 - 496 - 496 });
    expect(await e.query('select task_id from public.marks')).toEqual([{ task_id: big }]);
  });

  test("purge's path: a purge that deletes part of a task's history marks it, and resume answers not_found", async ({ db, sessions }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { retention_ms: 86_400_000 });
    const id = await failedWith(e, 5);
    // Another session holds one checkpoint: purge deletes the rest and leaves the task to retention.
    const holder = await sessions.holding('holder', 'select 1 from ripresa.checkpoints where task_id = $1 and seq = 0 for update', [id]);
    expect(await e.query('select * from ripresa_v1.purge($1::uuid[], $2)', [[id], 'asked'])).toEqual([{ task_id: id, status: 'scheduled' }]);
    expect(await history(e, id)).toBe(1);
    expect(await e.query('select ripresa_v1.resume($1) as s', [id])).toEqual([{ s: 'not_found' }]);
    expect(await e.query('select status as s from ripresa_v1.rerun($1)', [id])).toEqual([{ s: 'not_found' }]);
    await holder.rollback();
    expect((await e.tick(60_000)).report.retention).toMatchObject({ fence_published: true, deleted: 0 });
    expect((await e.tick(60_000)).report.retention).toMatchObject({ deleted: 1, history: 1, errors: 0 });
    expect(await e.query('select id from ripresa_test.tasks where id = $1', [id])).toEqual([]);
  });

  test('a marked child is never kept again: its parent, final when the deletion began and resumed since, never recorded it', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { retention_ms: 0 });
    await e.putQueue('kids', { retention_ms: 0 });
    await e.enqueue('q', 'parent', {});
    const p = await e.claimOne('q', { caps: CAPS, leaseMs: 600_000 });
    const child = (await spawn(e, p, 0, 'spawn', 'child', {}, { queue: 'kids' })).child_id as string;
    const c = await e.claimOne('kids', { caps: CAPS });
    await checkpoints(e, child, 501);
    expect((await e.fail(c, BOOM, false)).status).toBe('failed');
    expect((await e.fail(p, BOOM, false)).status).toBe('failed');

    expect((await e.tick(60_000)).report.retention).toMatchObject({ fence_published: true, deleted: 0 });
    // The parent is final, so nothing keeps the child: its deletion begins. The parent, which has a
    // child, is kept. Two candidates leave the batch 491 rows of history.
    expect((await e.tick(60_000)).report.retention).toMatchObject({ deleted: 0, kept: 1, history: 491 });
    expect(await history(e, child)).toBe(10);
    // The parent is resumed: running again, it hasn't recorded the child, which would keep it.
    expect(await e.query('select ripresa_v1.resume($1) as s', [p.task_id])).toEqual([{ s: 'resumed' }]);
    expect(await e.query('select ripresa_v1.resume($1) as s', [child])).toEqual([{ s: 'not_found' }]);
    expect((await e.tick(60_000)).report.retention).toMatchObject({ deleted: 1, history: 11 });
    expect(await e.query('select id from ripresa_test.tasks where id = $1', [child])).toEqual([]);
  });
});
