// tick's history job, job 72 (E17, P3; docs/design/upgrades-and-history.md, "P3. History that
// moves after the final transition"; 445_tick_history.sql): the history a final transition left
// pending moves into the task's bucket, a task a batch, at most 500 rows and 8 MiB a batch, under
// the finished row's lock; the last batch clears history_pending and the task's history_moves row.
// A task being deleted is passed over, a task another transaction holds is deferred for a second,
// and the job runs at READ COMMITTED only.

import { expect, test } from '../../fixtures/index.ts';
import { Engine } from '../engine/helpers.ts';
import { buckets, history, place, running } from './helpers.ts';

type Report = Record<string, unknown> & { history: Record<string, unknown> };

async function tick(e: Engine): Promise<Report> {
  return (await e.one<{ report: Report }>('select report from ripresa_v1.tick(null, 5000)')).report;
}

test.describe('job 72, the history job (P3)', () => {
  test('a pending history moves into its bucket in batches of at most 500 rows, oldest first, and the last clears the flag and the row', async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', {});
    const { id, lease } = await running(e, 1_200);
    expect(await e.complete(lease, null)).toBe('ok');
    expect(await place(e, id)).toEqual({ place: 'bucket', state: 'succeeded', pending: true });
    expect(await history(e, id)).toMatchObject({ checkpoints: { live: 700, finished: 500 }, attempts: { live: 1, finished: 0 } });
    // One batch by hand: 500 rows, the bound inclusive, the oldest first.
    await e.query('begin');
    expect(await e.one('select ripresa.history_job_rows($1) as r', [id])).toEqual({ r: { moved: 500, done: 0 } });
    expect(await e.one<{ lo: number; hi: number }>('select min(seq) as lo, max(seq) as hi from ripresa.checkpoints where task_id = $1', [id]))
      .toEqual({ lo: 1000, hi: 1199 });
    await e.query('rollback');
    expect(((await tick(e)).history as { next_due_at: string | null }).next_due_at).toBeNull();
    expect(await place(e, id)).toEqual({ place: 'bucket', state: 'succeeded', pending: false });
    expect(await history(e, id)).toMatchObject({ checkpoints: { live: 0, finished: 1_200 }, attempts: { live: 0, finished: 1 } });
    expect(await e.query('select 1 from ripresa.history_moves where task_id = $1', [id])).toEqual([]);
    // Every row once, in the task's bucket's partition.
    expect(await e.one(`select count(*)::int as n, count(distinct seq)::int as d, count(distinct c.bucket_at)::int as b
                        from ripresa.finished_checkpoints as c where c.task_id = $1`, [id])).toEqual({ n: 1_200, d: 1_200, b: 1 });
  });

  test('a batch moves at most 8 MiB, and the tick reports what it moved', async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', {});
    const { id, lease } = await running(e, 0);
    // 60 checkpoints of 200 KiB: 5 fit the transition's 1 MiB, 40 a batch's 8 MiB.
    await e.query(`insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at)
                   select $1, g, 'step', 's', jsonb_build_object('outcome', 'value', 'value', repeat('x', 200 * 1024)), $2, ripresa.now()
                   from generate_series(0, 59) as g`, [id, lease.epoch]);
    expect(await e.complete(lease, null)).toBe('ok');
    const before = (await history(e, id)).checkpoints!.finished;
    expect(before).toBe(5);
    await e.query('begin');
    const one = (await e.one<{ r: { moved: number; done: number } }>('select ripresa.history_job_rows($1) as r', [id])).r;
    const bytes = (await e.one<{ b: string }>(`select coalesce(sum(stored_size), 0)::text as b from ripresa.finished_checkpoints
                                               where task_id = $1 and seq >= $2`, [id, before])).b;
    await e.query('rollback');
    expect(one).toEqual({ moved: 40, done: 0 });
    expect(Number(bytes)).toBeLessThanOrEqual(8 * 1024 * 1024);
    const report = await tick(e);
    expect(report.history).toMatchObject({ moved: 56, tasks_done: 1, batches: 2, locked: 0, errors: 0 });
    expect(await history(e, id)).toMatchObject({ checkpoints: { live: 0, finished: 60 }, attempts: { live: 0, finished: 1 } });
  });

  test('a task whose deletion has begun is passed over and isn\'t due; one held elsewhere is deferred, then moved', async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', {});
    const marked = await running(e, 600);
    expect(await e.complete(marked.lease, null)).toBe('ok');
    await e.query('update ripresa.finished set deleting = true where id = $1', [marked.id]);
    let report = await tick(e);
    expect(report.history).toMatchObject({ moved: 0, next_due_at: null });
    expect(await place(e, marked.id)).toMatchObject({ pending: true });
    expect((await history(e, marked.id)).checkpoints).toEqual({ live: 100, finished: 500 });

    const held = await running(e, 600);
    expect(await e.complete(held.lease, null)).toBe('ok');
    const other = await db.session();
    await other.query('begin');
    await other.query('select 1 from ripresa.finished where id = $1 for update', [held.id]);
    report = await tick(e);
    expect(report.history).toMatchObject({ moved: 0, locked: 1 });
    expect(await place(e, held.id)).toMatchObject({ pending: true });
    await other.query('rollback');
    await e.advance(2_000);
    report = await tick(e);
    expect(report.history).toMatchObject({ moved: 101, tasks_done: 1, locked: 0 });
    expect(await place(e, held.id)).toEqual({ place: 'bucket', state: 'succeeded', pending: false });
    expect(await e.query("select 1 from ripresa.tick_deferrals where job = 72")).toEqual([]);
  });

  test('at REPEATABLE READ the job is skipped, and says why', async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', {});
    const { id, lease } = await running(e, 600);
    expect(await e.complete(lease, null)).toBe('ok');
    await e.query('begin isolation level repeatable read');
    const report = await tick(e);
    await e.query('commit');
    expect(report.history).toMatchObject({ skipped: true, reason: 'job 72 runs at READ COMMITTED only' });
    expect(report.skipped).toContain('history');
    expect(await place(e, id)).toMatchObject({ pending: true });
  });
});
