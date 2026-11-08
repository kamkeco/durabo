// Retention and purge delete a finished task's message logs and stream (contract section "Durable
// AI agents (E22)"; section 8, "Retention"). retention_rows drains log_entries, logs and log_counts,
// then stream_chunks and stream_heads, in bounded chunks taken without waiting, before the task,
// every row counted against the batch's bound (rule f); the task row goes only once none of them
// names it. A batch that deletes part of a task's history without its row marks it (tasks.deleting),
// and resume and rerun answer not_found from then on. Before this round a finished task with a log
// or a stream failed its delete on the foreign key (23503) and stayed, loudly.

import { expect, test } from '../../fixtures/index.ts';
import type { TestDb } from '../../fixtures/index.ts';
import { Engine } from '../engine/helpers.ts';
import { append, streamAppend } from './helpers.ts';

const TABLES = ['log_entries', 'logs', 'log_counts', 'stream_chunks', 'stream_heads'] as const;

/** A task's rows in each of E22's five history tables. */
async function rows(e: Engine, id: string): Promise<Record<string, number>> {
  return e.one(
    `select ${TABLES.map((t) => `(select count(*)::int from ripresa.${t} where task_id = $1) as ${t}`).join(', ')}`,
    [id],
  );
}

/** Rows in E22's five history tables whose task is gone (the orphan check). */
async function orphans(e: Engine): Promise<number> {
  const r = await e.one<{ n: number }>(
    `select (${TABLES.map((t) => `(select count(*)::int from ripresa.${t} as x where not exists (select 1 from ripresa.tasks as t where t.id = x.task_id))`).join(' + ')}) as n`,
  );
  return r.n;
}

/** Records every write of the mark in the test database, so a test can count them. */
async function recordMarks(db: TestDb): Promise<void> {
  await db.query(`create table public.marks (task_id uuid);
    create function public.record_mark() returns trigger language plpgsql as $$
      begin insert into public.marks values (new.id); return null; end $$;
    create trigger record_mark after update of deleting on ripresa.tasks
      for each row when (new.deleting and not old.deleting) execute function public.record_mark();`);
}

/**
 * A task of queue q, completed, that appended `appends` log appends of 100 entries each to log
 * 'chat' and `chunks` chunks to its stream (whose ring keeps `keep`).
 */
async function finishedWith(e: Engine, appends: number, entriesEach: number, chunks: number): Promise<string> {
  const id = await e.enqueue('q', 'job', {});
  const c = await e.claimOne('q');
  expect(c.task_id).toBe(id);
  for (let s = 0; s < appends; s++) {
    const values = Array.from({ length: entriesEach }, (_, i) => ({ turn: s, i }));
    expect((await append(e, c, s, 'chat', values)).status).toBe('stored');
  }
  if (chunks > 0) {
    expect((await streamAppend(e, c, appends, 1, Array.from({ length: chunks }, (_, i) => `t${i}`))).status).toBe('stored');
  }
  expect(await e.complete(c, null)).toBe('ok');
  return id;
}

async function queue(e: Engine, retentionMs: number, keep: number): Promise<void> {
  await e.putQueue('q', { retention_ms: retentionMs });
  await e.query("update ripresa.queues set stream_keep = $1 where name = 'q'", [keep]);
}

test.describe("retention and purge delete a task's logs and stream", () => {
  test("a finished task's 500-entry log and full ring go across batches within rule (f): marked between them, refused by resume and rerun, nothing left after", async ({ db }) => {
    await recordMarks(db);
    const e = await Engine.open(db);
    await queue(e, 0, 100);
    // 5 log checkpoints, 1 attempt, 500 entries, a directory row and a count; the ring full at 100
    // of 150 chunks, and the head: 609 rows of history.
    const id = await finishedWith(e, 5, 100, 150);
    expect(await rows(e, id)).toEqual({ log_entries: 500, logs: 1, log_counts: 1, stream_chunks: 100, stream_heads: 1 });

    // The first batch's room, 495 rows (one candidate's four and the cursor's one of 500): the
    // checkpoints, the attempt and 489 entries. The task stays, marked.
    expect((await e.tick(60_000)).report.retention).toMatchObject({ deleted: 0, history: 495, errors: 0 });
    expect(await rows(e, id)).toEqual({ log_entries: 11, logs: 1, log_counts: 1, stream_chunks: 100, stream_heads: 1 });
    expect(await e.query('select deleting from ripresa.tasks where id = $1', [id])).toEqual([{ deleting: true }]);
    expect(await e.query('select ripresa_v1.resume($1) as s', [id])).toEqual([{ s: 'not_found' }]);
    expect(await e.query('select status as s from ripresa_v1.rerun($1)', [id])).toEqual([{ s: 'not_found' }]);

    // The next tick, its deferred row's room 496: the rest (11 + 1 + 1 + 100 + 1), then the task.
    expect((await e.tick(60_000)).report.retention).toMatchObject({ deleted: 1, history: 114, errors: 0 });
    expect(await e.query('select id from ripresa.tasks where id = $1', [id])).toEqual([]);
    expect(await rows(e, id)).toEqual({ log_entries: 0, logs: 0, log_counts: 0, stream_chunks: 0, stream_heads: 0 });
    expect(await orphans(e)).toBe(0);
    expect(await e.query('select task_id from public.marks')).toEqual([{ task_id: id }]);
    expect(await e.query("select count(*)::int as n from ripresa.maintenance_errors where job = 'retention'")).toEqual([{ n: 0 }]);
  });

  test('a task with a log and a stream deleted whole in one batch is never marked', async ({ db }) => {
    await recordMarks(db);
    const e = await Engine.open(db);
    await queue(e, 0, 10);
    // 1 checkpoint, 1 attempt, 3 entries, a directory row, a count, 10 of 12 chunks, the head.
    const id = await finishedWith(e, 1, 3, 12);
    expect((await e.tick(60_000)).report.retention).toMatchObject({ deleted: 1, history: 18, errors: 0 });
    expect(await rows(e, id)).toEqual({ log_entries: 0, logs: 0, log_counts: 0, stream_chunks: 0, stream_heads: 0 });
    expect(await e.query('select task_id from public.marks')).toEqual([]);
    expect(await orphans(e)).toBe(0);
  });

  test("purge's path: purge deletes a task's logs and stream; one whose log entry another transaction holds is scheduled, marked and refused, and retention finishes it", async ({ db, sessions }) => {
    await recordMarks(db);
    const e = await Engine.open(db);
    await queue(e, 86_400_000, 10);
    const whole = await finishedWith(e, 2, 50, 20);
    const held = await finishedWith(e, 2, 50, 20);
    expect(await e.query('select * from ripresa_v1.purge($1::uuid[], $2)', [[whole], 'asked'])).toEqual([{ task_id: whole, status: 'purged' }]);
    expect(await rows(e, whole)).toEqual({ log_entries: 0, logs: 0, log_counts: 0, stream_chunks: 0, stream_heads: 0 });
    expect(await e.query('select task_id from public.marks')).toEqual([]);

    // Another session holds one entry: purge deletes the rest and leaves the task to retention.
    const holder = await sessions.holding('holder', 'select 1 from ripresa.log_entries where task_id = $1 and position = 0 for update', [held]);
    expect(await e.query('select * from ripresa_v1.purge($1::uuid[], $2)', [[held], 'asked'])).toEqual([{ task_id: held, status: 'scheduled' }]);
    expect(await rows(e, held)).toEqual({ log_entries: 1, logs: 0, log_counts: 0, stream_chunks: 0, stream_heads: 0 });
    expect(await e.query('select task_id from public.marks')).toEqual([{ task_id: held }]);
    expect(await e.query('select ripresa_v1.resume($1) as s', [held])).toEqual([{ s: 'not_found' }]);
    expect(await e.query('select status as s from ripresa_v1.rerun($1)', [held])).toEqual([{ s: 'not_found' }]);
    await holder.rollback();
    expect((await e.tick(60_000)).report.retention).toMatchObject({ deleted: 1, history: 1, errors: 0 });
    expect(await e.query('select id from ripresa.tasks where id = any ($1::uuid[])', [[whole, held]])).toEqual([]);
    expect(await orphans(e)).toBe(0);
  });
});
