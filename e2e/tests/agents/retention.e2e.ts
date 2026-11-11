// Retention and purge delete a finished agent task's logs and stream in every place (contract
// section "Durable AI agents (E22)"; section 8, "Retention"; E17's layout, B "History tables are a
// list": deletion with the task only). The row-delete cursor (430_tick_retention.sql) and purge
// (435_purge.sql) delete E22's rows members (log_entries, stream_chunks), live and in the finished
// twins, in bounded batches taken without waiting, the task marked deleting once a batch leaves its
// row, and its heads (logs, log_counts, stream_heads) only in the batch that deletes the task row;
// nothing of any member is left whose task is gone.

import { expect, test } from '../../fixtures/index.ts';
import type { TestDb } from '../../fixtures/index.ts';
import { CAPS, Engine } from '../engine/helpers.ts';
import { buckets, place } from '../layout/helpers.ts';
import { append, HEADS, MEMBERS, members, orphans, streamAppend } from './helpers.ts';

type Report = Record<string, Record<string, unknown>>;
const tick = async (e: Engine): Promise<Report> => (await e.one<{ report: Report }>('select report from ripresa_v1.tick(null, 5000)')).report;
const NONE = Object.fromEntries(MEMBERS.map((m) => [m, { live: 0, finished: 0 }]));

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

/** The clock moved early into a bucket, so a task of a 1 h queue finishing now is row_delete (as tests/layout/cursor). */
async function earlyInBucket(e: Engine): Promise<void> {
  await buckets(e);
  const { ms } = await e.one<{ ms: number }>(
    `select ceil(extract(epoch from (b.hi - ripresa.now())) * 1000)::bigint + 60000 as ms
       from ripresa.history_buckets as b
      where b.state = 'open' and b.lo <= ripresa.now() + interval '1 hour' and b.hi > ripresa.now() + interval '1 hour'`,
  );
  await e.advance(Number(ms));
  await buckets(e);
  await tick(e);
}

/** A task of queue q, completed, with `n` entries in log 'chat' and `chunks` chunks, its pending history moved by job 72. */
async function finishedWith(e: Engine, n: number, chunks: number): Promise<string> {
  const id = await e.enqueue('q', 'job', {});
  const l = await e.claimOne('q', { caps: CAPS });
  expect(l.task_id).toBe(id);
  let seq = 0;
  for (let done = 0; done < n; done += 100, seq++) {
    const values = Array.from({ length: Math.min(100, n - done) }, (_, i) => ({ i: done + i }));
    expect((await append(e, l, seq, 'chat', values)).status).toBe('stored');
  }
  if (chunks > 0) expect((await streamAppend(e, l, seq, 1, Array.from({ length: chunks }, (_, i) => `t${i}`))).status).toBe('stored');
  expect(await e.complete(l, null)).toBe('ok');
  for (let i = 0; i < 4 && (await e.query('select 1 from ripresa.history_moves where task_id = $1', [id])).length > 0; i++) await tick(e);
  return id;
}

/** The heads a task still has, in either place. */
async function heads(e: Engine, id: string): Promise<number> {
  const m = await members(e, id);
  return HEADS.reduce((n, h) => n + m[h]!.live + m[h]!.finished, 0);
}

const exists = async (e: Engine, id: string) => (await e.query('select 1 from ripresa_test.tasks where id = $1', [id])).length === 1;

test.describe("retention and purge delete a task's logs and stream in every place", () => {
  test('the cursor deletes a 1,200-entry log and its stream over several batches within rule (f), the heads only in the last, the task marked from the first', async ({ db }) => {
    await recordMarks(db);
    const e = await Engine.open(db);
    await e.putQueue('q', { retention_ms: 3_600_000 });
    await earlyInBucket(e);
    const id = await finishedWith(e, 1_200, 5);
    expect(await e.one('select row_delete from ripresa.finished where id = $1', [id])).toEqual({ row_delete: true });
    expect(await members(e, id)).toMatchObject({ log_entries: { live: 0, finished: 1_200 }, stream_chunks: { live: 0, finished: 5 } });
    expect(await heads(e, id)).toBe(3);
    await e.advance(3_600_000 + 1000);
    expect((await tick(e)).retention).toMatchObject({ fence_published: true, deleted: 0 });
    let batches = 0;
    for (let i = 0; i < 10 && (await exists(e, id)); i++) {
      const r = await tick(e);
      expect(r.retention).toMatchObject({ errors: 0 });
      expect(r.retention!.history as number).toBeLessThanOrEqual(500);
      if ((r.retention!.history as number) > 0) batches++;
      // While the task row stays, every head stays with it.
      if (await exists(e, id)) {
        expect(await heads(e, id)).toBe(3);
        expect(await e.one('select deleting from ripresa.finished where id = $1', [id])).toEqual({ deleting: true });
        expect(await e.one<{ s: string }>('select ripresa_v1.resume($1) as s', [id])).toEqual({ s: 'not_found' });
      }
    }
    expect(await exists(e, id)).toBe(false);
    expect(batches).toBeGreaterThanOrEqual(3);
    expect(await members(e, id)).toEqual(NONE);
    expect(await e.query('select task_id from public.marks')).toEqual([{ task_id: id }]);
    expect(await e.query('select 1 from ripresa.history_moves where task_id = $1', [id])).toEqual([]);
    expect(await orphans(e)).toBe(0);
  });

  test('a task with a log and a stream that fits one batch is deleted whole, heads and all, and never marked', async ({ db }) => {
    await recordMarks(db);
    const e = await Engine.open(db);
    await e.putQueue('q', { retention_ms: 3_600_000 });
    await earlyInBucket(e);
    const id = await finishedWith(e, 3, 12);
    await e.advance(3_600_000 + 1000);
    expect((await tick(e)).retention).toMatchObject({ fence_published: true });
    // 1 checkpoint, 1 attempt, 3 entries, the directory row, the count, 12 chunks, the head.
    expect((await tick(e)).retention).toMatchObject({ deleted: 1, history: 20, errors: 0 });
    expect(await members(e, id)).toEqual(NONE);
    expect(await e.query('select task_id from public.marks')).toEqual([]);
    expect(await orphans(e)).toBe(0);
  });

  test("purge deletes a bucketed task's logs and stream in every place; one whose entry another transaction holds is scheduled, keeps its heads, and retention finishes it", async ({ db, sessions }) => {
    await recordMarks(db);
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', { retention_ms: 86_400_000 });
    const whole = await finishedWith(e, 150, 20);
    const held = await finishedWith(e, 150, 20);
    expect((await place(e, held)).place).toBe('bucket');
    expect(await e.query('select * from ripresa_v1.purge($1::uuid[], $2)', [[whole], 'asked'])).toEqual([{ task_id: whole, status: 'purged' }]);
    expect(await members(e, whole)).toEqual(NONE);
    expect(await e.query('select task_id from public.marks')).toEqual([]);

    const holder = await sessions.holding('holder', 'select 1 from ripresa.finished_log_entries where task_id = $1 and position = 0 for update', [held]);
    expect(await e.query('select * from ripresa_v1.purge($1::uuid[], $2)', [[held], 'asked'])).toEqual([{ task_id: held, status: 'scheduled' }]);
    // Every row member's row but the held one is gone; the heads stay with the task row.
    expect(await members(e, held)).toEqual({
      ...NONE, log_entries: { live: 0, finished: 1 }, logs: { live: 0, finished: 1 }, log_counts: { live: 0, finished: 1 }, stream_heads: { live: 0, finished: 1 },
    });
    expect(await e.query('select task_id from public.marks')).toEqual([{ task_id: held }]);
    expect(await e.query('select ripresa_v1.resume($1) as s', [held])).toEqual([{ s: 'not_found' }]);
    await holder.rollback();
    for (let i = 0; i < 6 && (await exists(e, held)); i++) expect((await tick(e)).retention).toMatchObject({ errors: 0 });
    expect(await exists(e, held)).toBe(false);
    expect(await members(e, held)).toEqual(NONE);
    expect(await orphans(e)).toBe(0);
  });

  test("purge deletes an overflow task's logs and stream, which stayed live", async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { retention_ms: 86_400_000 });
    // The fake clock (2030) is past every bucket the install made: the overflow table.
    const id = await finishedWith(e, 120, 4);
    expect((await place(e, id)).place).toBe('overflow');
    expect(await members(e, id)).toMatchObject({ log_entries: { live: 120, finished: 0 }, stream_heads: { live: 1, finished: 0 } });
    expect(await e.query('select * from ripresa_v1.purge($1::uuid[], $2)', [[id], 'asked'])).toEqual([{ task_id: id, status: 'purged' }]);
    expect(await members(e, id)).toEqual(NONE);
    expect(await orphans(e)).toBe(0);
  });
});
