// E22's tables in E17's history layout (docs/design/upgrades-and-history.md, B "History tables are
// a list": E22's five members; 320_logs.sql, 330_streams.sql): log_entries and stream_chunks are
// rows members, logs, log_counts and stream_heads head members, which a final transition moves
// whole with the task row (never pending), and Resume moves back with it, so positions continue
// and a seventeenth log is still refused; an observer's log and stream reads of a finished task
// read both places, the same before and after its move, while its move left entries pending, and
// through a keep-move's batches.

import { expect, test } from '../../fixtures/index.ts';
import { BOOM, CAPS, Engine, sqlError } from '../engine/helpers.ts';
import { buckets, place } from '../layout/helpers.ts';
import type { Lease } from '../engine/helpers.ts';
import { append, entries, head, members, orphans, streamAppend, streamRead, tail } from './helpers.ts';

/** Everything an observer reads of a task's logs and stream. */
async function reads(e: Engine, id: string) {
  return {
    chat: await entries(e, id, 'chat', -1, 1000),
    chatAfter: await entries(e, id, 'chat', 1, 2),
    tail: await tail(e, id, 'chat', 3),
    head: await head(e, id, 'chat'),
    notes: await entries(e, id, 'notes'),
    none: await head(e, id, 'none'),
    stream: await streamRead(e, id, -1, 1000),
    streamAfter: await streamRead(e, id, 3, 1),
    enabled: (await e.one<{ enabled: boolean }>('select enabled from ripresa_v1.stream_channel($1)', [id])).enabled,
  };
}

const watch = async (e: Engine, id: string) => (await e.one<{ s: string }>('select ripresa_v1.watch_stream($1, 1000) as s', [id])).s;
const resume = async (e: Engine, id: string) => (await e.one<{ s: string }>('select ripresa_v1.resume($1) as s', [id])).s;
const tick = async (e: Engine) => (await e.one<{ report: Record<string, Record<string, unknown>> }>('select report from ripresa_v1.tick(null, 5000)')).report;

/** n entries appended to log 'chat' in appends of 100 from seq `seq` on; returns the next seq. */
async function chat(e: Engine, l: Lease, n: number, seq = 0): Promise<number> {
  for (let done = 0; done < n; done += 100, seq++) {
    const values = Array.from({ length: Math.min(100, n - done) }, (_, i) => ({ i: done + i }));
    expect((await append(e, l, seq, 'chat', values)).status).toBe('stored');
  }
  return seq;
}

test.describe("E22's tables in the history layout", () => {
  test("a finished agent task's logs and stream read the same before and after its move, its heads moved whole with the task row", async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', {});
    await e.query("update ripresa.queues set stream_keep = 3 where name = 'q'");
    const id = await e.enqueue('q', 'job', {});
    const l = await e.claimOne('q', { caps: CAPS });
    expect((await append(e, l, 0, 'chat', ['a', 'b', 'c', 'd'])).status).toBe('stored');
    expect((await append(e, l, 1, 'notes', [{ n: 1 }])).status).toBe('stored');
    // Five chunks, the ring keeping three: first_position 2.
    expect((await streamAppend(e, l, 2, 1, ['t0', 't1', 't2', 't3', 't4'])).status).toBe('stored');
    const before = await reads(e, id);
    expect(before.stream.map((c) => c.first_position)).toEqual(['2', '2', '2']);
    expect(await watch(e, id)).toBe('running');

    expect(await e.complete(l, null)).toBe('ok');
    expect((await place(e, id)).place).toBe('bucket');
    expect(await members(e, id)).toEqual({
      log_entries: { live: 0, finished: 5 }, logs: { live: 0, finished: 2 }, log_counts: { live: 0, finished: 1 },
      stream_chunks: { live: 0, finished: 3 }, stream_heads: { live: 0, finished: 1 },
    });
    expect(await reads(e, id)).toEqual(before);
    // A finished task's watch records nothing and answers its state, from its finished row.
    expect(await watch(e, id)).toBe('succeeded');
    expect(await watch(e, '00000000-0000-0000-0000-000000000001')).toBe('not_found');
    // decide answers finished for a task that moved, as send does.
    expect(await e.one<{ s: string }>("select ripresa_v1.decide($1, 'ok', 'approve') as s", [id])).toEqual({ s: 'finished' });
    expect(await orphans(e)).toBe(0);
  });

  test('a move over the bound takes the heads whole and leaves entries pending, read over both places; job 72 moves the rest', async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', {});
    const id = await e.enqueue('q', 'job', {});
    const l = await e.claimOne('q', { caps: CAPS });
    const seq = await chat(e, l, 600);
    expect((await append(e, l, seq, 'notes', ['n'])).status).toBe('stored');
    expect((await streamAppend(e, l, seq + 1, 1, ['only'])).status).toBe('stored');
    const before = await reads(e, id);
    expect(before.chat).toHaveLength(600);

    expect(await e.complete(l, null)).toBe('ok');
    expect(await place(e, id)).toMatchObject({ place: 'bucket', pending: true });
    // The heads first and whole (2 directory rows, the count, the stream head), then the 7 log
    // checkpoints, then 489 of the 601 entries, the oldest by (log, position): 500 rows in all. The
    // chunk and the attempt stay live behind them.
    const m = await members(e, id);
    expect(m).toMatchObject({
      logs: { live: 0, finished: 2 }, log_counts: { live: 0, finished: 1 }, stream_heads: { live: 0, finished: 1 },
      log_entries: { live: 112, finished: 489 }, stream_chunks: { live: 1, finished: 0 },
    });
    expect(await reads(e, id)).toEqual(before);
    for (let i = 0; i < 4 && (await e.query('select 1 from ripresa.history_moves where task_id = $1', [id])).length > 0; i++) await tick(e);
    expect(await place(e, id)).toMatchObject({ place: 'bucket', pending: false });
    expect(await members(e, id)).toMatchObject({ log_entries: { live: 0, finished: 601 }, stream_chunks: { live: 0, finished: 1 } });
    expect(await reads(e, id)).toEqual(before);
  });

  test("a tick job's held unit reserves its heads' writes, since the heads move whole with the task row even when its rows stay pending", async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', {});
    const id = await e.enqueue('q', 'job', {});
    const l = await e.claimOne('q', { caps: CAPS });
    expect((await append(e, l, 0, 'chat', ['a', 'b'])).status).toBe('stored');
    expect((await append(e, l, 1, 'notes', ['c'])).status).toBe('stored');
    expect((await streamAppend(e, l, 2, 1, ['s'])).status).toBe('stored');
    // Heads: two directory rows, the count, the stream head. o_held: two rows a head row (the live
    // delete and the twin's insert) and history_moves' row for the rows left pending.
    const w = await e.one<{ o_held: number; o_history: number }>(
      "select o_held, o_history from ripresa.history_move_writes($1, 'q', false, false, ripresa.now(), 0)", [id]);
    // o_history: two rows each of the 4 heads, 2 log checkpoints, 3 entries, the chunk and the attempt.
    expect(w).toEqual({ o_held: 9, o_history: 2 * (4 + 2 + 3 + 1 + 1) });
    // The move as a tick job's slice runs it for a held unit (ripresa.move_hold): the heads move, the
    // rest stays pending, within o_held.
    // E22's members' writes and history_moves' (the attempt and checkpoints stay pending too).
    const writes = `select coalesce(sum(n_tup_ins + n_tup_del), 0)::int as n from pg_stat_xact_user_tables
      where schemaname = 'ripresa' and (relname like 'finished\\_log%' or relname like 'finished\\_stream%'
        or relname in ('logs', 'log_counts', 'stream_heads', 'log_entries', 'stream_chunks', 'history_moves'))`;
    // On the engine's own session, whose clock is the test's.
    await e.query('begin');
    await e.query("select set_config('ripresa.move_allowance', '9', true), set_config('ripresa.move_hold', $1, true)", [id]);
    const before = (await e.one<{ n: number }>(writes)).n;
    expect((await e.fail(l, BOOM, false)).status).toBe('failed');
    const after = (await e.one<{ n: number }>(writes)).n;
    await e.query('commit');
    expect(after - before).toBe(9);
    expect(await place(e, id)).toMatchObject({ place: 'bucket', pending: true });
    expect(await members(e, id)).toEqual({
      log_entries: { live: 3, finished: 0 }, logs: { live: 0, finished: 2 }, log_counts: { live: 0, finished: 1 },
      stream_chunks: { live: 1, finished: 0 }, stream_heads: { live: 0, finished: 1 },
    });
  });

  test("a held unit whose one head row spends its budget past zero still leaves the chunks behind it pending, and job 72 moves them", async ({ db }) => {
    // The heads move whole and count against the row budget, so a held unit's budget (0 rows) goes
    // below zero before the rows members: one head row takes it to -1, where reading "the rows left
    // plus one" read nothing and called the history done, leaving the chunks live with no pending
    // flag (FT, item 1); four took it to -4, a negative LIMIT, the test above. A spent budget reads
    // one row past it, which says whether any is left.
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', {});
    const id = await e.enqueue('q', 'job', {});
    const l = await e.claimOne('q', { caps: CAPS });
    expect((await streamAppend(e, l, 0, 1, ['s0', 's1'])).status).toBe('stored');
    await e.query('begin');
    await e.query("select set_config('ripresa.move_allowance', '9', true), set_config('ripresa.move_hold', $1, true)", [id]);
    expect((await e.fail(l, BOOM, false)).status).toBe('failed');
    await e.query('commit');
    expect(await place(e, id)).toMatchObject({ place: 'bucket', pending: true });
    expect(await members(e, id)).toMatchObject({ stream_chunks: { live: 2, finished: 0 }, stream_heads: { live: 0, finished: 1 } });
    for (let i = 0; i < 4 && (await e.query('select 1 from ripresa.history_moves where task_id = $1', [id])).length > 0; i++) await tick(e);
    expect(await place(e, id)).toMatchObject({ place: 'bucket', pending: false });
    expect(await members(e, id)).toMatchObject({ stream_chunks: { live: 0, finished: 2 } });
    expect(await orphans(e)).toBe(0);
  });

  test('Resume moves the heads back with the task row: the next append takes the next position, and a seventeenth log is still refused', async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', {});
    const id = await e.enqueue('q', 'job', {});
    const l = await e.claimOne('q', { caps: CAPS });
    for (let i = 0; i < 16; i++) expect((await append(e, l, i, `l${i}`, [i])).status).toBe('stored');
    expect((await streamAppend(e, l, 16, 1, ['a', 'b'])).status).toBe('stored');
    expect((await e.fail(l, BOOM, false)).status).toBe('failed');
    expect((await place(e, id)).place).toBe('bucket');
    expect(await members(e, id)).toMatchObject({ log_counts: { live: 0, finished: 1 }, stream_heads: { live: 0, finished: 1 } });

    expect(await resume(e, id)).toBe('resumed');
    expect(await members(e, id)).toEqual({
      log_entries: { live: 16, finished: 0 }, logs: { live: 16, finished: 0 }, log_counts: { live: 1, finished: 0 },
      stream_chunks: { live: 2, finished: 0 }, stream_heads: { live: 1, finished: 0 },
    });
    expect(await e.one('select logs from ripresa.log_counts where task_id = $1', [id])).toEqual({ logs: 16 });
    const again = await e.claimOne('q', { caps: CAPS });
    expect(await append(e, again, 17, 'l0', ['next'])).toEqual({ status: 'stored', first_position: '1', count: 1 });
    expect(await streamAppend(e, again, 18, 1, ['c'])).toMatchObject({ status: 'stored', first_position: '2', last_position: '2' });
    expect(await sqlError(append(e, again, 19, 'l16', ['x']))).toMatchObject({ code: 'RP003', constraint: 'max_task_logs' });
  });

  test("a keep-move takes the heads in its first batch with the task row; the reads are the same across its batches, and Resume between them continues the positions", async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', { retention_ms: 3_600_000 });
    await e.putQueue('p', {});
    // Kept by the keep rule: its parent isn't final.
    const parent = await e.enqueue('p', 'job', {});
    const id = await e.enqueue('q', 'job', {});
    await e.query('update ripresa.tasks set parent_id = $2 where id = $1', [id, parent]);
    const l = await e.claimOne('q', { caps: CAPS });
    const seq = await chat(e, l, 800);
    expect((await streamAppend(e, l, seq, 1, ['s0', 's1'])).status).toBe('stored');
    const before = await reads(e, id);
    // Failed for good (resume takes a failed or cancelled task back).
    expect((await e.fail(l, BOOM, false)).status).toBe('failed');
    for (let i = 0; i < 4 && (await e.query('select 1 from ripresa.history_moves where task_id = $1', [id])).length > 0; i++) await tick(e);
    const src = await e.one<{ id: string; hi: string }>(
      'select b.id::text, b.hi::text from ripresa.finished as f join ripresa.history_buckets as b on b.id = f.bucket where f.id = $1', [id]);

    // The bucket closes and seals; the seal's keep scan moves the first batch (500 rows): the heads
    // first, with the task row, then the oldest checkpoints and entries.
    const ms = (await e.one<{ ms: number }>('select ceil(extract(epoch from ($1::timestamptz - ripresa.now())) * 1000)::bigint + 1000 as ms', [src.hi])).ms;
    await e.advance(Number(ms));
    await tick(e);
    const r = await tick(e);
    expect(r.buckets).toMatchObject({ kept: 1, keep_rows: 500, errors: 0 });
    const row = await e.one<{ bucket: string; bucket_at: string; history_from: string | null }>(
      'select bucket::text, bucket_at::text, history_from::text from ripresa.finished where id = $1', [id]);
    expect(row.history_from).toBe(src.id);
    const inDst = async (m: string) => (await e.one<{ n: number }>(
      `select count(*)::int as n from ripresa.finished_${m} where task_id = $1 and bucket_at = $2::timestamptz`, [id, row.bucket_at])).n;
    expect({ logs: await inDst('logs'), log_counts: await inDst('log_counts'), stream_heads: await inDst('stream_heads') })
      .toEqual({ logs: 1, log_counts: 1, stream_heads: 1 });
    const split = await inDst('log_entries');
    expect(split).toBeGreaterThan(0);
    expect(split).toBeLessThan(800);
    expect(await reads(e, id)).toEqual(before);

    // Resume between the batches takes the history back from both buckets.
    expect(await resume(e, id)).toBe('resumed');
    expect(await members(e, id)).toEqual({
      log_entries: { live: 800, finished: 0 }, logs: { live: 1, finished: 0 }, log_counts: { live: 1, finished: 0 },
      stream_chunks: { live: 2, finished: 0 }, stream_heads: { live: 1, finished: 0 },
    });
    const again = await e.claimOne('q', { caps: CAPS });
    expect(await append(e, again, seq + 1, 'chat', ['next'])).toEqual({ status: 'stored', first_position: '800', count: 1 });
    expect(await streamAppend(e, again, seq + 2, 1, ['s2'])).toMatchObject({ status: 'stored', first_position: '2' });
    expect(await orphans(e)).toBe(0);
  });
});
