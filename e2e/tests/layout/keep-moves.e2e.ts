// tick's keep-moves, retiring and drops (E17, B3; docs/design/upgrades-and-history.md, P2 steps 3 to 5
// and P3; 440_tick_buckets.sql): once a bucket is sealed and none of its tasks has history pending,
// the bucket job asks the keep rule about each of its tasks by id and moves every task it may need
// to the newest open bucket, its history in batches of at most 500 rows and 8 MiB (history_from
// naming the source, history_moves pinning both buckets, the source's moved_mark recording each),
// then retires the bucket (its row's lock, then the pins on a fresh snapshot, then retiring with its
// mark and the bucket signal); a detached bucket's tables are dropped. Resume between two batches
// takes the history back from both buckets; a task held elsewhere stops the scan for the tick.

import { expect, test } from '../../fixtures/index.ts';
import { Engine } from '../engine/helpers.ts';
import { buckets, history, running } from './helpers.ts';

type Job = Record<string, unknown>;
type Report = Record<string, unknown> & { buckets: Job; seal: Job };
type Row = { id: string; bucket: string; bucket_at: string; history_from: string | null; row_delete: boolean };

async function tick(e: Engine): Promise<Report> {
  return (await e.one<{ report: Report }>('select report from ripresa_v1.tick(null, 5000)')).report;
}

async function bucketOf(e: Engine, id: string): Promise<{ id: string; state: string; lo: string; hi: string; moved_mark: string | null; retire_mark: string | null }> {
  return e.one(`select b.id::text, b.state, b.lo::text, b.hi::text, b.moved_mark::text, b.retire_mark::text
                from ripresa.finished as f join ripresa.history_buckets as b on b.id = f.bucket where f.id = $1`, [id]);
}

async function finishedRow(e: Engine, id: string): Promise<Row> {
  return e.one<Row>('select id::text, bucket::text, bucket_at::text, history_from::text, row_delete from ripresa.finished where id = $1', [id]);
}

/** A finished task in queue q (1 h retention) with n checkpoints, the child of `parent` (set directly), completed. */
async function finishedChild(e: Engine, n: number, parent: string | null): Promise<string> {
  const { id, lease } = await running(e, n);
  if (parent) await e.query('update ripresa.tasks set parent_id = $2 where id = $1', [id, parent]);
  expect(await e.complete(lease, null)).toBe('ok');
  return id;
}

/** The clock past bucket `hi`, then the tick that closes it and the one whose seal seals it (and whose bucket job runs the keep scan). */
async function closeAndSeal(e: Engine, hi: string): Promise<Report> {
  const ms = (await e.one<{ ms: number }>('select ceil(extract(epoch from ($1::timestamptz - ripresa.now())) * 1000)::bigint + 1000 as ms', [hi])).ms;
  await e.advance(Number(ms));
  expect((await tick(e)).buckets).toMatchObject({ errors: 0 });
  const r = await tick(e);
  expect(r.seal).toMatchObject({ sealed: 1 });
  return r;
}

test.describe("tick's keep-moves, retiring and drops (P2, steps 3 to 5)", () => {
  test('a kept task moves to the newest open bucket in batches, pinning the source until the last; then the source retires, and its tables drop once detached', async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', { retention_ms: 3_600_000 });
    await e.putQueue('p', {});
    const parent = await e.enqueue('p', 'job', {});
    // Kept: its parent isn't final. 1,200 checkpoints and its attempt: three batches of 500.
    const kept = await finishedChild(e, 1_200, parent);
    // Not kept: no parent, no child, no cascade.
    const plain = await finishedChild(e, 3, null);
    // Job 72 moves what the final transition left pending into the bucket (P3) first.
    await tick(e);
    expect(await history(e, kept)).toMatchObject({ checkpoints: { live: 0, finished: 1_200 }, attempts: { live: 0, finished: 1 } });
    const src = await bucketOf(e, kept);
    expect((await bucketOf(e, plain)).id).toBe(src.id);
    const signal = async () => Number((await e.one<{ s: string }>('select signal::text as s from ripresa.bucket_ack')).s);

    // The tick that seals the bucket scans it: the kept task's first batch, the plain one left.
    let r = await closeAndSeal(e, src.hi);
    expect(r.buckets).toMatchObject({ keep_asked: 2, kept: 1, keep_rows: 500, retired: 0, pinned: 1, errors: 0 });
    const dst = await e.one<{ id: string; lo: string }>("select id::text, lo::text from ripresa.history_buckets where state = 'open' order by hi desc limit 1");
    expect(await finishedRow(e, kept)).toMatchObject({ bucket: dst.id, history_from: src.id, row_delete: true });
    expect(new Date((await finishedRow(e, kept)).bucket_at).getTime()).toBe(new Date(dst.lo).getTime());
    expect(await e.one('select bucket::text, from_bucket::text from ripresa.history_moves where task_id = $1', [kept])).toEqual({ bucket: dst.id, from_bucket: src.id });
    const placed = async () => e.query<{ b: string; n: number }>(
      `select b.id::text as b, count(*)::int as n from ripresa.finished_checkpoints as c
       join ripresa.history_buckets as b on c.bucket_at >= b.lo and c.bucket_at < b.hi where c.task_id = $1 group by 1 order by 1`, [kept]);
    expect(await placed()).toEqual([{ b: src.id, n: 700 }, { b: dst.id, n: 500 }].sort((a, b) => a.b.localeCompare(b.b)));
    const sealed = await e.one<{ state: string; moved_mark: string | null; keep_scanned: boolean }>(
      'select state, moved_mark::text, keep_scanned from ripresa.history_buckets where id = $1', [src.id]);
    expect(sealed).toMatchObject({ state: 'sealed', keep_scanned: true });
    expect(sealed.moved_mark).not.toBeNull();
    expect(await e.one('select bucket::text from ripresa.finished where id = $1', [plain])).toEqual({ bucket: src.id });
    // The task's reservation and due entry follow it (no key here: its due entry for the cursor).
    expect(await e.one('select count(*)::int as n from ripresa.retention_due where task_id = $1', [kept])).toEqual({ n: 1 });

    // The second batch, then the last, which clears history_from and the row; the source then retires.
    r = await tick(e);
    expect(r.buckets).toMatchObject({ keep_batches: 1, keep_rows: 500, retired: 0, pinned: 1 });
    const before = await signal();
    r = await tick(e);
    expect(r.buckets).toMatchObject({ keep_batches: 1, keep_rows: 201, retired: 1, pinned: 0 });
    expect(await finishedRow(e, kept)).toMatchObject({ bucket: dst.id, history_from: null });
    expect(await e.query('select 1 from ripresa.history_moves where task_id = $1', [kept])).toEqual([]);
    expect(await placed()).toEqual([{ b: dst.id, n: 1_200 }]);
    expect(await e.one(`select count(*)::int as n from ripresa.finished_attempts as a where a.task_id = $1 and a.bucket_at = $2::timestamptz`, [kept, dst.lo])).toEqual({ n: 1 });
    const retiring = await e.one<{ state: string; retire_mark: string | null; moved_mark: string }>(
      'select state, retire_mark::text, moved_mark::text from ripresa.history_buckets where id = $1', [src.id]);
    expect(retiring.state).toBe('retiring');
    // The retiring froze moved_mark (the last batch's, here the same transaction's).
    expect(BigInt(retiring.retire_mark!) >= BigInt(retiring.moved_mark)).toBe(true);
    expect(await signal()).toBe(before + 1);
    expect(await e.one("select pg_sequence_last_value('ripresa.bucket_signal')::int as s")).toEqual({ s: before + 1 });

    // B4's maintainer detaches the bucket's tables (here by hand) and marks it detached: tick drops them.
    const parts = await e.query<{ parent: string; part: string }>(
      `select i.inhparent::regclass::text as parent, i.inhrelid::regclass::text as part from pg_inherits as i
       join pg_class as c on c.oid = i.inhrelid where c.relname ~ ('^finished.*_' || $1 || '$')`, [src.id]);
    const twins = (await e.one<{ n: number }>('select count(*)::int + 1 as n from ripresa.history_tables')).n;
    expect(parts).toHaveLength(twins);
    for (const p of parts) await e.query(`alter table ${p.parent} detach partition ${p.part}`);
    await e.query("update ripresa.history_buckets set state = 'detached' where id = $1", [src.id]);
    r = await tick(e);
    expect(r.buckets).toMatchObject({ dropped: twins, errors: 0 });
    expect(await e.query('select id from ripresa.history_buckets where id = $1', [src.id])).toEqual([]);
    for (const p of parts) expect(await e.one('select to_regclass($1) as r', [p.part])).toEqual({ r: null });
    // The plain task went with its bucket; the kept one is where it moved.
    expect(await e.query('select 1 from ripresa_test.tasks where id = $1', [plain])).toEqual([]);
    expect(await e.one('select state from ripresa_v1.task($1)', [kept])).toEqual({ state: 'succeeded' });
  });

  test('a task held elsewhere stops the scan for the tick; Resume between two batches takes its history back from both buckets', async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', { retention_ms: 3_600_000 });
    await e.putQueue('p', {});
    const parent = await e.enqueue('p', 'job', {});
    // A failed child, resumable, with 1,200 checkpoints.
    const { id, lease } = await running(e, 1_200);
    await e.query('update ripresa.tasks set parent_id = $2 where id = $1', [id, parent]);
    expect((await e.fail(lease, { type: 'x', message: 'x' }, false)).status).toBe('failed');
    await tick(e);
    const src = await bucketOf(e, id);
    const ms = (await e.one<{ ms: number }>('select ceil(extract(epoch from ($1::timestamptz - ripresa.now())) * 1000)::bigint + 1000 as ms', [src.hi])).ms;
    await e.advance(Number(ms));
    await tick(e);
    // The seal's tick with the bucket job held off (its lock, 73, held elsewhere), so the bucket is
    // sealed and not yet scanned. A row lock gives its holder an xid, which the seal's barrier waits
    // for, so the task can't be held through the seal itself.
    const other = await db.session();
    await other.query('select pg_advisory_lock(ripresa.lock_space(), 73)');
    let r: Report;
    try {
      r = await tick(e);
    } finally {
      await other.query('select pg_advisory_unlock(ripresa.lock_space(), 73)');
    }
    expect(r.seal).toMatchObject({ sealed: 1 });
    expect(r.buckets).toMatchObject({ skipped: true });
    // Held through the scan's tick: the scan stops before it, unscanned.
    await other.query('begin');
    await other.query('select 1 from ripresa.finished where id = $1 for update', [id]);
    try {
      r = await tick(e);
    } finally {
      await other.query('rollback');
    }
    expect(r.buckets).toMatchObject({ kept: 0, retired: 0, errors: 0 });
    expect(r.buckets.locked as number).toBeGreaterThanOrEqual(1);
    expect(await e.one('select keep_scanned, keep_after from ripresa.history_buckets where id = $1', [src.id])).toEqual({ keep_scanned: false, keep_after: null });
    expect(r.buckets.next_due_at).not.toBeNull();
    // Released: the next tick moves its first batch.
    r = await tick(e);
    expect(r.buckets).toMatchObject({ kept: 1, keep_rows: 500, pinned: 1 });
    const dst = (await finishedRow(e, id)).bucket;
    const marks = async () => e.query<{ id: string; m: string }>('select id::text, moved_mark::text as m from ripresa.history_buckets where id in ($1, $2) order by id', [src.id, dst]);
    const was = await marks();
    // Resume between the batches: the task and every history row back in the live tables.
    expect((await e.one<{ s: string }>('select ripresa_v1.resume($1) as s', [id])).s).toBe('resumed');
    expect(await history(e, id)).toMatchObject({ checkpoints: { live: 1_200, finished: 0 }, attempts: { live: 1, finished: 0 } });
    expect(await e.query('select 1 from ripresa.history_moves where task_id = $1', [id])).toEqual([]);
    // Both buckets record the Resume's move out of them.
    const now = await marks();
    expect(now.map((b) => b.id)).toEqual(was.map((b) => b.id));
    for (const [i, b] of now.entries()) expect(BigInt(b.m) > BigInt(was[i]?.m ?? '0'), JSON.stringify({ was, now })).toBe(true);
    // Nothing pins the source now: it retires.
    r = await tick(e);
    expect(r.buckets).toMatchObject({ retired: 1, pinned: 0 });
  });
});
