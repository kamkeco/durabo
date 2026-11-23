// The row-delete cursor (E17, B3; docs/design/upgrades-and-history.md, B "Retention per queue
// inside a bucket: the row-delete cursor" and "The horizon"; 430_tick_retention.sql): a finished task
// whose bucket ends more than its queue's own width after its expiry is in the due list
// (ripresa.retention_due). The retention job seeks it from the cursor, but deletes nothing past the
// settled fence: finding a due row past it, the job publishes the next fence (its xid the mark), and
// the seal, first in the next autocommit tick, settles it once xact_barrier passes. A history that
// doesn't fit one batch is deleted over several, the task marked deleting from the first (B4-R3);
// a kept task waits a minute, doubling; without a maintainer, retiring buckets are emptied row by
// row and marked emptied.

import { expect, test } from '../../fixtures/index.ts';
import { callBuffers } from '../claims/helpers.ts';
import { cli, json } from '../cli/helpers.ts';
import { Engine } from '../engine/helpers.ts';
import { buckets, history, place, running } from './helpers.ts';

type Report = Record<string, Record<string, unknown>>;

async function tick(e: Engine): Promise<Report> {
  return (await e.one<{ report: Report }>('select report from ripresa_v1.tick(null, 5000)')).report;
}

/**
 * The clock moved a minute past the start of the bucket after the one holding now + 1 h, so a task of
 * a 1 h queue finishing now expires early in its bucket, whose end then lies more than the queue's
 * own width (a day) after its expiry: row_delete.
 */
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

/** A task of queue q (1 h) with n checkpoints, completed, its pending history moved by job 72. */
async function finished(e: Engine, n: number, parent: string | null = null): Promise<string> {
  const { id, lease } = await running(e, n);
  if (parent) await e.query('update ripresa.tasks set parent_id = $2 where id = $1', [id, parent]);
  expect(await e.complete(lease, null)).toBe('ok');
  for (let i = 0; i < 4 && (await e.query('select 1 from ripresa.history_moves where task_id = $1', [id])).length > 0; i++) await tick(e);
  return id;
}

const NONE = { live: 0, finished: 0 };

test.describe('the row-delete cursor (B3, 430)', () => {
  test('a row_delete task leaves once the fence the job published settles: its history in every place, its due entry, and the cursor moves past it', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { retention_ms: 3_600_000 });
    await earlyInBucket(e);
    const id = await finished(e, 3);
    expect(await e.one('select row_delete from ripresa.finished where id = $1', [id])).toEqual({ row_delete: true });
    expect(await e.query('select 1 as one from ripresa.retention_due where task_id = $1', [id])).toEqual([{ one: 1 }]);
    await e.advance(3_600_000 + 1000);
    // Due, past the settled fence (none yet): the pass publishes a fence and deletes nothing.
    let r = await tick(e);
    expect(r.retention).toMatchObject({ fence_published: true, deleted: 0, errors: 0 });
    const pub = await e.one<{ mark: string | null; settled: string | null }>('select mark::text, settled_fence::text as settled from ripresa.retention_cursor');
    expect(pub.mark).not.toBeNull();
    expect(pub.settled).toBeNull();
    // The next tick's seal settles it (no snapshot older than the mark), and its pass deletes the task.
    r = await tick(e);
    expect(r.seal!.fence).toMatchObject({ settled: true });
    expect(r.retention).toMatchObject({ deleted: 1, errors: 0, fence_published: false });
    expect(await e.query('select 1 from ripresa_test.tasks where id = $1', [id])).toEqual([]);
    expect(await history(e, id)).toEqual({ attempts: NONE, checkpoints: NONE, messages: NONE, wait_results: NONE });
    expect(await e.query('select 1 from ripresa.retention_due where task_id = $1', [id])).toEqual([]);
    expect(await e.one('select cursor_id::text as id from ripresa.retention_cursor')).toEqual({ id });
    // Nothing due: the pass neither publishes nor deletes.
    r = await tick(e);
    expect(r.retention).toMatchObject({ fence_published: false, deleted: 0 });
  });

  test('a snapshot older than the publication holds the fence, and the seal says which backend it waits for', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { retention_ms: 3_600_000 });
    await earlyInBucket(e);
    const id = await finished(e, 1);
    await e.advance(3_600_000 + 1000);
    const holder = await db.session();
    await holder.query('begin isolation level repeatable read');
    await holder.query('select 1');
    const pid = (await holder.query<{ pid: number }>('select pg_backend_pid() as pid')).rows[0]!.pid;
    try {
      expect((await tick(e)).retention).toMatchObject({ fence_published: true, deleted: 0 });
      const r = await tick(e);
      expect(r.seal!.fence).toMatchObject({ settled: false });
      expect(JSON.stringify(r.seal!.fence)).toContain(String(pid));
      expect(r.retention).toMatchObject({ deleted: 0 });
      expect(await e.query('select 1 as one from ripresa.finished where id = $1', [id])).toEqual([{ one: 1 }]);
    } finally {
      await holder.query('commit');
    }
    const r = await tick(e);
    expect(r.seal!.fence).toMatchObject({ settled: true });
    expect(r.retention).toMatchObject({ deleted: 1 });
  });

  // T35, RetentionFence's core case (B, "The horizon": idle_no_xid_late_commit): a final transition
  // fixes expire_at from its transaction's start and can commit long after. Its transaction begins
  // before the fence is published, idle with no xid, so the seal's barrier doesn't wait for it; the
  // cursor passes its expiry; then it commits, behind the cursor, which never goes back. Only its
  // registration in ripresa.retention_deferred finds it.
  test('a final transition that commits after the cursor passed its expiry registers a deferral, and the pass deletes the task through it, whole', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { retention_ms: 3_600_000 });
    await e.putQueue('late', { retention_ms: 3_600_000 });
    await earlyInBucket(e);
    // The late task, ready in a queue of its own, with an attempt in its history (claimed, released).
    const { id: late, lease } = await running(e, 0, 'late');
    expect(await e.release(lease)).toBe('ok');
    // Its final transition's transaction begins now, at READ COMMITTED, and stays idle: no xid, no
    // snapshot. Its session's clock stays at the transaction's start, the time its expire_at is fixed from.
    const s = await Engine.open(db, e.now.toISOString());
    await s.query('begin isolation level read committed');
    let open = true;
    let early = '';
    try {
      // Another task finishes a second later, so its expiry lies after the late one's.
      await e.advance(1000);
      early = await finished(e, 1);
      expect(await e.one('select row_delete from ripresa.finished where id = $1', [early])).toEqual({ row_delete: true });
      await e.advance(3_600_000 + 1000);
      // The pass publishes a fence, the seal settles it (the barrier passes the idle transaction) and
      // the pass deletes the early task: the cursor is past both expiries. Another snapshot older than
      // the publication (an autovacuum worker's) can hold the barrier a moment: tick again for up to 5 s.
      for (let i = 0; i < 50 && (await e.query('select 1 from ripresa_test.tasks where id = $1', [early])).length > 0; i++) {
        await tick(e);
        await new Promise((resolve) => setTimeout(resolve, 100));
      }
      expect(await place(e, early)).toMatchObject({ place: 'gone' });
      const cursor = await e.one<{ at: Date; id: string; fence: Date }>(
        'select cursor_expire_at as at, cursor_id::text as id, settled_fence as fence from ripresa.retention_cursor');
      expect(cursor.id).toBe(early);
      // Now the late transition: cancelled at its transaction's start, its expiry an hour after that,
      // behind the cursor and at or before the published fence, so it registers a deferral with its row.
      expect(await s.cancel(late)).toBe('cancelled');
      const row = await s.one<{ expire_at: Date; row_delete: boolean }>('select expire_at, row_delete from ripresa.finished where id = $1', [late]);
      expect(row.row_delete).toBe(true);
      expect(row.expire_at.getTime()).toBeLessThan(cursor.at.getTime());
      expect(row.expire_at.getTime()).toBeLessThanOrEqual(cursor.fence.getTime());
      expect(await s.query('select 1 as one from ripresa.retention_deferred where task_id = $1', [late])).toEqual([{ one: 1 }]);
      await s.query('commit');
      open = false;
    } finally {
      if (open) await s.query('rollback');
    }
    // Committed behind the cursor: there, whole, until a pass takes its deferral; not before.
    expect(await place(e, late)).toMatchObject({ place: 'bucket', state: 'cancelled' });
    const attempts = (await history(e, late)).attempts!;
    expect(attempts.live + attempts.finished).toBe(1);
    const r = await tick(e);
    expect(r.retention).toMatchObject({ deleted: 1, errors: 0 });
    expect(await place(e, late)).toMatchObject({ place: 'gone' });
    expect(await history(e, late)).toEqual({ attempts: NONE, checkpoints: NONE, messages: NONE, wait_results: NONE });
    expect(await e.query('select 1 from ripresa.retention_deferred where task_id = $1', [late])).toEqual([]);
    expect(await e.query('select 1 from ripresa.retention_due where task_id = $1', [late])).toEqual([]);
    // The cursor didn't go back for it.
    expect(await e.one('select cursor_id::text as id from ripresa.retention_cursor')).toEqual({ id: early });
  });

  test("a held fence, for operators: maintenance_lag's retention item and doctor name the fence's age and the backend it waits for", async ({ db, procs }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { retention_ms: 3_600_000 });
    await earlyInBucket(e);
    await finished(e, 1);
    await e.advance(3_600_000 + 1000);
    const lag = async () => (await e.query<{ item: string }>("select item from ripresa_v1.maintenance_lag() where job = 'retention'"))[0]?.item;
    // Due, nothing published yet: the item names the task alone.
    expect(await lag()).toMatch(/^task \S+ of queue q$/);
    const holder = await db.session();
    await holder.query('begin isolation level repeatable read');
    await holder.query('select 1');
    const pid = (await holder.query<{ pid: number }>('select pg_backend_pid() as pid')).rows[0]!.pid;
    try {
      expect((await tick(e)).retention).toMatchObject({ fence_published: true, deleted: 0 });
      // Two hours on (past doctor's hour of lag), the snapshot still open: the seal waits for it.
      await e.advance(2 * 3_600_000);
      expect((await tick(e)).seal!.fence).toMatchObject({ settled: false });
      const { h } = await e.one<{ h: Record<string, unknown> }>('select ripresa.retention_fence_holder(ripresa.now()) as h');
      // The same role as the holder's: its backend type and transaction start are visible.
      expect(h).toMatchObject({ step: 'snapshots', age_ms: 2 * 3_600_000, pid, backend_type: 'client backend' });
      expect(h.xact_age_ms).toEqual(expect.any(Number));
      expect(Number(h.xmin_age)).toBeGreaterThan(0);
      const item = await lag();
      expect(item).toContain(`; held by the retention fence published at ${String(h.published_at)} (7200000 ms ago), which waits for backend pid ${pid} (client backend, transaction `);
      expect(item).toMatch(/ ms old, its snapshot \d+ xids old\)$/);
      const now = (await e.one<{ now: string }>("select current_setting('ripresa.fake_now') as now")).now;
      const run = await cli(procs, null, ['doctor', '--json'], { url: db.directUrl, env: { PGOPTIONS: `-c ripresa.fake_now=${now}` } });
      const check = json<{ checks: Array<{ check: string; status: string; details: string[]; fix?: string }> }>(run).checks.find((c) => c.check === 'retention');
      expect(check).toMatchObject({ status: 'problem', fix: expect.stringContaining('the retention fence deletes nothing until') });
      expect(check?.details[0]).toContain(`which waits for backend pid ${pid} (client backend`);
    } finally {
      await holder.query('commit');
    }
    // Ended: the next seal settles it, and the item no longer mentions a fence.
    expect((await tick(e)).seal!.fence).toMatchObject({ settled: true });
    expect(await e.one('select ripresa.retention_fence_holder(ripresa.now()) as h')).toEqual({ h: null });
  });

  test('a history longer than a batch goes over several, the task marked deleting from the first, so Resume answers not_found', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { retention_ms: 3_600_000 });
    await earlyInBucket(e);
    const id = await finished(e, 1_200);
    await e.advance(3_600_000 + 1000);
    expect((await tick(e)).retention).toMatchObject({ fence_published: true });
    const r = await tick(e);
    expect(r.retention).toMatchObject({ deleted: 0, errors: 0 });
    expect(r.retention!.history as number).toBeGreaterThan(0);
    expect(r.retention!.history as number).toBeLessThanOrEqual(500);
    expect(await e.one('select deleting from ripresa.finished where id = $1', [id])).toEqual({ deleting: true });
    expect(await e.one<{ s: string }>('select ripresa_v1.resume($1) as s', [id])).toEqual({ s: 'not_found' });
    let gone = false;
    for (let i = 0; i < 8 && !gone; i++) {
      const t = await tick(e);
      expect(t.retention).toMatchObject({ errors: 0 });
      expect(t.retention!.history as number).toBeLessThanOrEqual(500);
      gone = (await e.query('select 1 from ripresa_test.tasks where id = $1', [id])).length === 0;
    }
    expect(gone).toBe(true);
    expect(await history(e, id)).toEqual({ attempts: NONE, checkpoints: NONE, messages: NONE, wait_results: NONE });
    expect(await e.query('select 1 from ripresa.history_moves where task_id = $1', [id])).toEqual([]);
  });

  test('a task the keep rule keeps waits a minute, then two, and goes once its parent is final', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { retention_ms: 3_600_000 });
    await e.putQueue('p', {});
    await earlyInBucket(e);
    const parent = await e.enqueue('p', 'job', {});
    const id = await finished(e, 1, parent);
    await e.advance(3_600_000 + 1000);
    await tick(e);
    let r = await tick(e);
    expect(r.retention).toMatchObject({ deleted: 0, kept: 1 });
    expect(await e.one('select backoff_ms from ripresa.retention_deferred where task_id = $1', [id])).toEqual({ backoff_ms: 60_000 });
    await e.advance(61_000);
    r = await tick(e);
    expect(r.retention).toMatchObject({ deleted: 0, kept: 1 });
    expect(await e.one('select backoff_ms from ripresa.retention_deferred where task_id = $1', [id])).toEqual({ backoff_ms: 120_000 });
    // The parent goes: nothing keeps the child.
    await e.query('select ripresa_v1.cancel($1)', [parent]);
    await e.advance(121_000);
    r = await tick(e);
    expect(r.retention).toMatchObject({ deleted: 1, kept: 0 });
    expect(await e.query('select 1 from ripresa.retention_deferred where task_id = $1', [id])).toEqual([]);
  });

  test('without a maintainer, a retiring bucket is emptied row by row, then marked emptied and never read again', async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', { retention_ms: 3_600_000 });
    const id = await finished(e, 2);
    const b = await e.one<{ id: string; hi: string }>(
      'select b.id::text, b.hi::text from ripresa.finished as f join ripresa.history_buckets as b on b.id = f.bucket where f.id = $1', [id]);
    const ms = (await e.one<{ ms: number }>('select ceil(extract(epoch from ($1::timestamptz - ripresa.now())) * 1000)::bigint + 1000 as ms', [b.hi])).ms;
    await e.advance(Number(ms));
    const state = async () => (await e.one<{ state: string }>('select state from ripresa.history_buckets where id = $1', [b.id])).state;
    for (let i = 0; i < 8 && (await state()) !== 'emptied'; i++) {
      const r = await tick(e);
      expect(r.retention).toMatchObject({ errors: 0 });
    }
    expect(await state()).toBe('emptied');
    expect(await e.query('select 1 from ripresa_test.tasks where id = $1', [id])).toEqual([]);
    expect(await history(e, id)).toEqual({ attempts: NONE, checkpoints: NONE, messages: NONE, wait_results: NONE });
    // A maintainer that ran within a bucket's width turns the fallback off.
    await e.query('update ripresa.history_buckets set maintained_at = ripresa.now() where id = 0');
    expect(await e.one('select ripresa.retention_fallback(ripresa.now()) as f')).toEqual({ f: false });
  });

  test("after a batch of deletes the idle pass reads no dead entry: it costs what an empty due list does, without VACUUM (B, round 3)", async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { retention_ms: 3_600_000 });
    await earlyInBucket(e);
    const pass = "select ripresa.tick_retention(ripresa.now(), clock_timestamp() + interval '100 milliseconds', 4)";
    for (let i = 0; i < 4; i++) await e.query(pass);
    const idle = async () => Math.min(await callBuffers(e.client, pass), await callBuffers(e.client, pass));
    const empty = await idle();
    // 1,000 tasks cancelled ready: final, row_delete, in the due list.
    await e.query("select ripresa_v1.enqueue('q', 'job', '{}') from generate_series(1, 1000)");
    await e.query("select ripresa_v1.cancel(t.id) from ripresa.tasks as t where t.queue = 'q'");
    const due = async () => (await e.one<{ n: number }>('select count(*)::int as n from ripresa.retention_due')).n;
    expect(await due()).toBe(1000);
    await e.advance(3_600_000 + 1000);
    for (let i = 0; i < 60 && (await due()) > 0; i++) {
      await tick(e);
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
    expect(await due()).toBe(0);
    // 1,000 dead entries in the due list's index behind the cursor, and their dead rows: the seek from
    // the cursor starts past them. One more level of the index at most.
    expect(await idle()).toBeLessThanOrEqual(empty + 2);
  });
});
