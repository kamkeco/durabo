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
import { buckets, history, running } from './helpers.ts';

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
