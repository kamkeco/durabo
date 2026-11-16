// The owner's maintainer (E17, B4; docs/design/upgrades-and-history.md, B "Where the drop runs", P2
// step 5; 975_maintenance.sql): the client's loop over ripresa.maintenance_next() detaches a retiring
// bucket's tables CONCURRENTLY, the task table first, once the snapshot barrier against the frozen
// moved_mark has passed in a pass begun with the bucket retiring; it finishes an interrupted detach
// (FINALIZE) first; marks the bucket detached, whose tables tick's bucket job then drops. Key 71:
// one maintainer at a time, released when it only waits or is done. history_status() reports the
// due bucket, the maintainer's last run and what each barrier waits for.

import { expect, test } from '../../fixtures/index.ts';
import { Engine, sqlError } from '../engine/helpers.ts';
import { buckets, running } from './helpers.ts';

type Report = Record<string, Record<string, unknown>>;
type Step = { bucket: string | null; phase: string; statement: string | null; waiting_for: Record<string, unknown> | null };

async function tick(e: Engine): Promise<Report> {
  return (await e.one<{ report: Report }>('select report from ripresa_v1.tick(null, 5000)')).report;
}

const NEXT = 'select bucket::text, phase, statement, waiting_for from ripresa.maintenance_next()';

/**
 * The maintainer's loop on e's session, in autocommit: each statement it hands out, until no row, a
 * wait or busy. A bucket takes a detach a finished table (ripresa.finished and every member's twin,
 * ten since E22's five members): the guard, 50 steps when there were five, grows with them (ten a
 * twin, so ten of clearOld's install buckets as before).
 */
async function maintain(e: Engine): Promise<Step[]> {
  const steps: Step[] = [];
  const twins = (await e.one<{ n: number }>('select count(*)::int + 1 as n from ripresa.history_tables')).n;
  for (let i = 0; i < 10 * twins; i++) {
    const rows = await e.query<Step>(NEXT);
    if (rows.length === 0) return steps;
    const s = rows[0]!;
    steps.push(s);
    if (s.phase === 'waiting' || s.phase === 'busy') return steps;
    await e.query(s.statement!);
  }
  throw new Error(`the maintainer didn't finish: ${JSON.stringify(steps)}`);
}

async function bucketRow(e: Engine, id: string): Promise<{ state: string; hi: string; moved_mark: string | null } | undefined> {
  return (await e.query<{ state: string; hi: string; moved_mark: string | null }>(
    'select state, hi::text, moved_mark::text from ripresa.history_buckets where id = $1', [id]))[0];
}

/** A finished task in queue q with n checkpoints, the child of parent when given; job 72 then moves its history. */
async function finished(e: Engine, n: number, parent: string | null = null): Promise<{ id: string; bucket: string }> {
  const { id, lease } = await running(e, n);
  if (parent) await e.query('update ripresa.tasks set parent_id = $2 where id = $1', [id, parent]);
  expect(await e.complete(lease, null)).toBe('ok');
  for (let i = 0; i < 4 && (await e.query('select 1 from ripresa.history_moves where task_id = $1', [id])).length > 0; i++) await tick(e);
  return { id, bucket: (await e.one<{ b: string }>('select bucket::text as b from ripresa.finished where id = $1', [id])).b };
}

/** The clock past bucket b's end; ticks until it is retiring (closing, seal, keep scan, moves, retiring). */
async function retire(e: Engine, b: string, ticks = 8): Promise<void> {
  const { hi } = (await bucketRow(e, b))!;
  const ms = (await e.one<{ ms: number }>('select ceil(extract(epoch from ($1::timestamptz - ripresa.now())) * 1000)::bigint + 1000 as ms', [hi])).ms;
  await e.advance(Number(ms));
  for (let i = 0; i < ticks && (await bucketRow(e, b))?.state !== 'retiring'; i++) await tick(e);
  expect((await bucketRow(e, b))?.state).toBe('retiring');
}

/**
 * The install's buckets, made on the real clock, all lie before the virtual clock's T0: ticks close,
 * seal and retire them, the maintainer detaches them and tick drops them, so each test starts with
 * only the buckets ahead of now.
 */
async function clearOld(e: Engine): Promise<void> {
  const old = async () => (await e.one<{ n: number }>('select count(*)::int as n from ripresa.history_buckets where id > 0 and hi <= ripresa.now()')).n;
  for (let i = 0; i < 12 && (await old()) > 0; i++) {
    await tick(e);
    await maintain(e);
  }
  expect(await old()).toBe(0);
}

const attached = async (e: Engine, b: string) => (await e.query<{ part: string }>(
  `select i.inhrelid::regclass::text as part from pg_inherits as i join pg_class as c on c.oid = i.inhrelid
   where c.relname ~ ('^finished.*_' || $1 || '$') order by 1`, [b])).map((r) => r.part);

test.describe("the owner's maintainer (B4)", () => {
  test('detaches a retiring bucket, the task table first, then marks it detached; tick drops its tables and the task is gone', async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await clearOld(e);
    await e.putQueue('q', { retention_ms: 3_600_000 });
    const t = await finished(e, 3);
    const twins = (await e.one<{ n: number }>('select count(*)::int + 1 as n from ripresa.history_tables')).n;
    // Nothing due yet (the bucket is open): no row, and the run recorded in row zero.
    expect(await maintain(e)).toEqual([]);
    expect(await e.one<{ s: Record<string, unknown> }>('select ripresa_v1.history_status() as s')).toMatchObject({
      s: { due: null, due_count: 0, missing: false, maintainer: { ms_ago: 0 } },
    });
    await retire(e, t.bucket);
    const before = (await e.one<{ s: Record<string, unknown> }>('select ripresa_v1.history_status() as s')).s;
    expect(before).toMatchObject({ due: { bucket: Number(t.bucket), state: 'retiring', due_ms: 0 }, due_count: 1, missing: false });
    expect(await attached(e, t.bucket)).toHaveLength(twins);

    const steps = await maintain(e);
    expect(steps.map((s) => s.phase)).toEqual(Array(twins).fill('detach'));
    expect(steps[0]!.statement).toBe(`alter table ripresa.finished detach partition ripresa.finished_${t.bucket} concurrently`);
    expect(await attached(e, t.bucket)).toEqual([]);
    expect((await bucketRow(e, t.bucket))?.state).toBe('detached');
    // Key 71 released once nothing was left.
    const other = await db.session();
    expect((await other.query<{ ok: boolean }>('select pg_try_advisory_lock(ripresa.lock_space(), 71) as ok')).rows[0]!.ok).toBe(true);
    await other.query('select pg_advisory_unlock(ripresa.lock_space(), 71)');
    // A fresh read no longer finds the task; tick drops the tables and the row.
    expect(await e.query('select 1 from ripresa_test.tasks where id = $1', [t.id])).toEqual([]);
    expect((await tick(e)).buckets).toMatchObject({ dropped: twins, errors: 0 });
    expect(await bucketRow(e, t.bucket)).toBeUndefined();
    expect((await e.one<{ s: Record<string, unknown> }>('select ripresa_v1.history_status() as s')).s).toMatchObject({ due: null, due_count: 0 });
  });

  test('a snapshot older than the last move out of the bucket holds the detach: waiting names it, key 71 is released, and the detach follows its end', async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await clearOld(e);
    await e.putQueue('q', { retention_ms: 3_600_000 });
    await e.putQueue('p', {});
    const parent = await e.enqueue('p', 'job', {});
    // Kept (its parent isn't final), 1,200 checkpoints: its keep-move takes three ticks' batches.
    const kept = await finished(e, 1_200, parent);
    const { hi } = (await bucketRow(e, kept.bucket))!;
    const ms = (await e.one<{ ms: number }>('select ceil(extract(epoch from ($1::timestamptz - ripresa.now())) * 1000)::bigint + 1000 as ms', [hi])).ms;
    await e.advance(Number(ms));
    await tick(e); // closing
    expect((await tick(e)).seal).toMatchObject({ sealed: 1 }); // the seal, and the keep-move's first batch
    // Sealed, the keep-move under way: a call that reads it sealed does nothing for it (round 3's B1).
    expect((await bucketRow(e, kept.bucket))?.state).toBe('sealed');
    expect(await maintain(e)).toEqual([]);
    // A snapshot taken now, before the later batches move out of the bucket.
    const holder = await db.session();
    await holder.query('begin isolation level repeatable read');
    await holder.query('select 1');
    const pid = (await holder.query<{ pid: number }>('select pg_backend_pid() as pid')).rows[0]!.pid;
    try {
      for (let i = 0; i < 6 && (await bucketRow(e, kept.bucket))?.state !== 'retiring'; i++) await tick(e);
      expect((await bucketRow(e, kept.bucket))?.state).toBe('retiring');
      const steps = await maintain(e);
      expect(steps).toEqual([{ bucket: kept.bucket, phase: 'waiting', statement: null, waiting_for: expect.objectContaining({ pid }) }]);
      // Only waiting: key 71 is free for another session (tick's attaches go on).
      const other = await db.session();
      expect((await other.query<{ ok: boolean }>('select pg_try_advisory_lock(ripresa.lock_space(), 71) as ok')).rows[0]!.ok).toBe(true);
      // While another session holds it, the maintainer is busy.
      expect(await maintain(e)).toEqual([{ bucket: null, phase: 'busy', statement: null, waiting_for: null }]);
      await other.query('select pg_advisory_unlock(ripresa.lock_space(), 71)');
      const { s } = await e.one<{ s: { waiting_for: { detach: Record<string, unknown> }; due: Record<string, unknown> } }>('select ripresa_v1.history_status() as s');
      expect(s.waiting_for.detach).toMatchObject({ step: 'snapshots', pid, backend_type: 'client backend' });
      expect(s.due).toMatchObject({ bucket: Number(kept.bucket), state: 'retiring' });
    } finally {
      await holder.query('commit');
    }
    const steps = await maintain(e);
    expect(steps.every((x) => x.phase === 'detach')).toBe(true);
    expect((await bucketRow(e, kept.bucket))?.state).toBe('detached');
    // The kept task is where it moved.
    expect(await e.one('select state from ripresa_v1.task($1)', [kept.id])).toEqual({ state: 'succeeded' });
  });

  test('an interrupted detach (DETACH CONCURRENTLY cancelled in its second phase) is finished first, with FINALIZE', async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await clearOld(e);
    await e.putQueue('q', { retention_ms: 3_600_000 });
    const t = await finished(e, 2);
    await retire(e, t.bucket);
    const first = (await e.query<Step>(NEXT))[0]!;
    expect(first).toMatchObject({ phase: 'detach', bucket: t.bucket });
    // A reader holding the partitioned table keeps the detach's second phase waiting; it is cancelled there.
    const reader = await db.session();
    await reader.query('begin');
    await reader.query('select count(*) from ripresa.finished');
    const epid = await e.pid();
    const detach = e.query(first.statement!).then(() => null, (err: { code?: string }) => err.code ?? 'error');
    await expect.poll(async () => (await db.query<{ n: number }>(
      "select count(*)::int as n from pg_stat_activity where pid = $1 and wait_event_type = 'Lock'", [epid]))[0]!.n, { timeout: 10_000 }).toBe(1);
    await db.query('select pg_cancel_backend($1)', [epid]);
    expect(await detach).toBe('57014');
    await reader.query('commit');
    expect(await db.query('select inhdetachpending as pending from pg_inherits where inhrelid = $1::regclass', [`ripresa.finished_${t.bucket}`])).toEqual([{ pending: true }]);
    const steps = await maintain(e);
    expect(steps[0]).toEqual({ bucket: null, phase: 'finalize', statement: `alter table ripresa.finished detach partition ripresa.finished_${t.bucket} finalize`, waiting_for: null });
    expect(steps.slice(1).every((x) => x.phase === 'detach')).toBe(true);
    expect(await attached(e, t.bucket)).toEqual([]);
    expect((await bucketRow(e, t.bucket))?.state).toBe('detached');
  });

  test('only the owner runs it, at READ COMMITTED; a migration run holding keys 70 and 71 makes it busy', async ({ db }) => {
    const e = await Engine.open(db);
    await e.query('begin isolation level repeatable read');
    expect(await sqlError(e.query(NEXT))).toMatchObject({ code: '25000' });
    await e.query('rollback');
    const migration = await db.session();
    expect((await migration.query<{ status: string }>('select status from ripresa.migrate_lock()')).rows[0]!.status).toBe('acquired');
    expect(await e.query(NEXT)).toEqual([{ bucket: null, phase: 'busy', statement: null, waiting_for: null }]);
    await migration.query('select pg_advisory_unlock_all()');
    expect(await e.query(NEXT)).toEqual([]);
  });

  // S10's F1: observability.md 2.8 and E17's decision 3 promise the gauge; the scrape didn't emit it.
  test("the scrape's ripresa_maintainer_missing is history_status's missing: 0, then 1 once a due bucket has waited a bucket's width", async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await clearOld(e);
    const gauge = async () =>
      (await e.query<{ value: number }>("select value from ripresa_v1.metrics(null, false) where name = 'ripresa_maintainer_missing' and queue is null and label is null")).map((r) => r.value);
    const missing = async () => (await e.one<{ m: boolean }>("select (ripresa_v1.history_status() ->> 'missing')::boolean as m")).m;
    expect(await gauge()).toEqual([0]);
    await e.putQueue('q', { retention_ms: 3_600_000 });
    const t = await finished(e, 1);
    await retire(e, t.bucket);
    expect(await missing()).toBe(false);
    expect(await gauge()).toEqual([0]);
    const width = (await e.one<{ ms: string }>('select (extract(epoch from ripresa.history_width()) * 1000)::bigint as ms')).ms;
    await e.advance(Number(width) + 1000);
    expect(await missing()).toBe(true);
    expect(await gauge()).toEqual([1]);
    // The maintainer detaches it: no longer missing.
    await maintain(e);
    expect(await missing()).toBe(false);
    expect(await gauge()).toEqual([0]);
  });

  // The other half of "missing" (B "The status function"), kept when history_missing became one pass
  // (S10 after the merge trial): the cap reached while a bucket the retention job emptied waits for a
  // detach, before any bucket has waited a bucket's width. The states are written here, as the
  // retention job (emptied: cursor.e2e.ts reaches it through ticks) and the maintainer (detached)
  // leave them, and the cap with a row of a bucket far ahead: history_missing reads the rows only.
  test("ripresa_maintainer_missing is 1 at the cap while an emptied bucket waits for its detach, before a bucket's width", async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await clearOld(e);
    const gauge = async () =>
      (await e.query<{ value: number }>("select value from ripresa_v1.metrics(null, false) where name = 'ripresa_maintainer_missing' and queue is null and label is null")).map((r) => r.value);
    const status = async () => await e.one<{ m: boolean; cap: boolean }>(
      "select (s ->> 'missing')::boolean as m, (s ->> 'cap_reached')::boolean as cap from ripresa_v1.history_status() as s");
    await e.putQueue('q', { retention_ms: 3_600_000 });
    const t = await finished(e, 1);
    await retire(e, t.bucket);
    await e.query("update ripresa.history_buckets set state = 'emptied' where id = $1", [t.bucket]);
    // One bucket under the cap: the newest buckets ahead counted as detached.
    await e.query(`update ripresa.history_buckets set state = 'detached' where id in (
      select id from ripresa.history_buckets where state = 'open'
      order by id desc limit greatest(0, ripresa.history_attached() - ripresa.history_cap() + 1))`);
    expect(await status()).toEqual({ m: false, cap: false });
    expect(await gauge()).toEqual([0]);
    // At the cap: buckets far ahead (one, unless the install's own lie further under it).
    const far = (await e.query<{ id: string }>(`insert into ripresa.history_buckets (id, lo, hi, state, created_at)
      select nextval('ripresa.history_bucket_ids'), '3000-01-01'::timestamptz + make_interval(days => n),
             '3000-01-02'::timestamptz + make_interval(days => n), 'open', ripresa.now()
      from generate_series(1, ripresa.history_cap() - ripresa.history_attached()) as n returning id::text`)).map((r) => r.id);
    expect(far.length).toBeGreaterThan(0);
    expect(await status()).toEqual({ m: true, cap: true });
    expect(await gauge()).toEqual([1]);
    // Under it again: the emptied bucket alone, within its width, isn't missing.
    await e.query("update ripresa.history_buckets set state = 'detached' where id = $1", [far[0]]);
    expect(await status()).toEqual({ m: false, cap: false });
    expect(await gauge()).toEqual([0]);
  });
});
