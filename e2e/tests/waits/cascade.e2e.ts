// Ownership: when a parent finishes or is cancelled, the cascade (a tick job) cancels its open
// descendants one level per batch, never by recursion, so a 10,000-level chain goes through. With
// RIPRESA_E2E_HEAVY=1 the chain tests run again at 100,000 levels (E05, Done-when 2): cancelling the
// root, completing it, and reaping its lease, each pass within tick's one budget, with the time and
// the passes printed. Each also bounds its work, the rows its passes read, by a constant a pass and a
// constant a level, measured with tasks_cascade vacuumed before every pass, and one test compares a
// single batch's rows at 1,000 and 10,000 levels. Unvacuumed, with the database's horizon held, the
// cascade is checked for its outcome and its progress, its rows read only reported (cancelRootHeld).

import { expect, test, type TestDb } from '../../fixtures/index.ts';
import { Engine, T0 } from '../engine/helpers.ts';
import { receive, spawn } from './helpers.ts';

const DEPTH = 10_000;
const LONG = 100_000;
const HEAVY = process.env.RIPRESA_E2E_HEAVY === '1';
const NODE_CAPS = [{ task: 'node', version: 1 }];

// The cascade's work (Astra's review, B3): bounding scopes and passes alone let a pass that scans
// the whole chain through, quadratic in all. The work is the rows read, every ripresa table and index
// counted as the transaction around a tick or a batch sees them: a table's rows read by sequential
// scans and fetched by index or bitmap scans, an index's entries returned. Catalog reads aren't in
// it, so the first calls of a session, planning, add nothing.
const READS_SQL = `select c.relname as name, (pg_stat_get_xact_tuples_returned(c.oid) + pg_stat_get_xact_tuples_fetched(c.oid))::bigint::text as n
  from pg_class as c join pg_namespace as n on n.oid = c.relnamespace
  where n.nspname = 'ripresa' and c.relkind in ('r', 'i') and c.relname not like 'metric%'`;
/** What a tick pass may read beyond its levels: every job's probes, the cascade's own start and end. */
const PASS_READS = 400;
/**
 * What each level a pass cancels may read: the child, its waits, its parent's, their bookkeeping.
 * Measured with tasks_cascade vacuumed before every pass (vacuumTasks; 2026-11-09, PostgreSQL 15 and
 * 17, 10,000 levels, a transaction held open in another database throughout): 54.7 a level, flat.
 * A pass that scanned the chain's tasks reads 10,000 more a batch.
 *
 * Why the vacuum: each pass retires the tasks_cascade entries of the parents whose cascade_pending
 * it cleared, and every later probe from the index's head (7 a pass) passes those entries until a
 * scan can mark them dead, which needs the clearing transaction older than every snapshot's xmin in
 * the whole cluster: unvacuumed, from about 70 a level to 250 with nothing held; with a transaction
 * held open in another database (another test file's), past this cap after about 100 passes
 * (PostgreSQL 15, the broad run: 888,866 > 882,000 after 105), the rows needed still about 54 a level.
 * VACUUM's horizon counts this database's transactions only. So these caps bound the work on an index
 * vacuumed before the pass: evidence for the cascade's choice of rows under that storage, not a bound
 * on, nor a promise about, the unvacuumed index under long transactions, whose rows cancelRootHeld
 * reports and doesn't bound.
 */
const LEVEL_READS = 400;
/**
 * How many more rows a batch may read a level at 10,000 levels than at 1,000: one-sided, since the
 * property is that the work doesn't grow with the chain. Measured with a vacuum before each batch
 * (2026-11-09, PostgreSQL 17): 65 to 68 a batch at both depths, flat. A batch that scanned the tasks
 * would read 10,000 more a level at 10,000 levels.
 *
 * Why the vacuum, and why one side: without it, each batch's probes from tasks_cascade's head (7
 * index scans a batch on 17) pass the dead entry each earlier batch left (a parent whose
 * cascade_pending it cleared) unless a scan could mark that entry killed, which needs the clearing
 * transaction older than every snapshot's xmin in the whole cluster: a transaction holding an xid in
 * any other database, another test file's, prevents it. With one held open in the admin database
 * during one depth's batches, that depth read 156 (1,000 levels) or 153 (10,000) a level against the
 * other depth's 71 to 77, about 6 more each batch at a fixed depth. So a short chain reading more than
 * a long one (PostgreSQL 15: 125.3 at 1,000, 82.8 at 10,000) is such a transaction, not work that
 * grows with the chain; and the same at 10,000 levels would fail a one-sided bound too, hence the
 * vacuum. VACUUM's horizon counts this database's transactions only: with it, and the same
 * transaction open during both depths, 66.3 and 65.5.
 */
const SAME_READS = 30;
/** The chain the batch measurement compares DEPTH with, and its batches: some to warm up, then measured ones. */
const SHORT = 1_000;
const WARM = 3;
const BATCHES = 20;

interface CascadeReport {
  more: boolean;
  subxacts: number;
  batches: number;
  errors: number;
  quarantined: number;
  cancelled: number;
}

/** Runs `call` in a transaction of its own; returns its value and the rows (READS_SQL) it read. */
async function measured<T>(e: Engine, call: () => Promise<T>): Promise<{ value: T; reads: number; by: string }> {
  const snapshot = async () => new Map((await e.query<{ name: string; n: string }>(READS_SQL)).map((r) => [r.name, Number(r.n)]));
  await e.query('begin');
  try {
    // The view also counts what earlier transactions of the session read and the server hasn't
    // flushed yet, which nothing flushes inside a transaction: take the difference.
    const before = await snapshot();
    const value = await call();
    const after = await snapshot();
    await e.query('commit');
    const each = [...after].map(([name, n]) => [name, n - (before.get(name) ?? 0)] as const).filter(([, n]) => n > 0);
    each.sort((a, b) => b[1] - a[1]);
    // The relations that read the most, for a failure's message.
    const by = each.slice(0, 4).map(([name, n]) => `${name} ${n}`).join(', ');
    return { value, reads: each.reduce((sum, [, n]) => sum + n, 0), by };
  } catch (err) {
    await e.query('rollback');
    throw err;
  }
}

/**
 * What keeps a VACUUM in this database from removing the versions its committed transactions left
 * dead: another session here holding a snapshot or an xid, a transaction prepared here, a
 * replication slot's xmin. Not a transaction in another database: VACUUM's horizon is the
 * database's own (though such a transaction keeps index scans from marking those entries dead).
 */
const HORIZON_SQL = `select format('pid %s: xid %s, xmin %s, %s', a.pid, a.backend_xid, a.backend_xmin, left(a.query, 60)) as who
    from pg_stat_activity as a
    where a.datname = current_database() and a.pid <> pg_backend_pid() and a.backend_type = 'client backend'
      and (a.backend_xid is not null or a.backend_xmin is not null)
  union all
  select format('prepared transaction %s', p.gid) from pg_prepared_xacts as p where p.database = current_database()
  union all
  select format('replication slot %s', s.slot_name) from pg_replication_slots as s where s.xmin is not null`;

async function horizonHolders(e: Engine): Promise<string[]> {
  return (await e.query<{ who: string }>(HORIZON_SQL)).map((r) => r.who);
}

/**
 * Vacuums ripresa.tasks, its dead index entries included (INDEX_CLEANUP ON: a vacuum that finds few
 * dead rows may otherwise leave the indexes as they are), once nothing holds this database's horizon
 * (HORIZON_SQL): a VACUUM that ran is no proof it could remove anything. This session holds nothing:
 * VACUUM refuses to run inside a transaction block, and its writes before committed.
 * Since the history layout (E17) a final parent's cascade is found in ripresa.final_parents
 * (final_parents_due), whose row the pass deletes once the parent's children are cancelled: the
 * same storage as tasks_cascade's, vacuumed with it. Unvacuumed, its dead entries are what grew the
 * rows a batch read (2026-11-11, PostgreSQL 17, 20 batches: 94 a level at 1,000 levels and 89 at
 * 10,000 of final_parents_due alone, growing batch by batch; vacuumed, 13 of final_parents, flat).
 */
async function vacuumTasks(e: Engine): Promise<void> {
  expect(await horizonHolders(e), "what holds this database's horizon, so that VACUUM can't remove the dead entries").toEqual([]);
  await e.query('vacuum (index_cleanup on) ripresa.tasks, ripresa.final_parents');
}

/**
 * One cascade batch, measured: the job, given a budget already spent, runs its first batch and
 * stops, since its loop checks the budget from the second batch on (530_wait_jobs.sql,
 * tick_cascade). The job alone: no other job's probes, and no timing decides how many batches run.
 * Under tick's own planner settings (ripresa_v1.tick's SET clause), the only ones the job runs with:
 * called bare, the planner seq-scans the small tables the history layout's move reads
 * (history_buckets, two lookups a moved task: 2 rows a bucket, 146 a level at 72 buckets; a new
 * finished partition or the overflow table before its first ANALYZE, a row a task finished so
 * far), which tick never does (rule g; 2026-11-11, PostgreSQL 17).
 */
function oneBatch(e: Engine): Promise<{ value: CascadeReport; reads: number; by: string }> {
  return measured(e, async () => {
    await e.query('set local jit = off; set local enable_seqscan = off; set local enable_bitmapscan = off; set local enable_sort = off');
    return (await e.one<{ r: CascadeReport }>("select ripresa.tick_cascade(ripresa.now(), clock_timestamp() - interval '1 second', 48) as r")).r;
  });
}

/**
 * A chain of DEPTH tasks, each the child of the one before, built in one statement as spawn and
 * wait_tasks leave them: every task with a child is waiting on it, and the leaf waits for a message
 * nobody sends. The root is waiting too, or ready when rootReady. Returns the ids by level.
 */
async function chain(e: Engine, rootReady: boolean, depth: number): Promise<string[]> {
  await e.putQueue('q', {});
  await e.query('create table public.chain as select g as level, ripresa.uuidv7() as id from generate_series(0, $1 - 1) as g', [depth]);
  await e.query(
    `insert into ripresa.tasks (id, queue, task, state, run_at, payload, max_attempts, retry, epoch,
       enqueued_at, parent_id, root_id, cascade_pending)
     select c.id, 'q', 'node',
            case when c.level = 0 and $2 then 'ready' else 'waiting' end,
            $3, '{}', 5, '{"kind": "fixed", "delay_ms": 0}', case when c.level = 0 and $2 then 0 else 1 end,
            $3, p.id, r.id, c.level < $1 - 1
     from public.chain as c
     left join public.chain as p on p.level = c.level - 1
     cross join (select id from public.chain where level = 0) as r`,
    [depth, rootReady, T0],
  );
  await e.query(
    `insert into ripresa.waits (task_id, seq, kind, name, epoch, topic, children, mode, created_at)
     select c.id, 0, 'wait', 'child', 1, null, array[k.id], 'all', $2::timestamptz
     from public.chain as c join public.chain as k on k.level = c.level + 1
     where not (c.level = 0 and $1)
     union all
     select c.id, 0, 'receive', 'never', 1, 'never', null, null, $2::timestamptz from public.chain as c where c.level = $3 - 1`,
    [rootReady, T0, depth],
  );
  await e.query('analyze ripresa.tasks');
  return (await e.query<{ id: string }>('select id from public.chain order by level')).map((r) => r.id);
}

/**
 * How a drain's storage stands. 'vacuumed', the work measured: tasks_cascade vacuumed before every
 * pass (vacuumTasks), so a pass's probes meet the entries the pass itself retires and none an earlier
 * one left, whatever other databases' transactions do; the caps bound that raw count (LEVEL_READS).
 * 'held': nothing vacuumed and this database's horizon held (cancelRootHeld), so no entry a pass
 * retires is removed or marked dead and every later probe passes it: the outcome and the progress
 * are checked, the rows read only reported, growing with the levels done.
 */
type Storage = 'vacuumed' | 'held';

/**
 * Ticks until the cascade has nothing left; checks each pass stayed bounded (and that the passes
 * stay under a fifth of the depth: a level per batch, many batches a pass), and, 'vacuumed', that the
 * rows the passes read so far stay within PASS_READS a pass and LEVEL_READS a level they cancelled,
 * whatever the depth: a pass that scanned the chain would fail at its first tick, not by the test's
 * timeout. Returns the passes, the time they took (the vacuums apart), the slowest one, and the rows read.
 */
async function cascadeToTheEnd(e: Engine, depth = DEPTH, storage: Storage = 'vacuumed'): Promise<Run> {
  let passes = 0;
  let slowest = 0;
  let reads = 0;
  let levels = 0;
  let vacuuming = 0;
  const ticks: { reads: number; levels: number; by: string }[] = [];
  const began = Date.now();
  for (;;) {
    if (storage === 'vacuumed') {
      const at = Date.now();
      await vacuumTasks(e);
      vacuuming += Date.now() - at;
    }
    const at = Date.now();
    const { value: t, reads: read, by } = await measured(e, () => e.tick(500));
    slowest = Math.max(slowest, Date.now() - at);
    const job = t.report.cascade as unknown as CascadeReport;
    expect(job).toMatchObject({ errors: 0, quarantined: 0 });
    // A scope per statement, within the tick's one budget of 48 for every job.
    const used = Object.values(t.report).reduce((n, r) => n + (typeof r === 'object' && r !== null ? Number(r.subxacts ?? 0) : 0), 0);
    expect(used).toBeLessThanOrEqual(48);
    passes++;
    reads += read;
    levels += job.cancelled;
    ticks.push({ reads: read, levels: job.cancelled, by });

    if (storage === 'vacuumed') {
      expect(reads, `rows read by ${passes} tick passes that cancelled ${levels} levels of ${depth.toLocaleString('en')} (the last: ${read}, ${by})`).toBeLessThanOrEqual(
        PASS_READS * passes + LEVEL_READS * levels,
      );
    }
    if (!job.more) return { storage, passes, ms: Date.now() - began - vacuuming, vacuuming, slowest, reads, levels, profile: profile(ticks) };
    expect(passes).toBeLessThan(depth / 5);
  }
}

interface Run {
  storage: Storage;
  passes: number;
  ms: number;
  /** The time spent vacuuming before the passes, 'vacuumed'. */
  vacuuming: number;
  slowest: number;
  reads: number;
  levels: number;
  /** Rows read a level cancelled, in each tenth of the passes: work that grew as the cascade went on shows here. */
  profile: string;
}

function profile(ticks: { reads: number; levels: number; by: string }[]): string {
  const out: string[] = [];
  for (let i = 0; i < 10; i++) {
    const part = ticks.slice(Math.floor((i * ticks.length) / 10), Math.floor(((i + 1) * ticks.length) / 10));
    const r = part.reduce((n, t) => n + t.reads, 0);
    const l = part.reduce((n, t) => n + t.levels, 0);
    if (part.length > 0) out.push(`${l > 0 ? (r / l).toFixed(0) : `${r}/0`} [${part.at(-1)?.by.split(',')[0] ?? ''}]`);
  }
  return out.join('; ');
}

function summary(what: string, depth: number, run: Run): string {
  const storage =
    run.storage === 'vacuumed'
      ? `tasks_cascade vacuumed before every pass, ${(run.vacuuming / 1000).toFixed(1)} s`
      : "nothing vacuumed, this database's horizon held: reported, not bounded";
  return (
    `${what}, ${depth.toLocaleString('en')} levels: ${run.passes} tick passes in ${(run.ms / 1000).toFixed(1)} s, the slowest ${run.slowest} ms; ` +
    `${run.reads.toLocaleString('en')} rows read (${storage}), ${(run.reads / Math.max(1, run.levels)).toFixed(1)} a level cancelled (by tenths of the passes: ${run.profile})`
  );
}

async function states(e: Engine): Promise<Record<string, number>> {
  const rows = await e.query<{ state: string; n: number }>(
    'select t.state, count(*)::int as n from public.chain as c join ripresa_test.tasks as t on t.id = c.id group by 1',
  );
  return Object.fromEntries(rows.map((r) => [r.state, r.n]));
}

/**
 * The rows a cascade batch reads a level it cancels, over BATCHES batches after WARM ones, once the
 * root of a `depth`-level chain is cancelled; then the cascade runs to its end. Each batch takes one
 * level: the child of the level before, from tasks_cascade vacuumed (vacuumTasks) of the entries the
 * batches before it left dead (SAME_READS: whether they count otherwise depends on other databases'
 * transactions).
 */
async function batchReads(e: Engine, depth: number): Promise<number> {
  const ids = await chain(e, false, depth);
  // Both depths measured from the same state: no dead index entry left by what ran before.
  await e.query('vacuum analyze ripresa.tasks');
  await e.query('vacuum analyze ripresa.waits');
  expect(await e.cancel(ids[0] as string)).toBe('cancelled');
  const vacuumed = async () => {
    await vacuumTasks(e);
    return oneBatch(e);
  };
  for (let i = 0; i < WARM; i++) await vacuumed();
  const each: number[] = [];
  let levels = 0;
  let last = '';
  for (let i = 0; i < BATCHES; i++) {
    const { value: r, reads, by } = await vacuumed();
    last = by;
    expect(r).toMatchObject({ errors: 0, quarantined: 0, more: true, cancelled: 1 });
    each.push(reads);
    levels += r.cancelled;
  }
  const run = await cascadeToTheEnd(e, depth);
  expect(await states(e)).toEqual({ cancelled: depth });
  const perLevel = each.reduce((a, b) => a + b, 0) / levels;
  console.log(`${summary('a cascade batch', depth, run)}; one batch at a time, the rows read by each: ${each.join(' ')} (${perLevel.toFixed(1)} a level; the last batch's: ${last})`);
  return perLevel;
}

// The chain tests, each run at 10,000 levels and, heavy, at 100,000. Their titles stay literal: the
// docs link to them.
const OPT_OUT = 'builds its chain with direct inserts, without the attempts behind its waits';
const SHORT_RUN = { timeout: 300_000 };
const HEAVY_RUN = { timeout: 3_600_000, skip: HEAVY ? false : 'heavy: set RIPRESA_E2E_HEAVY=1' };

/** Cancelling the root cancels every level, iteratively. */
async function cancelRoot(e: Engine, depth: number): Promise<void> {
  const ids = await chain(e, false, depth);
  const root = ids[0] as string;
  expect(await e.cancel(root)).toBe('cancelled');
  const run = await cascadeToTheEnd(e, depth);
  expect(await states(e)).toEqual({ cancelled: depth });
  // Each level's wait resolved as cancelled; no wait is left behind.
  // Over both places (E17): each cancelled level is finished, its row and history moved or moving.
  const cps = await e.one<{ n: number }>(
    `select count(*)::int as n from ripresa_test.checkpoints as k join public.chain as c on c.id = k.task_id
     where k.value = '{"outcome": "cancelled"}'`,
  );
  expect(cps.n).toBe(depth);
  expect(await e.query('select task_id from ripresa.waits')).toEqual([]);
  const reasons = await e.query<{ reason: string; n: number }>(
    `select t.error ->> 'reason' as reason, count(*)::int as n
     from public.chain as c join ripresa_test.tasks as t on t.id = c.id where t.id <> $1 group by 1`,
    [root],
  );
  expect(reasons).toEqual([{ reason: 'parent_finished', n: depth - 1 }]);
  console.log(summary('cancelling the root', depth, run));
}

/**
 * cancelRoot unvacuumed, with this database's horizon held from before the root is cancelled to the
 * end ('held'): a snapshot (repeatable read, no xid) in another session of the test's own, as a long
 * transaction would hold it; without an xid it holds back no other database's tests. Nothing can
 * remove or mark dead the entries the passes retire. Every level is still cancelled, each pass within
 * its budget and the passes under a fifth of the depth; the rows read are reported, not bounded. The
 * holder is the one thing HORIZON_SQL sees, as vacuumTasks would.
 */
async function cancelRootHeld(e: Engine, db: TestDb, depth: number): Promise<void> {
  const ids = await chain(e, false, depth);
  const root = ids[0] as string;
  const holder = await db.session();
  await holder.query('begin isolation level repeatable read');
  const pid = (await holder.query<{ pid: number }>('select pg_backend_pid() as pid')).rows[0]?.pid;
  try {
    const held = [expect.stringMatching(new RegExp(`^pid ${pid}: xid , xmin \\d+,`))];
    expect(await horizonHolders(e), 'the snapshot holding the horizon').toEqual(held);
    expect(await e.cancel(root)).toBe('cancelled');
    const run = await cascadeToTheEnd(e, depth, 'held');
    expect(await horizonHolders(e), 'the snapshot, held to the end').toEqual(held);
    expect(await states(e)).toEqual({ cancelled: depth });
    const cps = await e.one<{ n: number }>(
      `select count(*)::int as n from ripresa_test.checkpoints as k join public.chain as c on c.id = k.task_id
       where k.value = '{"outcome": "cancelled"}'`,
    );
    expect(cps.n).toBe(depth);
    expect(await e.query('select task_id from ripresa.waits')).toEqual([]);
    const reasons = await e.query<{ reason: string; n: number }>(
      `select t.error ->> 'reason' as reason, count(*)::int as n
       from public.chain as c join ripresa_test.tasks as t on t.id = c.id where t.id <> $1 group by 1`,
      [root],
    );
    expect(reasons).toEqual([{ reason: 'parent_finished', n: depth - 1 }]);
    console.log(summary('cancelling the root, the horizon held', depth, run));
  } finally {
    await holder.query('commit');
  }
}

/** A root that completes has its unfinished descendants cancelled. */
async function completeRoot(e: Engine, depth: number): Promise<void> {
  const ids = await chain(e, true, depth);
  const root = await e.claimOne('q', { caps: NODE_CAPS });
  expect(root.task_id).toBe(ids[0] as string);
  expect(await e.complete(root, 'done')).toBe('ok');
  const run = await cascadeToTheEnd(e, depth);
  // The contract's fate for the children of a finished parent: cancelled, reason parent_finished.
  expect(await states(e)).toEqual({ succeeded: 1, cancelled: depth - 1 });
  const reasons = await e.query<{ reason: string; n: number }>(
    `select t.error ->> 'reason' as reason, count(*)::int as n
     from public.chain as c join ripresa_test.tasks as t on t.id = c.id where t.id <> $1 group by 1`,
    [root.task_id],
  );
  expect(reasons).toEqual([{ reason: 'parent_finished', n: depth - 1 }]);
  expect(await e.query('select task_id from ripresa.waits')).toEqual([]);
  console.log(summary('completing the root', depth, run));
}

/** An expired lease on the root is recovered, then, expired again with a cancel pending, cascades. */
async function reapRoot(e: Engine, depth: number): Promise<void> {
  const ids = await chain(e, true, depth);
  const root = ids[0] as string;
  // The lease runs out with attempts left: the reaper retries the root; nothing is cancelled.
  await e.claimOne('q', { caps: NODE_CAPS, leaseMs: 10_000 });
  await e.advance(10_000);
  let at = Date.now();
  let t = await e.tick(60_000);
  const firstReap = Date.now() - at;
  expect(t.report.running).toMatchObject({ reaped: 1 });
  expect(t.report.cascade).toMatchObject({ processed: 0 });
  expect(await states(e)).toEqual({ ready: 1, waiting: depth - 1 });

  // Again with a cancel pending: the reaper ends the root cancelled, and the cascade follows.
  const again = await e.claimOne('q', { caps: NODE_CAPS, leaseMs: 10_000 });
  expect(again.task_id).toBe(root);
  expect(await e.cancel(root)).toBe('cancel_requested');
  await e.advance(10_000);
  at = Date.now();
  t = await e.tick(500);
  const secondReap = Date.now() - at;
  expect(t.report.running).toMatchObject({ reaped: 1 });
  expect((await e.task(root)).state).toBe('cancelled');
  const run = await cascadeToTheEnd(e, depth);
  expect(await states(e)).toEqual({ cancelled: depth });
  console.log(`${summary("reaping the root's lease, then the cascade", depth, run)}; the reaping passes took ${firstReap} and ${secondReap} ms`);
}

test.describe('the cancellation cascade', () => {
  test('cancelling the root of a 10,000-level chain cancels every level, iteratively', SHORT_RUN, async ({ db, invariants }) => {
    invariants.optOut(OPT_OUT, ['I2r', 'I5']);
    const e = await Engine.open(db);
    await cancelRoot(e, DEPTH);
    // The same, unvacuumed and the horizon held, on a shorter chain: the rows its passes read grow
    // with the levels done (Storage).
    await e.query('drop table public.chain');
    await cancelRootHeld(e, db, SHORT);
  });

  test('a root that completes has its unfinished descendants cancelled', SHORT_RUN, async ({ db, invariants }) => {
    invariants.optOut(OPT_OUT, ['I2r', 'I5']);
    await completeRoot(await Engine.open(db), DEPTH);
  });

  test('an expired lease on the root of a 10,000-level chain is still recovered, then cascades', SHORT_RUN, async ({ db, invariants }) => {
    invariants.optOut(OPT_OUT, ['I2r', 'I5']);
    await reapRoot(await Engine.open(db), DEPTH);
  });

  // B3: one batch at a time (the job given a budget already spent), so neither the machine's speed
  // nor another job decides what is measured, each from a vacuumed tasks_cascade (SAME_READS). A batch
  // that scanned ripresa.tasks would read about 10,000 more rows a level at 10,000 levels than at 1,000.
  test('a cascade batch reads as many rows a level at 1,000 levels as at 10,000: the work of a pass does not grow with the chain', SHORT_RUN, async ({ db, invariants }) => {
    invariants.optOut(OPT_OUT, ['I2r', 'I5']);
    const e = await Engine.open(db);
    // A finished history first, as any installation has: statistics that see no finished task at
    // all can plan a probe of the cascade's over tasks_finished, which then reads every task the
    // cascade has finished so far (reported apart: not what this test compares).
    await e.putQueue('q', {});
    await e.query(
      `insert into ripresa.tasks (id, queue, task, state, run_at, payload, max_attempts, retry, epoch, enqueued_at, finished_at, expire_at, root_id)
       select s.id, 'q', 'job', 'succeeded', $1, '{}', 5, '{"kind": "none"}', 1, $1, $1, $1::timestamptz + interval '1 day', s.id
       from (select ripresa.uuidv7() as id from generate_series(1, $2)) as s`,
      [T0, SHORT],
    );
    const short = await batchReads(e, SHORT);
    await e.query('drop table public.chain'); // its 1,000 cancelled tasks stay: the long chain only grows the table
    const long = await batchReads(e, DEPTH);
    expect(short, `rows a batch read a level at ${SHORT.toLocaleString('en')} levels`).toBeLessThanOrEqual(LEVEL_READS);
    expect(long, `rows a batch read a level at ${DEPTH.toLocaleString('en')} levels`).toBeLessThanOrEqual(LEVEL_READS);
    expect(long - short, `rows a batch read a level: ${short.toFixed(1)} at ${SHORT.toLocaleString('en')} levels, ${long.toFixed(1)} at ${DEPTH.toLocaleString('en')}`).toBeLessThanOrEqual(SAME_READS);
  });

  test('cancelling the root of a 100,000-level chain cancels every level, iteratively (heavy)', HEAVY_RUN, async ({ db, invariants }) => {
    invariants.optOut(OPT_OUT, ['I2r', 'I5']);
    await cancelRoot(await Engine.open(db), LONG);
  });

  test('completing the root of a 100,000-level chain cancels its unfinished descendants (heavy)', HEAVY_RUN, async ({ db, invariants }) => {
    invariants.optOut(OPT_OUT, ['I2r', 'I5']);
    await completeRoot(await Engine.open(db), LONG);
  });

  test('an expired lease on the root of a 100,000-level chain is still recovered, then cascades (heavy)', HEAVY_RUN, async ({ db, invariants }) => {
    invariants.optOut(OPT_OUT, ['I2r', 'I5']);
    await reapRoot(await Engine.open(db), LONG);
  });

  test('a running child is asked to cancel, and its own children follow once it stops', async ({ db }) => {
    const e = await Engine.open(db);
    const root = await e.enqueue('q', 'node', {});
    const r = await e.claimOne('q', { caps: NODE_CAPS });
    const child = (await spawn(e, r, 0, 'child', 'node', {})).child_id as string;
    const c = await e.claimOne('q', { caps: NODE_CAPS });
    const grandchild = (await spawn(e, c, 0, 'grandchild', 'node', {})).child_id as string;
    expect(await e.complete(r, 'root done')).toBe('ok');
    let t = await e.tick(60_000);
    expect(t.report.cascade).toMatchObject({ cancel_requested: 1, cancelled: 0 });
    expect((await e.task(child)).cancel_requested).toBe(true);
    expect((await e.task(grandchild)).state).toBe('ready');
    // The child's next suspension point ends it cancelled; then its child goes.
    expect((await receive(e, c, 1, 'w', 'topic')).status).toBe('cancelled');
    t = await e.tick(60_000);
    expect(t.report.cascade).toMatchObject({ cancelled: 1 });
    expect((await e.task(grandchild)).state).toBe('cancelled');
    expect((await e.task(root)).state).toBe('succeeded');
  });
  test('retention keeps a finished parent until the cascade has passed it', async ({ db }) => {
    const e = await Engine.open(db);
    // E17: a retention fence settled at now first (a throwaway task, the tick that publishes the
    // fence and the one that settles it), so the tasks finishing at this instant register themselves
    // in the row-delete cursor's deferrals, which the next tick takes.
    await e.putQueue('fence', { retention_ms: 0 });
    await e.enqueue('fence', 'node', {});
    expect(await e.complete(await e.claimOne('fence', { caps: NODE_CAPS }), null)).toBe('ok');
    expect((await e.tick(60_000)).report.retention).toMatchObject({ fence_published: true });
    expect((await e.tick(60_000)).report.retention).toMatchObject({ deleted: 1 });
    await e.putQueue('q', { retention_ms: 0 });
    const root = await e.enqueue('q', 'node', {});
    const r = await e.claimOne('q', { caps: NODE_CAPS });
    const child = (await spawn(e, r, 0, 'child', 'node', {})).child_id as string;
    expect(await e.complete(r, 'done')).toBe('ok');
    // Retention runs after the cascade in a pass: the cascade cancels the child and clears the
    // parent's flag, then retention keeps the parent, which still has its child when asked, and
    // deletes the child.
    const t = await e.tick(60_000);
    expect(t.report.cascade).toMatchObject({ cancelled: 1, parents_done: 1 });
    expect(t.report.retention).toMatchObject({ deleted: 1, kept: 1 });
    expect((await e.task(root)).state).toBe('succeeded');
    expect(await e.query('select id from ripresa_test.tasks where id = $1', [child])).toEqual([]);
    // A kept task is asked again a minute later.
    await e.advance(60_000);
    await e.tick(60_000);
    expect(await e.query('select id from ripresa_test.tasks')).toEqual([]);
  });
});
