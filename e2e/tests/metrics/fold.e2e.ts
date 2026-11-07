// The fold in rounds (E18 round 1b, contract "Observability (E18)", design 2.2 and 2.9): tick's
// metrics job (901_metrics_fold.sql) seals a snapshot, folds exactly the deltas it sees over as
// many batches and runs as that takes, applies them into cut rows and publishes the round; it runs
// once per transaction, and each batch writes at most 500 rows.
import { randomBytes } from 'node:crypto';

import pg from 'pg';

import { ADMIN_URL, urlFor } from '../../fixtures/db.ts';
import { expect, test } from '../../fixtures/index.ts';
import { HEAVY } from '../claims/helpers.ts';
import { Engine } from '../engine/helpers.ts';
import {
  belowLow,
  gaugeDiffs,
  pendingPerKey,
  published,
  publishedDiffs,
  runFold,
  scrape,
  settle,
  total,
} from './helpers.ts';

type Report = Record<string, unknown> & { trace?: { step: string; rows: number }[] };

/** n enqueues in one statement, task names k0 … k(keys - 1) round-robin, queues q0 … likewise. */
async function enqueueMany(e: Engine, n: number, opts: { keys?: number; queues?: number; from?: number } = {}): Promise<void> {
  await e.query(
    `select count(*) from generate_series($1::int, $1::int + $2::int - 1) as g,
       lateral ripresa_v1.enqueue('q' || (g % $4::int), 'k' || (g % $3::int), '{}', '{}') as x`,
    [opts.from ?? 0, n, opts.keys ?? 1, opts.queues ?? 1],
  );
}

const readyOf = async (e: Engine, opts: { fresh?: boolean; queue?: string } = {}) =>
  total(await scrape(e.client, { ...opts, histograms: false }), 'ripresa_tasks', ['ready']);

test.describe('rounds', () => {
  test("a delta in flight at a seal, committed after it, is in the next round's cut and not this one's", async ({ db }) => {
    const e = await Engine.open(db);
    const w = await Engine.open(db);
    await e.enqueue('q', 'job', 'a');
    await settle(e.client);
    expect(await readyOf(e)).toBe(1);
    await w.query('begin');
    await w.enqueue('q', 'job', 'late');
    await e.enqueue('q', 'job', 'b');
    // The round seals while the enqueue is open (a one-batch run), then the writer commits.
    expect(await runFold(e.client, 0)).toMatchObject({ batches: 1, more: true });
    await w.query('commit');
    for (let i = 0; i < 20 && (await runFold(e.client, 0)).published == null; i++);
    expect(await readyOf(e)).toBe(2);
    expect(await readyOf(e, { fresh: true })).toBe(3);
    await settle(e.client);
    expect(await readyOf(e)).toBe(3);
    expect(await belowLow(e.client)).toBe(0);
    expect(await publishedDiffs(e.client)).toEqual([]);
  });

  test('a round spread over several runs by a one-batch budget publishes the counts of its seal', async ({ db }) => {
    const e = await Engine.open(db);
    await enqueueMany(e, 500);
    await settle(e.client);
    await enqueueMany(e, 300, { from: 500 });
    expect(await runFold(e.client, 0)).toMatchObject({ batches: 1, more: true });
    // The table as of the seal: no transition committed since.
    const atSeal = (await e.query<{ n: string }>("select count(*) as n from ripresa.tasks where state = 'ready'"))[0]?.n;
    expect(Number(atSeal)).toBe(800);
    // Transitions after the seal: 60 claims, 20 completions.
    const ls = await e.claim('q0', { limit: 60, caps: [{ task: 'k0', version: 1 }] });
    for (const l of ls.slice(0, 20)) expect(await e.complete(l)).toBe('ok');
    let runs = 0;
    let r: Record<string, unknown>;
    do {
      r = await runFold(e.client, 0);
      runs++;
    } while (r.published == null && runs < 100);
    expect(runs).toBeGreaterThan(3);
    const cut = await scrape(e.client, { histograms: false });
    expect(total(cut, 'ripresa_tasks', ['ready'])).toBe(800);
    expect(total(cut, 'ripresa_tasks', ['running'])).toBe(0);
    expect(total(cut, 'ripresa_tasks_enqueued_total')).toBe(800);
    const now = await scrape(e.client, { fresh: true, histograms: false });
    expect(total(now, 'ripresa_tasks', ['ready'])).toBe(740);
    expect(total(now, 'ripresa_tasks', ['running'])).toBe(40);
    expect(total(now, 'ripresa_metrics_exact')).toBe(1);
    await settle(e.client);
    expect(await publishedDiffs(e.client)).toEqual([]);
    expect(await gaugeDiffs(e.client)).toEqual([]);
  });

  test('the metrics job skips inside REPEATABLE READ and SERIALIZABLE, and an idle run reports no due time and opens no scope', async ({ db }) => {
    const e = await Engine.open(db);
    await e.enqueue('q', 'job', {});
    for (const level of ['repeatable read', 'serializable']) {
      await e.query(`begin isolation level ${level}`);
      const t = await e.tick();
      expect(t.report.metrics).toMatchObject({ skipped: true, reason: 'isolation' });
      expect(t.report.skipped).toContain('metrics');
      await e.query('commit');
    }
    const first = await e.tick();
    expect(first.report.metrics).toMatchObject({ subxacts: 0, folded: 1, published: expect.any(Number) });
    await settle(e.client);
    const idle = await e.tick();
    expect(idle.report.metrics).toMatchObject({ batches: 0, subxacts: 0, next_due_at: null, more: false, folded: 0 });
    expect(await readyOf(e)).toBe(1);
  });

  test('an idle install publishes once in 10 s: a new generation, no cut row rewritten', async ({ db }) => {
    const e = await Engine.open(db);
    await e.enqueue('q', 'job', {});
    await settle(e.client);
    const before = await published(e.client);
    const cuts = async () => Number((await e.one<{ n: string }>('select count(*) as n from ripresa.metric_queue_cut')).n);
    const n = await cuts();
    await e.advance(9_000);
    expect((await runFold(e.client)).batches).toBe(0);
    await e.advance(1_001);
    expect(await runFold(e.client)).toMatchObject({ published: before.gen + 1, folded: 0, applied: 0 });
    expect(await cuts()).toBe(n);
    expect(await readyOf(e)).toBe(1);
  });
});

// The seal records the running transactions of this database only (metric_running_xids filters
// pg_stat_activity by datname, and prepared transactions by database): the shared server's other
// databases have transactions the fold never waits for (design 3.2, the xid 20360662 that stopped
// the prototype's mark).
test("a transaction holding an xid in another database doesn't stop the mark; one in this database does until it ends", async ({ db }) => {
  const e = await Engine.open(db);
  const name = `t_${Date.now()}_e18xdb${randomBytes(3).toString('hex')}`;
  const admin = new pg.Client({ connectionString: ADMIN_URL });
  await admin.connect();
  let other: pg.Client | undefined;
  // The last delta id allocated (the fold deletes what it folds, so not the table's max).
  const lastId = async () => Number((await e.one<{ n: string }>('select ripresa.metric_last() as n')).n);
  const unfolded = async () => total(await scrape(e.client, { histograms: false }), 'ripresa_metrics_unfolded');
  try {
    await admin.query(`create database "${name}"`);
    other = new pg.Client({ connectionString: urlFor(name) });
    await other.connect();
    await other.query('begin');
    const xid = (await other.query<{ x: string }>('select pg_current_xact_id()::text as x')).rows[0]?.x;
    // Running for the test's whole duration, and in the set E11's barrier reads, but of another database.
    const seen = await e.one<{ n: string; status: string }>(
      `select (select count(*) from pg_stat_activity where datname = $1 and backend_xid = xid($2::xid8)) as n,
              pg_xact_status($2::xid8) as status`,
      [name, xid],
    );
    expect(seen).toEqual({ n: '1', status: 'in progress' });
    await e.enqueue('q', 'job', 'a');
    await settle(e.client);
    const a = await lastId();
    expect(a).toBeGreaterThan(0);
    // Past the open transaction: every delta folded and the mark beyond them, exact-now with nothing to add.
    expect((await published(e.client)).low).toBeGreaterThan(a);
    expect(await unfolded()).toBe(0);
    expect(await readyOf(e)).toBe(1);
    expect(await readyOf(e, { fresh: true })).toBe(1);

    // The control: a transaction of this database holding an xid stops the mark until it ends.
    const w = await Engine.open(db);
    await w.query('begin');
    await w.query('select pg_current_xact_id()');
    await e.enqueue('q', 'job', 'b');
    await settle(e.client);
    const b = await lastId();
    expect((await published(e.client)).low).toBeLessThanOrEqual(b);
    expect(await unfolded()).toBeGreaterThan(0);
    expect(await readyOf(e)).toBe(2);
    await w.query('commit');
    await settle(e.client);
    expect((await published(e.client)).low).toBeGreaterThan(b);
    expect(await unfolded()).toBe(0);
    // The other database's transaction is still open throughout.
    expect((await e.one<{ s: string }>('select pg_xact_status($1::xid8) as s', [xid])).s).toBe('in progress');
    expect(await belowLow(e.client)).toBe(0);
    expect(await publishedDiffs(e.client)).toEqual([]);
  } finally {
    await other?.query('rollback').catch(() => {});
    await other?.end().catch(() => {});
    await admin.query(`drop database if exists "${name}" with (force)`).catch(() => {});
    await admin.end();
  }
});


test.describe('R2-B1: the folder as a writer', () => {
  test('enqueue, tick twice (one run) and commit in one transaction: counted once, nothing below low', async ({ db }) => {
    const e = await Engine.open(db);
    await e.query('begin');
    await e.enqueue('q', 'job', {});
    const a = await e.tick();
    expect(a.report.metrics).toMatchObject({ batches: expect.any(Number) });
    const b = await e.tick();
    expect(b.report.metrics).toMatchObject({ skipped: true, reason: 'ran_in_transaction' });
    expect(b.report.skipped).toContain('metrics');
    await e.query('commit');
    await settle(e.client);
    expect(await readyOf(e)).toBe(1);
    expect(await readyOf(e, { fresh: true })).toBe(1);
    expect(await belowLow(e.client)).toBe(0);
    expect(await gaugeDiffs(e.client)).toEqual([]);
    expect(await publishedDiffs(e.client)).toEqual([]);
  });

  test('a task moved on in the folding transaction is never published in a state no committed snapshot had', async ({ db }) => {
    const e = await Engine.open(db);
    await e.enqueue('q', 'other', {});
    await settle(e.client);
    await e.query('begin');
    await e.enqueue('q', 'job', {});
    await e.tick();
    const l = await e.claimOne('q', { caps: [{ task: 'job', version: 1 }] });
    expect(await e.complete(l)).toBe('ok');
    await e.tick();
    await e.query('commit');
    for (let i = 0; i < 20; i++) {
      const r = await runFold(e.client, 0);
      const cut = await scrape(e.client, { histograms: false });
      // Committed states: before (1 ready, other) and after (the same, job succeeded).
      expect({ i, ready: total(cut, 'ripresa_tasks', ['ready']), running: total(cut, 'ripresa_tasks', ['running']) }).toEqual({ i, ready: 1, running: 0 });
      if (r.batches === 0) break;
    }
    expect(total(await scrape(e.client), 'ripresa_tasks_finished_total', ['succeeded'])).toBe(1);
    expect(await belowLow(e.client)).toBe(0);
  });

  test('a savepoint rolled back inside a writer that commits leaves nothing counted and nothing below low', async ({ db }) => {
    const e = await Engine.open(db);
    await e.query('begin');
    await e.query('savepoint s');
    await e.enqueue('q', 'job', 'gone');
    await e.query('rollback to savepoint s');
    await e.enqueue('q', 'job', 'kept');
    await e.tick();
    await e.query('commit');
    await settle(e.client);
    const cut = await scrape(e.client, { histograms: false });
    expect(total(cut, 'ripresa_tasks', ['ready'])).toBe(1);
    expect(total(cut, 'ripresa_tasks_enqueued_total')).toBe(1);
    expect(await belowLow(e.client)).toBe(0);
    expect(await gaugeDiffs(e.client)).toEqual([]);
  });
});

test.describe('R3-B1: one run per transaction', () => {
  test('a second tick in a transaction skips the job and writes nothing of the fold', async ({ db }) => {
    const e = await Engine.open(db);
    await e.enqueue('q', 'job', {});
    await e.query('begin');
    expect((await e.tick()).report.metrics).toMatchObject({ folded: 1 });
    const rows = async () => Number((await e.one<{ n: string }>('select ripresa.metric_rows_written() as n')).n);
    const before = await rows();
    for (let i = 0; i < 3; i++) {
      const t = await e.tick();
      expect(t.report.metrics).toEqual({ skipped: true, reason: 'ran_in_transaction', next_due_at: null });
    }
    expect(await rows()).toBe(before);
    await e.query('commit');
  });

  test('a run rolled back in a savepoint takes the mark with it: a retry runs, a third call skips', async ({ db }) => {
    const e = await Engine.open(db);
    await e.enqueue('q', 'job', {});
    await e.query('begin');
    await e.query('savepoint s');
    expect((await e.tick()).report.metrics).toMatchObject({ folded: 1 });
    await e.query('rollback to savepoint s');
    expect((await e.tick()).report.metrics).toMatchObject({ folded: 1 });
    expect((await e.tick()).report.metrics).toMatchObject({ skipped: true, reason: 'ran_in_transaction' });
    await e.query('commit');
    await settle(e.client);
    expect(await readyOf(e)).toBe(1);
    expect(await gaugeDiffs(e.client)).toEqual([]);
    expect(await belowLow(e.client)).toBe(0);
  });

  test("a run whose transaction aborts is retried by the next transaction's", async ({ db }) => {
    const e = await Engine.open(db);
    await e.enqueue('q', 'job', {});
    await e.query('begin');
    expect((await e.tick()).report.metrics).toMatchObject({ folded: 1 });
    await e.query('rollback');
    expect((await e.tick()).report.metrics).toMatchObject({ folded: 1 });
    // 200 runs rolled back in savepoints before one is kept.
    await e.enqueue('q', 'job', {});
    await e.query('begin');
    for (let i = 0; i < 200; i++) {
      await e.query('savepoint s');
      await runFold(e.client, 0);
      await e.query('rollback to savepoint s');
    }
    await runFold(e.client);
    await e.query('commit');
    await settle(e.client);
    expect(await readyOf(e)).toBe(2);
    expect(await gaugeDiffs(e.client)).toEqual([]);
    expect(await publishedDiffs(e.client)).toEqual([]);
    expect(await belowLow(e.client)).toBe(0);
  });
});

test.describe('R2-B3 and R3-B1: the batch budget', () => {
  /**
   * Runs the job under a small budget, each run its own transaction with the trace on, until it
   * settles: after every run at most one pending row a key and exact-now equal to the table; every
   * batch's rows, counted from pg_stat_xact_user_tables, at most 500.
   */
  async function runBudgeted(e: Engine, label: string): Promise<{ runs: number; max: Record<string, number> }> {
    await e.query("set ripresa.metrics_trace = 'on'");
    const max: Record<string, number> = {};
    let runs = 0;
    for (; runs < 5_000; runs++) {
      const r = (await runFold(e.client, 15)) as Report;
      for (const s of r.trace ?? []) max[s.step] = Math.max(max[s.step] ?? 0, s.rows);
      expect(await pendingPerKey(e.client), `${label}, run ${runs}`).toBeLessThanOrEqual(1);
      expect(await gaugeDiffs(e.client), `${label}, run ${runs}`).toEqual([]);
      if (r.batches === 0) break;
    }
    await e.query('reset ripresa.metrics_trace');
    for (const [step, rows] of Object.entries(max)) expect({ label, step, rows: Math.min(rows, 500) }).toEqual({ label, step, rows });
    expect(max.fold ?? 0).toBeLessThanOrEqual(100);
    expect(max.flush ?? 0).toBeLessThanOrEqual(497);
    expect(Math.max(max.apply ?? 0, max.publish ?? 0)).toBeLessThanOrEqual(496);
    expect(await publishedDiffs(e.client)).toEqual([]);
    return { runs, max };
  }

  test(`one hot routing key: ${HEAVY ? '60,000' : '6,000'} deltas`, { timeout: 280_000 }, async ({ db }) => {
    const e = await Engine.open(db);
    await enqueueMany(e, HEAVY ? 60_000 : 6_000);
    const { runs, max } = await runBudgeted(e, 'hot key');
    expect(runs).toBeGreaterThan(1);
    expect(max.fold).toBe(99);
    expect(await readyOf(e)).toBe(HEAVY ? 60_000 : 6_000);
  });

  test(`1,000 routing keys interleaved over three rounds, the flush superseding pending rows and the apply cut rows`, { timeout: 280_000 }, async ({ db }) => {
    const e = await Engine.open(db);
    const per = HEAVY ? 20 : 2;
    let n = 0;
    for (let round = 0; round < 3; round++) {
      await enqueueMany(e, 1_000 * per, { keys: 1_000, from: n });
      n += 1_000 * per;
      await runBudgeted(e, `round ${round}`);
    }
    expect(await readyOf(e)).toBe(n);
    // Each key's cut rows at rest: its newest published one and at most the one it superseded.
    const most = await e.one<{ n: string }>('select max(n) as n from (select count(*) as n from ripresa.metric_key_cut group by queue, task, version) as x');
    expect(Number(most.n)).toBeLessThanOrEqual(2);
  });

  test('99 queues of two deltas each: the widest batch', async ({ db }) => {
    const e = await Engine.open(db);
    await enqueueMany(e, 198, { queues: 99 });
    const { max } = await runBudgeted(e, '99 queues');
    // 198 keys (99 routing keys and their queues) in one flush batch, two rows each at most.
    expect(max.flush).toBeGreaterThanOrEqual(3 * 99);
    expect(await readyOf(e)).toBe(198);
  });
});

test('a rolled-back enqueue leaves no delta; with an enqueue left open, the fold runs under lock_timeout 1ms and leaves its delta', async ({ db }) => {
  const e = await Engine.open(db);
  const open = await Engine.open(db);
  await e.query('begin');
  await e.enqueue('q', 'job', 'gone');
  await e.query('rollback');
  await e.enqueue('q', 'job', 'a');
  await open.query('begin');
  await open.enqueue('q', 'job', 'open');
  await e.query("set lock_timeout = '1ms'");
  await settle(e.client);
  expect(await readyOf(e)).toBe(1);
  expect(Number((await e.one<{ n: string }>('select count(*) as n from ripresa.metric_deltas')).n)).toBe(0);
  await open.query('commit');
  expect(Number((await e.one<{ n: string }>('select count(*) as n from ripresa.metric_deltas')).n)).toBe(1);
  await settle(e.client);
  expect(await readyOf(e)).toBe(2);
});
