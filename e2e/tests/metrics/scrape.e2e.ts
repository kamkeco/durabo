// The scrape and the per-key read (E18, contract "Observability (E18)", design 2.2 and 2.9):
// metrics() reads a constant number of buffers whatever the tasks table holds, through an index to
// every growing table; a one-queue read doesn't grow with the other queues (S5); every read refuses
// a snapshot older than the call (R2-B2); a pinned horizon, a long writer and an open run of the
// metrics job cost a READ COMMITTED reader nothing (B3, R3-B1), and exact-now declines past K.
import { expect, test } from '../../fixtures/index.ts';
import { callBuffers, HEAVY, planProblems, statementPlans } from '../claims/helpers.ts';
import { Engine, sqlError } from '../engine/helpers.ts';
import { published, scrape, settle, total } from './helpers.ts';

const READS = {
  all: 'select * from ripresa_v1.metrics()',
  one: "select * from ripresa_v1.metrics('q')",
  fresh: "select * from ripresa_v1.metrics('q', true, true)",
  freshAll: 'select * from ripresa_v1.metrics(null, true, true)',
  key: "select * from ripresa.metric_key_now('q', 'job', 1)",
  demand: "select * from ripresa_v1.demand('q')",
} as const;
type Read = keyof typeof READS;

/**
 * The buffers of a read's statements on the counts (those that name a metric table, the queue's
 * per-key oldest-ready probes included), from their plans. The scrape's other samples are left
 * out: the tick lag (maintenance_lag, contract section 8) reads each tick job's own rows, whose dead
 * versions a pinned horizon keeps, at a cost that isn't E18's to bound.
 */
async function countsBuffers(e: Engine, sql: string): Promise<number> {
  let n = 0;
  for (const s of await statementPlans(e.client, sql)) {
    if (/ripresa\.metric_(published|key_cut|queue_cut|pending|deltas|key_dir)/.test(s.query) && !/^\s*select \* from ripresa(_v1)?\./.test(s.query)) {
      n += Number((s.plan as unknown as Record<string, unknown>)['Shared Hit Blocks'] ?? 0) + Number((s.plan as unknown as Record<string, unknown>)['Shared Read Blocks'] ?? 0);
    }
  }
  return n;
}

/**
 * The plan guard's problems in a read, but for the two tables a read walks whole by design, neither
 * growing with the workload: the queues, which the all-queues reads list (one row each), and
 * metric_job_errors (a row per tick job at most).
 */
async function plan(e: Engine, sql: string): Promise<string[]> {
  return planProblems(await statementPlans(e.client, sql)).filter((p) => !/^full Index (Only )?Scan on (queues|metric_job_errors) /.test(p));
}

async function buffers(e: Engine, reads: readonly Read[]): Promise<Record<string, number>> {
  const out: Record<string, number> = {};
  for (const r of reads) {
    await callBuffers(e.client, READS[r]); // warm the plans
    out[r] = await countsBuffers(e, READS[r]);
    out[`${r}_call`] = await callBuffers(e.client, READS[r]);
  }
  return out;
}

/** Each read's buffers grew by at most `slack` (one index level per probe) over `before`. */
function flat(before: Record<string, number>, after: Record<string, number>, slack: Record<string, number>, note: string): void {
  for (const [r, b] of Object.entries(before)) {
    if (r.endsWith('_call')) continue; // the whole call's, reported only
    const a = after[r] ?? 0;
    expect({ note, read: r, before: b, after: a, flat: a - b <= (slack[r] ?? 2) }).toEqual({ note, read: r, before: b, after: a, flat: true });
  }
}

const readyOf = async (e: Engine, opts: { fresh?: boolean; queue?: string } = {}) =>
  total(await scrape(e.client, { ...opts, histograms: false }), 'ripresa_tasks', ['ready']);
const exactOf = async (e: Engine, queue?: string) =>
  total(await scrape(e.client, { ...(queue === undefined ? {} : { queue }), fresh: true, histograms: false }), 'ripresa_metrics_exact');
const tableReady = async (e: Engine) =>
  Number((await e.one<{ n: string }>("select count(*) as n from ripresa.tasks where state = 'ready'")).n);

// The design's default-suite size (10,000 and 100,000) runs about 90 s here, past the rules' 60 s:
// 10,000 and 30,000 by default, the design's 1M and 10M under RIPRESA_E2E_HEAVY=1.
test(`the scrape reads the same buffers with ${HEAVY ? '1M pending and 10M' : '10,000 pending and 30,000'} finished tasks as with none, through an index`, { timeout: HEAVY ? 3_600_000 : 280_000 }, async ({ db }) => {
  const e = await Engine.open(db);
  await e.enqueue('q', 'job', {});
  await settle(e.client);
  const reads: Read[] = ['all', 'one', 'fresh', 'freshAll', 'key', 'demand'];
  const before = await buffers(e, reads);
  const pending = HEAVY ? 1_000_000 : 10_000;
  const finished = HEAVY ? 10_000_000 : 30_000;
  for (let from = 0; from < pending + finished; from += 100_000) {
    await e.query(
      `select count(*) from generate_series($1::int, least($1::int + 99999, $2::int - 1)) as g,
         lateral ripresa_v1.enqueue('q', 'job', jsonb_build_object('g', g), '{}') as x`,
      [from, pending + finished],
    );
  }
  await e.query(
    `update ripresa.tasks set state = 'succeeded', entered_by = 's', entered_at = ripresa.now(), finished_at = ripresa.now(),
       expire_at = ripresa.now() + interval '7 days'
     where id in (select id from ripresa.tasks where state = 'ready' order by id limit $1)`,
    [finished],
  );
  await e.query('vacuum analyze ripresa.tasks');
  await settle(e.client, 100_000);
  expect(await readyOf(e)).toBe(pending + 1);
  const after = await buffers(e, reads);
  console.log(`budget: before ${JSON.stringify(before)}, after ${JSON.stringify(after)}`);
  // An index level more on the tasks and on the counts' tables at most, per probe.
  flat(before, after, { all: 4, one: 4, fresh: 5, freshAll: 5, key: 3, demand: 4 }, `${pending} pending, ${finished} finished`);
  for (const r of reads) expect({ r, problems: await plan(e, READS[r]) }).toEqual({ r, problems: [] });
});

test.describe('R2-B2: a snapshot older than the call is refused', () => {
  const CALLS: Read[] = ['one', 'fresh', 'key', 'demand'];
  const SCANS = `select pg_stat_clear_snapshot(), (select coalesce(sum(seq_scan + coalesce(idx_scan, 0)), 0)::bigint
                   from pg_stat_xact_user_tables where schemaname = 'ripresa' and relname like 'metric%') as n`;

  for (const how of ['repeatable read', 'serializable', 'an imported snapshot']) {
    test(`at ${how}, each read raises 25000 with its hint before reading`, async ({ db }) => {
      const e = await Engine.open(db);
      const x = await Engine.open(db);
      await e.enqueue('q', 'job', {});
      await settle(e.client);
      for (const c of CALLS) {
        if (how === 'an imported snapshot') {
          await x.query('begin isolation level repeatable read');
          const { s } = await x.one<{ s: string }>('select pg_export_snapshot() as s');
          await e.query('begin isolation level repeatable read');
          await e.query(`set transaction snapshot '${s}'`);
        } else {
          await e.query(`begin isolation level ${how}`);
        }
        const s0 = Number((await e.one<{ n: string }>(SCANS)).n);
        await e.query('savepoint s');
        const err = await e.query(READS[c]).then(() => null, (r: { code?: string; hint?: string }) => r);
        await e.query('rollback to savepoint s');
        const s1 = Number((await e.one<{ n: string }>(SCANS)).n);
        await e.query('rollback');
        if (how === 'an imported snapshot') await x.query('rollback');
        expect({ c, code: err?.code, hint: err?.hint }).toMatchObject({ c, code: '25000', hint: expect.stringMatching(/READ COMMITTED/) });
        expect({ c, scans: s1 - s0 }).toEqual({ c, scans: 0 });
      }
      // At READ COMMITTED they answer, and read the metric tables (the counter's positive control).
      await e.query('begin isolation level read committed');
      const s0 = Number((await e.one<{ n: string }>(SCANS)).n);
      for (const c of CALLS) expect((await e.query(READS[c])).length, c).toBeGreaterThan(0);
      expect(Number((await e.one<{ n: string }>(SCANS)).n)).toBeGreaterThan(s0);
      await e.query('commit');
    });
  }
});

test('B3, a long writer: exact-now answers while fewer than K deltas follow it, declines past K, and answers again once it commits', async ({ db }) => {
  const e = await Engine.open(db);
  const w = await Engine.open(db);
  await e.query("set ripresa.metrics_k = '50'");
  // The queue exists before the writer opens (its creation would hold the other enqueues).
  await e.query("select ripresa_v1.put_queue('q', '{}')");
  await w.query('begin');
  await w.enqueue('q', 'job', 'long');
  for (let i = 0; i < 20; i++) await e.enqueue('q', 'job', i);
  await settle(e.client);
  expect(await exactOf(e, 'q')).toBe(1);
  expect(await exactOf(e)).toBe(1);
  expect(await readyOf(e, { fresh: true })).toBe(await tableReady(e));
  expect(await e.one("select answered, ready from ripresa.metric_key_now('q', 'job', 1)")).toEqual({ answered: true, ready: '20' });
  for (let i = 0; i < 60; i++) await e.enqueue('q', 'job', i);
  await settle(e.client);
  // The writer's delta holds the mark: past K, exact-now says it can't answer; the default read can.
  expect(await exactOf(e, 'q')).toBe(0);
  expect(await exactOf(e)).toBe(0);
  expect(await e.one("select answered, ready from ripresa.metric_key_now('q', 'job', 1)")).toEqual({ answered: false, ready: null });
  expect(await readyOf(e)).toBe(80);
  const capped = await buffers(e, ['fresh', 'key']);
  await w.query('commit');
  await settle(e.client);
  expect(await exactOf(e, 'q')).toBe(1);
  expect(await readyOf(e, { fresh: true })).toBe(81);
  expect(await readyOf(e)).toBe(81);
  expect(await e.one("select answered, ready from ripresa.metric_key_now('q', 'job', 1)")).toEqual({ answered: true, ready: '81' });
  // Declining read its bounded range at most: no more than the answering read after the commit.
  flat(await buffers(e, ['fresh', 'key']), capped, { fresh: 80, key: 80 }, 'declining');
});

test(`B3 and R2-B2, a pinned horizon: a READ COMMITTED reader's buffers stay flat while another session's snapshot pins ${HEAVY ? '100,000' : '300'} generations`, { timeout: HEAVY ? 3_600_000 : 280_000 }, async ({ db }) => {
  const e = await Engine.open(db);
  const pin = await Engine.open(db);
  for (let i = 0; i < 10; i++) await e.enqueue('q', 'job', i);
  await settle(e.client);
  const reads: Read[] = ['all', 'one', 'fresh', 'key', 'demand'];
  const before = await buffers(e, reads);
  await pin.query('begin isolation level repeatable read');
  await pin.query('select count(*) from ripresa.metric_key_cut');
  const gens = HEAVY ? 100_000 : 300;
  const g0 = (await published(e.client)).gen;
  while ((await published(e.client)).gen < g0 + gens) {
    await e.enqueue('q', 'job', 'more');
    await settle(e.client);
  }
  await e.query('vacuum ripresa.metric_published, ripresa.metric_key_cut, ripresa.metric_queue_cut, ripresa.metric_pending, ripresa.metric_deltas');
  const after = await buffers(e, reads);
  console.log(`pinned: before ${JSON.stringify(before)}, after ${JSON.stringify(after)}`);
  flat(before, after, { all: 3, one: 3, fresh: 4, key: 3, demand: 3 }, 'pinned');
  expect(await readyOf(e)).toBe(await tableReady(e));
  expect(await readyOf(e, { fresh: true })).toBe(await tableReady(e));
  // The pinning session's own call is refused.
  const err = await pin.query(READS.one).then(() => null, (r: { code?: string }) => r);
  expect(err?.code).toBe('25000');
  await pin.query('rollback');
});

test(`R3-B1, the open run: one transaction calls tick ${HEAVY ? '10,000' : '2,000'} times with work committed between, then stays open; a reader's buffers stay flat`, { timeout: HEAVY ? 3_600_000 : 280_000 }, async ({ db }) => {
  const e = await Engine.open(db);
  const o = await Engine.open(db);
  const p = await Engine.open(db);
  for (let i = 0; i < 10; i++) await e.enqueue('q', 'job', i);
  await settle(e.client);
  const reads: Read[] = ['all', 'one', 'demand'];
  const before = await buffers(e, reads);
  const n = HEAVY ? 10_000 : 2_000;
  await o.query('begin');
  for (let i = 0; i < n; i++) {
    await p.enqueue('q', 'job', i);
    await o.tick(5);
  }
  for (let i = 0; i < n; i++) await p.enqueue('q', 'job', i);
  const after = await buffers(e, reads);
  console.log(`open run: before ${JSON.stringify(before)}, after ${JSON.stringify(after)}`);
  flat(before, after, { all: 2, one: 2, demand: 2 }, 'open run');
  // Exact-now reads only its delta range, and says it can't answer past K.
  await e.query(`set ripresa.metrics_k = '${n}'`);
  expect(await exactOf(e, 'q')).toBe(0);
  expect((await e.one<{ answered: boolean }>(READS.key)).answered).toBe(false);
  await e.query('reset ripresa.metrics_k');
  expect(await exactOf(e, 'q')).toBe(1);
  expect(await readyOf(e, { fresh: true })).toBe(await tableReady(e));
  await o.query('commit');
  await settle(e.client);
  expect(await readyOf(e)).toBe(await tableReady(e));
});

test(`S5: a one-queue read doesn't grow with the other queues' routing keys (0, 10,000${HEAVY ? ', 100,000' : ''})`, { timeout: HEAVY ? 3_600_000 : 280_000 }, async ({ db }) => {
  const e = await Engine.open(db);
  await e.query(
    `select count(*) from generate_series(0, 9) as g, lateral ripresa_v1.enqueue('q', 'k' || g, '{}', '{}') as x`,
  );
  await settle(e.client);
  const reads: Read[] = ['one', 'fresh', 'demand'];
  const keyRead = "select * from ripresa.metric_key_now('q', 'k0', 1)";
  const measure = async () => ({ ...(await buffers(e, reads)), key: await countsBuffers(e, keyRead) });
  let before = await measure();
  let have = 0;
  for (const keys of HEAVY ? [10_000, 100_000] : [10_000]) {
    await e.query(
      `select count(*) from generate_series($1::int, $2::int - 1) as g,
         lateral ripresa_v1.enqueue('o' || (g % 10), 'k' || g, '{}', '{}') as x`,
      [have, keys],
    );
    have = keys;
    await e.query('analyze ripresa.metric_key_cut, ripresa.metric_key_dir, ripresa.metric_queue_cut, ripresa.tasks');
    await settle(e.client, 100_000);
    const after = await measure();
    console.log(`S5 ${keys}: before ${JSON.stringify(before)}, after ${JSON.stringify(after)}`);
    // One per probe and index level, no more: the queue's directory, its 10 keys' ready heads and
    // (the default read) their cut rows, and its own rows; never a scan of the other queues' keys.
    flat(before, after, { one: 23, fresh: 14, demand: 23, key: 3 }, `${keys} other keys`);
    before = after;
  }
  for (const sql of [READS.one, READS.fresh, READS.demand, keyRead]) {
    expect({ sql, problems: await plan(e, sql) }).toEqual({ sql, problems: [] });
  }
  expect(await readyOf(e, { queue: 'q' })).toBe(10);
});

test("the scrape's tick lag, maintenance_lag(100), reads the same buffers with 750 running tasks as with 150, and the scrape's call reads nothing per running task (E05)", async ({ db }) => {
  const e = await Engine.open(db);
  const run = async (n: number) => {
    await e.query(`select count(*) from generate_series(1, $1::int) as g, lateral ripresa_v1.enqueue('q', 'job', jsonb_build_object('g', g), '{}') as x`, [n]);
    expect(await e.claim('q', { limit: n, leaseMs: 3_600_000 })).toHaveLength(n);
    await settle(e.client);
  };
  const call = async (sql: string) => {
    await callBuffers(e.client, sql); // warm the plans
    return callBuffers(e.client, sql);
  };
  const LAG = 'select * from ripresa_v1.maintenance_lag(100)';
  await run(150);
  const few = { lag: await call(LAG), scrape: await call(READS.all) };
  await run(600);
  await e.query('vacuum ripresa.tasks');
  const many = { lag: await call(LAG), scrape: await call(READS.all) };
  // The tick lag reads 101 running tasks and their leases, at most about 5 buffers each with the
  // heads, however many run (their heap pages lie further apart among 750 tasks than among 150, so
  // the count moves within that bound: 227 and 314 on PG17). Before the bound the scrape's call read
  // every running task and its lease (361 and 2,430 buffers on PG17).
  expect({ few, many, lagBounded: many.lag <= 600 && few.lag <= 600, scrapeBounded: many.scrape - few.scrape <= 200 }).toEqual({
    few, many, lagBounded: true, scrapeBounded: true,
  });
  // The probe still answers, capped, and the CLI's default still reads to 2,500 tasks.
  expect(await e.query("select capped from ripresa_v1.maintenance_lag(100) where job = 'running'")).toEqual([{ capped: true }]);
  expect(await e.query("select job from ripresa_v1.maintenance_lag() where job = 'running'")).toEqual([]);
  expect((await sqlError(e.query('select * from ripresa_v1.maintenance_lag(0)')))?.code).toBe('22023');
});
