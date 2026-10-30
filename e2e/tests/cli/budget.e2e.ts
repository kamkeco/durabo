// One scan budget a call (contract, "Operator reads (E19)"): every read function reads at most
// ripresa.cli_scan_rows() (10,000) index entries a call, shared by everything it lists and counts,
// plus a few (the entry that tells a count it has more, a lookup or two). The review's shapes, 20
// queues of ready and scheduled tasks beside a running set, at two backlog sizes, built through
// the engine; the entries each call returns from ripresa's indexes are counted by PostgreSQL
// (pg_stat_get_xact_tuples_returned). Where the budget stops a page, its cursor carries on, and the
// pages together list every queue and routing key once.

import type pg from 'pg';

import { expect, test } from '../../fixtures/index.ts';
import { WORKER_ID } from './helpers.ts';

const BUDGET = 10_000;
const SLACK = 50;
const QUEUES = 20;
const NAMES = Array.from({ length: QUEUES }, (_, i) => `b${i + 1}`).sort();

const CALLS = [
  'select ripresa_v1.list_queues(null, 100, 1000)',
  'select ripresa_v1.list_queues(null, 100, 10000)',
  'select ripresa_v1.ready_versions(3600000, 1000)',
  'select * from ripresa_v1.task_counts(null, 10000)',
  "select * from ripresa_v1.task_counts('b1', 10000)",
  'select ripresa_v1.list_workers(false, 3600000, null, 1000)',
  'select * from ripresa_v1.maintenance_lag()',
  "select ripresa_v1.list_tasks(null, null, 'nothing', null, 1000)",
  'select ripresa_v1.list_schedules(null, 1000)',
];

const RETURNED = `select coalesce(sum(pg_stat_get_xact_tuples_returned(c.oid)), 0)::bigint as n
                    from pg_class as c where c.relnamespace = 'ripresa'::regnamespace and c.relkind = 'i'`;

/**
 * The index entries `sql` returns from ripresa's indexes, nested statements included: the change
 * in the backend's counters across the call, in one transaction (they also hold what earlier
 * transactions read until the backend reports its statistics).
 */
async function entriesRead(s: pg.Client, sql: string): Promise<number> {
  await s.query('begin');
  try {
    const before = Number((await s.query<{ n: string }>(RETURNED)).rows[0]?.n);
    await s.query(sql);
    return Number((await s.query<{ n: string }>(RETURNED)).rows[0]?.n) - before;
  } finally {
    await s.query('rollback');
  }
}

/** Enqueues `n` tasks of `job` in `queue`, in batches the engine takes. */
async function enqueueMany(s: pg.Client, queue: string, n: number, options: Record<string, unknown> = {}): Promise<void> {
  for (let done = 0; done < n; done += 1000) {
    const items = Array.from({ length: Math.min(1000, n - done) }, () => ({ queue, task: 'job', payload: {}, options }));
    await s.query('select count(*) from ripresa_v1.enqueue_many($1::jsonb)', [JSON.stringify(items)]);
  }
}

/** Every page of a listing whose page answers { next, capped } and whose cursor goes back as $1. */
async function pages<T>(s: pg.Client, sql: string, cursor: (next: unknown) => unknown): Promise<Array<{ page: T & { next: unknown; capped: boolean }; read: number }>> {
  const out: Array<{ page: T & { next: unknown; capped: boolean }; read: number }> = [];
  let next: unknown = null;
  do {
    const arg = next === null ? null : cursor(next);
    const read = await entriesRead(s, sql.replace('$1', arg === null ? 'null' : `'${String(arg).replaceAll("'", "''")}'`));
    const { rows } = await s.query<{ page: T & { next: unknown; capped: boolean } }>(`${sql} as page`, [arg]);
    const page = rows[0]?.page as T & { next: unknown; capped: boolean };
    out.push({ page, read });
    next = page.next;
    expect(out.length).toBeLessThan(50);
  } while (next !== null);
  return out;
}

test('every read function reads at most its budget of index entries a call, at two backlog sizes', { timeout: 240_000 }, async ({ db }) => {
  const s = await db.session();
  await s.query(`select ripresa_v1.register_worker($1, '{"queues": ["busy", "b1"], "capabilities": [{"task": "job", "version": 1}]}')`, [WORKER_ID]);
  const reads: Record<string, number[]> = {};
  let perQueue = 0;
  let running = 0;
  for (const [size, busy] of [[300, 5_100], [600, 10_200]] as const) {
    for (const q of NAMES) {
      await enqueueMany(s, q, size - perQueue);
      await enqueueMany(s, q, size - perQueue, { run_at: '2031-01-01T00:00:00Z' });
    }
    perQueue = size;
    // The running set: claimed through the engine, with hour-long leases.
    await enqueueMany(s, 'busy', busy - running);
    while (running < busy) {
      const { rows } = await s.query<{ n: string }>(
        `select count(*) as n from ripresa_v1.claim($1, 'busy', '[{"task": "job", "version": 1}]', $2, 3600000)`, [WORKER_ID, Math.min(1000, busy - running)]);
      running += Number(rows[0]?.n);
      expect(Number(rows[0]?.n)).toBeGreaterThan(0);
    }
    await s.query('vacuum analyze ripresa.tasks');
    for (const sql of CALLS) (reads[sql] ??= []).push(await entriesRead(s, sql));
    const over = Object.entries(reads).filter(([, n]) => n.some((x) => x > BUDGET + SLACK));
    expect(over, `index entries read a call, at ${size} tasks a queue: ${JSON.stringify(reads, null, 1)}`).toEqual([]);

    // Paged where the budget stops a page: every queue and every routing key once, in order.
    const queuePages = await pages<{ queues: Array<{ queue: string; counts: Record<string, { count: number; capped: boolean }> }> }>(
      s, 'select ripresa_v1.list_queues($1, 100, 1000)', (next) => next);
    expect(queuePages.flatMap((p) => p.page.queues.map((q) => q.queue))).toEqual([...NAMES, 'busy'].sort());
    expect(queuePages.length).toBeGreaterThan(1);
    for (const { page, read } of queuePages) {
      expect(read, JSON.stringify(page.next)).toBeLessThanOrEqual(BUDGET + SLACK);
      expect(page.capped).toBe(page.next !== null);
      // A queue the budget would have cut short goes to the next page: every count is exact here.
      for (const q of page.queues) if (q.queue !== 'busy') expect(q.counts.ready, q.queue).toEqual({ count: size, capped: false });
    }
    const versionPages = await pages<{ versions: Array<{ queue: string; ready: number; workers: number }> }>(
      s, 'select ripresa_v1.ready_versions(3600000, 1000, $1::jsonb)', (next) => JSON.stringify(next));
    expect(versionPages.flatMap((p) => p.page.versions.map((v) => v.queue))).toEqual([...NAMES].sort());
    for (const { page, read } of versionPages) {
      expect(read).toBeLessThanOrEqual(BUDGET + SLACK);
      for (const v of page.versions) expect(v).toMatchObject({ ready: size, workers: v.queue === 'b1' ? 1 : 0 });
    }
    // Counts share the budget: all states counted, ready to what the others left.
    const counts = (await s.query<{ state: string; count: number; capped: boolean }>('select * from ripresa_v1.task_counts(null, 10000)')).rows;
    expect(Object.fromEntries(counts.map((c) => [c.state, c.count + (c.capped ? '+' : '')]))).toMatchObject({
      held: '0', quarantined: '0', waiting: '0', failed: '0', cancelled: '0', finished: '0',
    });
    const workers = (await s.query<{ page: { workers: Array<{ running: number }>; running_capped: boolean } }>(
      'select ripresa_v1.list_workers(false, 30000, null, 1000) as page')).rows[0]?.page;
    expect({ capped: workers?.running_capped, running: (workers?.workers[0]?.running ?? 0) <= BUDGET }).toEqual({ capped: busy > BUDGET, running: true });
  }
  console.log(`index entries read a call, at 300 and 600 tasks a queue: ${JSON.stringify(reads)}`);
});
