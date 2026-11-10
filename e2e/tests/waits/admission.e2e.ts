// The running and deadlines jobs admit a batch by the rows its transitions will really write
// (contract section 8, rule f; tick_prefix): a waiting task's failure deletes its wait, a child's
// final transition writes its parent and may resolve its parent's wait, recording up to 1,000
// rows. A batch stays within 500 rows, and a unit that alone writes more can't be split, so it runs
// alone in a batch of its own, within the bound the contract states for it (1,015 rows).

import { expect, test } from '../../fixtures/index.ts';
import { type Claimed, Engine } from '../engine/helpers.ts';
import { waitTasks } from './helpers.ts';
import { deltaWitness } from "../metrics/helpers.ts";

const CAPS = [
  { task: 'parent', version: 1 },
  { task: 'child', version: 1 },
  { task: 'job', version: 1 },
];
// What the current transaction has written so far, triggers included, less the metric deltas,
// which rule (f) doesn't count (contract section 8; one append a transition, E18).
const WRITTEN_SQL = `select coalesce(sum(n_tup_ins + n_tup_upd + n_tup_del), 0)::int as n
  from pg_stat_xact_user_tables where schemaname = 'ripresa' and relname <> 'metric_deltas'`;
// One call of a job whose budget is spent from the start: it runs one batch, then stops.
const ONE_BATCH = (job: string) => `select ripresa.tick_${job}(ripresa.now(), clock_timestamp(), 40) as r`;
type Job = { r: Record<string, number> };

/** Runs sql in its own transaction on e; returns its rows and how many rows the transaction wrote. */
async function measured(e: Engine, sql: string): Promise<{ r: Record<string, number>; written: number }> {
  await e.query('begin');
  // The view also counts what earlier transactions of the session wrote and the server hasn't
  // flushed yet, which nothing flushes inside a transaction: take the difference.
  const before = (await e.one<{ n: number }>(WRITTEN_SQL)).n;
  const witness = await deltaWitness(e);
  const { r } = await e.one<Job>(sql);
  const written = (await e.one<{ n: number }>(WRITTEN_SQL)).n - before;
  // The deltas rule (f) leaves out: one a transition the batch made.
  const d = await witness.check();
  expect(d.deltas, 'the metric deltas of the batch').toBe(d.transitions);
  await e.query('commit');
  return { r, written };
}

/** Spawns n children of the claimed parent from seq 0 in one statement, with `options`; their ids. */
async function spawnMany(e: Engine, p: Claimed, n: number, options: Record<string, unknown>): Promise<string[]> {
  const rows = await e.query<{ id: string }>(
    `select s.child_id as id from generate_series(0, $4 - 1) as g,
       lateral ripresa_v1.spawn($1, $2, $3, g, 'spawn-' || g, 'child', '{}', $5) as s`,
    [p.task_id, p.epoch, p.lease_token, n, JSON.stringify(options)],
  );
  return rows.map((r) => r.id);
}

const leases = (cs: Claimed[]) => [cs.map((c) => c.task_id), cs.map((c) => c.epoch), cs.map((c) => c.lease_token)];

test.describe("tick's running and deadlines jobs admit a batch by the rows it writes", () => {
  test("deadlines: 250 waiting children of a live parent past their total deadline fail in batches of at most 500 rows", async ({ db }) => {
    const e = await Engine.open(db);
    await e.enqueue('q', 'parent', {});
    const p = await e.claimOne('q', { caps: CAPS, leaseMs: 60_000 });
    await spawnMany(e, p, 250, { queue: 'kids', deadlines: { total_ms: 1_000 } });
    const kids = await e.claim('kids', { caps: CAPS, limit: 250, leaseMs: 60_000 });
    expect(kids).toHaveLength(250);
    const waiting = await e.query<{ status: string }>(
      `select r.status from unnest($1::uuid[], $2::bigint[], $3::uuid[]) as c(t, e, l),
         lateral ripresa_v1.receive(c.t, c.e, c.l, 0, 'r', 't', null) as r`,
      leases(kids),
    );
    expect(new Set(waiting.map((w) => w.status))).toEqual(new Set(['waiting']));
    await e.advance(2_000);
    // Each failure writes three rows: the child, its wait and the parent's row.
    const calls: Array<{ failed: number; written: number }> = [];
    for (let failed = 0; failed < 250 && calls.length < 5; ) {
      const { r, written } = await measured(e, ONE_BATCH('deadlines'));
      calls.push({ failed: r.failed!, written });
      failed += r.failed!;
    }
    expect(calls).toEqual([
      { failed: 166, written: 498 },
      { failed: 84, written: 252 },
    ]);
  });

  test("running: a reap that resolves its parent's wait for 600 children runs alone, within its stated bound, and the other reap in a batch of its own", async ({ db }) => {
    const e = await Engine.open(db);
    await e.enqueue('q', 'parent', {});
    const p = await e.claimOne('q', { caps: CAPS, leaseMs: 60_000 });
    // The last child's lease and total deadline both pass, so the reaper fails it (a lost lease alone
    // retries, charged to the recovery budget, revised OI-14).
    const kids = await spawnMany(e, p, 600, { queue: 'kids', max_attempts: 1, deadlines: { total_ms: 1_500 } });
    expect((await waitTasks(e, p, 600, 'all', kids)).status).toBe('waiting');
    const claimed = await e.claim('kids', { caps: CAPS, limit: 600, leaseMs: 1_000 });
    expect(claimed).toHaveLength(600);
    const [last, ...done] = claimed;
    await e.query(`select ripresa_v1.complete(c.t, c.e, c.l, '1') from unnest($1::uuid[], $2::bigint[], $3::uuid[]) as c(t, e, l)`, leases(done));
    // And an unrelated task whose lease expires too: three rows (the task, its lease, its attempt).
    await e.enqueue('other', 'job', {});
    await e.claimOne('other', { caps: CAPS, leaseMs: 1_000 });
    await e.advance(2_000);
    const calls = [await measured(e, ONE_BATCH('running')), await measured(e, ONE_BATCH('running'))];
    // The reap of the last child: its row, lease and attempt, its parent's row, then the resolution:
    // the wait, the checkpoint, the parent's row again and 600 recorded rows.
    const shown = calls.map((c) => ({ reaped: c.r.reaped, deadline_total: c.r.deadline_total, batches: c.r.batches, written: c.written }));
    expect(shown.sort((a, b) => a.written - b.written)).toEqual([
      { reaped: 1, batches: 1, written: 3 },
      { deadline_total: 1, batches: 1, written: 607 },
    ]);
    expect((await e.task(last!.task_id)).state).toBe('failed');
    expect((await e.one<{ n: number }>('select count(*)::int as n from ripresa.wait_results where task_id = $1', [p.task_id])).n).toBe(600);
  });
});
