// The running and deadlines jobs admit a batch by the rows its transitions will really write
// (contract section 8, rule f; tick_prefix): a waiting task's failure deletes its wait, a child's
// final transition writes its parent and may resolve its parent's wait, recording up to 1,000
// rows. A final transition also moves its task (E17, P1): the finished row's insert, the live row's
// delete and its history, two rows a row moved (history_move_writes, 070_history.sql), which the
// job reserves before it writes. A batch stays within 500 rows, and a unit that alone writes more
// can't be split, so it runs alone in a batch of its own, keeping its history pending (job 72 moves
// it), within the bound the contract states for it (1,022 rows).

import { expect, test } from '../../fixtures/index.ts';
import { type Claimed, Engine } from '../engine/helpers.ts';
import { waitTasks } from './helpers.ts';
import { deltaWitness } from "../metrics/helpers.ts";
import { buckets, history, place } from '../layout/helpers.ts';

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
  test("deadlines: 250 waiting children of a live parent past their total deadline fail in batches of at most 500 rows, each failure's move counted", async ({ db }) => {
    const e = await Engine.open(db);
    // Buckets for the fake clock, so each failure moves its task and its history there.
    await buckets(e);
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
    // Each failure writes seven rows: the child, its wait and the parent's row, and its move (E17):
    // the finished row's insert, the live row's delete, and its one attempt moved (a delete and an
    // insert). 71 of them make 497 rows; before the move was counted, 166 made 1,162.
    const calls: Array<{ failed: number; written: number }> = [];
    for (let failed = 0; failed < 250 && calls.length < 6; ) {
      const { r, written } = await measured(e, ONE_BATCH('deadlines'));
      calls.push({ failed: r.failed!, written });
      failed += r.failed!;
    }
    expect(calls).toEqual([
      { failed: 71, written: 497 },
      { failed: 71, written: 497 },
      { failed: 71, written: 497 },
      { failed: 37, written: 259 },
    ]);
    expect(await e.one("select count(*)::int as n from ripresa.finished where state = 'failed' and not history_pending")).toEqual({ n: 250 });
  });

  test('deadlines: a failure whose history would take the batch past 500 rows keeps it pending, and moves that fit are reserved before they are written', async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    // Three tasks waiting on a message past their total deadline, with 300, 100 and 200 checkpoints
    // (and one attempt each), in that deadline order.
    const ids: string[] = [];
    for (const n of [300, 100, 200]) {
      const id = await e.enqueue('h', 'job', {}, { deadlines: { total_ms: 1_000 } });
      const c = await e.claimOne('h', { caps: CAPS, leaseMs: 60_000 });
      expect(c.task_id).toBe(id);
      await e.query(
        `insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at)
         select $1, g, 'step', 's', '{"outcome": "value", "value": 1}', $2, ripresa.now() from generate_series(0, $3::int - 1) as g`,
        [id, c.epoch, n],
      );
      expect((await e.one<{ status: string }>(`select (ripresa_v1.receive($1, $2, $3, $4, 'r', 't', null)).status`, [id, c.epoch, c.lease_token, n])).status).toBe('waiting');
      ids.push(id);
    }
    const [a, b, c] = ids as [string, string, string];
    await e.advance(2_000);
    // The first, alone, would write 606 rows (its row, its wait, the finished row's insert, the live
    // row's delete and 301 rows moved): it keeps its history pending instead, one row of
    // history_moves, 5 in all. The second moves its 101 rows (206), and the third, 406 more, waits
    // for the next batch, where it moves its 201 rows alone.
    const first = await measured(e, ONE_BATCH('deadlines'));
    expect({ failed: first.r.failed, written: first.written }).toEqual({ failed: 2, written: 5 + 206 });
    const second = await measured(e, ONE_BATCH('deadlines'));
    expect({ failed: second.r.failed, written: second.written }).toEqual({ failed: 1, written: 406 });
    expect(await place(e, a)).toEqual({ place: 'bucket', state: 'failed', pending: true });
    expect(await history(e, a)).toMatchObject({ attempts: { live: 1, finished: 0 }, checkpoints: { live: 300, finished: 0 } });
    expect(await e.one('select bucket > 0 as b from ripresa.history_moves where task_id = $1', [a])).toEqual({ b: true });
    for (const [id, n] of [[b, 100], [c, 200]] as const) {
      expect(await place(e, id)).toEqual({ place: 'bucket', state: 'failed', pending: false });
      expect(await history(e, id)).toMatchObject({ attempts: { live: 0, finished: 1 }, checkpoints: { live: 0, finished: n } });
    }
  });

  test("running: a reap that resolves its parent's wait for 600 children runs alone, within its stated bound, and the other reap in a batch of its own", async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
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
    // the wait, the checkpoint, the parent's row again and 600 recorded rows; and its move (E17),
    // over the bound with its attempt (611), so it keeps that pending: the finished row's insert,
    // the live row's delete and its history_moves row. The other reap retries: it doesn't move.
    const shown = calls.map((c) => ({ reaped: c.r.reaped, deadline_total: c.r.deadline_total, batches: c.r.batches, written: c.written }));
    expect(shown.sort((a, b) => a.written - b.written)).toEqual([
      { reaped: 1, batches: 1, written: 3 },
      { deadline_total: 1, batches: 1, written: 607 + 3 },
    ]);
    expect((await e.task(last!.task_id)).state).toBe('failed');
    expect(await place(e, last!.task_id)).toEqual({ place: 'bucket', state: 'failed', pending: true });
    expect(await history(e, last!.task_id)).toMatchObject({ attempts: { live: 1, finished: 0 } });
    expect((await e.one<{ n: number }>('select count(*)::int as n from ripresa.wait_results where task_id = $1', [p.task_id])).n).toBe(600);
  });
});
