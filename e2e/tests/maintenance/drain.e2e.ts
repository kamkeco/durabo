// Retention deletes every row that names a task before the task (contract section 8, Retention;
// rule f): checkpoints, attempts, messages and recorded child results, in chunks taken without
// waiting and charged to the batch's bound of 500 rows, bookkeeping included. Nothing cascades from
// the task row, so a forgotten table fails the delete loudly, and the report counts every row the
// job really deleted. purge goes through the same statement, its reads within its row budget.

import { expect, test } from '../../fixtures/index.ts';
import { type PlanNode, statementPlans } from '../claims/helpers.ts';
import { Engine, sqlError } from '../engine/helpers.ts';
import { type TickReport, send, spawn, tickWatched, waitTasks } from '../waits/helpers.ts';
import { deltaWitness } from "../metrics/helpers.ts";
import { settlePublished } from '../layout/helpers.ts';

const CAPS = [
  { task: 'parent', version: 1 },
  { task: 'child', version: 1 },
  { task: 'job', version: 1 },
];
const HISTORY = ['checkpoints', 'attempts', 'messages', 'wait_results'];
// What the current transaction has written so far, per table, triggers included, less the metric
// deltas, which rule (f) doesn't count (contract section 8; one append a transition, E18).
const WRITES_SQL = `select relname as name, n_tup_ins::int as ins, n_tup_upd::int as upd, n_tup_del::int as del
  from pg_stat_xact_user_tables where schemaname = 'ripresa' and relname <> 'metric_deltas'`;
type Writes = { name: string; ins: number; upd: number; del: number };

/** One tick in its own transaction: its report, the rows it wrote, and its deletes per table. */
async function measuredTick(e: Engine) {
  await e.query('begin');
  // The view also counts what earlier transactions of the session wrote and the server hasn't
  // flushed yet, which nothing flushes inside a transaction: take the difference.
  const before = new Map((await e.query<Writes>(WRITES_SQL)).map((w) => [w.name, w]));
  const witness = await deltaWitness(e);
  const { report } = await e.tick(60_000);
  const after = await e.query<Writes>(WRITES_SQL);
  // The deltas rule (f) leaves out: one a transition the tick made (retention's deletes of finished
  // tasks make none).
  const d = await witness.check();
  expect(d.deltas, 'the metric deltas of the tick').toBe(d.transitions);
  await e.query('commit');
  const del: Record<string, number> = {};
  let written = 0;
  for (const w of after) {
    const b = before.get(w.name) ?? { ins: 0, upd: 0, del: 0 };
    del[w.name] = w.del - b.del;
    written += w.ins - b.ins + (w.upd - b.upd) + (w.del - b.del);
  }
  const batches = Object.values(report as TickReport).reduce((n, job) => n + (typeof job === 'object' && job !== null ? Number(job.batches ?? 0) : 0), 0);
  // A finished task's row is in the finished tables (E17, L2): on this clock, the overflow table.
  return {
    report: report as TickReport,
    written,
    batches,
    history: HISTORY.reduce((n, t) => n + (del[t] ?? 0), 0),
    tasks: (del.tasks ?? 0) + (del.finished_overflow ?? 0),
  };
}

const exists = async (e: Engine, id: string) => (await e.query('select 1 from ripresa_test.tasks where id = $1', [id])).length > 0;

/** Completes the claimed leases in one statement. */
async function completeAll(e: Engine, leases: Array<{ task_id: string; epoch: string | number; lease_token: string }>) {
  await e.query(`select ripresa_v1.complete(c.t, c.e, c.l, '1') from unnest($1::uuid[], $2::bigint[], $3::uuid[]) as c(t, e, l)`, [
    leases.map((l) => l.task_id),
    leases.map((l) => l.epoch),
    leases.map((l) => l.lease_token),
  ]);
}

/**
 * Ticks until `id` is gone, at most `max` times, a minute apart (a kept task is asked again a
 * minute later): every tick writes at most 500 rows a batch, and what retention reports deleted is
 * what the tick really deleted. Returns the ticks and the totals.
 */
async function drain(e: Engine, id: string, max: number) {
  const total = { ticks: 0, history: 0, deleted: 0 };
  while ((await exists(e, id)) && total.ticks < max) {
    total.ticks++;
    const t = await measuredTick(e);
    const r = t.report.retention as { history: number; deleted: number; errors: number };
    expect({ tick: total.ticks, errors: r.errors, over: t.written > 500 * Math.max(1, t.batches) }).toEqual({ tick: total.ticks, errors: 0, over: false });
    expect({ tick: total.ticks, history: r.history, deleted: r.deleted }).toEqual({ tick: total.ticks, history: t.history, deleted: t.tasks });
    total.history += r.history;
    total.deleted += r.deleted;
    await e.advance(60_000);
  }
  expect(await exists(e, id)).toBe(false);
  return total;
}

/** Every row the plans read from the history tables. */
function historyReads(nodes: PlanNode[]): number {
  let n = 0;
  const visit = (node: PlanNode) => {
    if (HISTORY.includes(String(node['Relation Name'] ?? ''))) {
      n += Number(node['Actual Loops'] ?? 1) * (Number(node['Actual Rows'] ?? 0) + Number(node['Rows Removed by Filter'] ?? 0));
    }
    for (const child of node.Plans ?? []) visit(child);
  };
  for (const node of nodes) visit(node);
  return n;
}

test.describe('retention drains what names a task before the task, within its bound', () => {
  test('600 messages and 600 recorded child results of one task go in batches of at most 500 rows, each row reported', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { retention_ms: 0 });
    await e.putQueue('kids', { retention_ms: 0 });
    const parent = await e.enqueue('q', 'parent', {});
    const p = await e.claimOne('q', { caps: CAPS });
    const kids = (
      await e.query<{ id: string }>(
        `select s.child_id as id from generate_series(0, 599) as g,
           lateral ripresa_v1.spawn($1, $2, $3, g, 'spawn-' || g, 'child', '{}', '{"queue": "kids"}') as s`,
        [p.task_id, p.epoch, p.lease_token],
      )
    ).map((r) => r.id);
    expect((await waitTasks(e, p, 600, 'all', kids)).status).toBe('waiting');
    const claimed = await e.claim('kids', { caps: CAPS, limit: 600 });
    expect(claimed).toHaveLength(600);
    await completeAll(e, claimed);
    expect((await e.one<{ n: number }>('select count(*)::int as n from ripresa.wait_results where task_id = $1', [parent])).n).toBe(600);
    await e.query(`select ripresa_v1.send(jsonb_build_object('task_id', $1::text), 't', to_jsonb(g)) from generate_series(1, 600) as g`, [parent]);
    expect(await e.complete(await e.claimOne('q', { caps: CAPS }), null)).toBe('ok');
    const total = await drain(e, parent, 40);
    // The children's attempts, the parent's 601 checkpoints and 2 attempts, its 600 messages and 600
    // recorded results.
    expect({ history: total.history, deleted: total.deleted }).toEqual({ history: 600 + 601 + 2 + 600 + 600, deleted: 601 });
    expect(total.ticks).toBeGreaterThan(1);
  });

  test('a mailbox of 10,000 messages is drained over several ticks, each within the bound', async ({ db }) => {
    // Filled with direct inserts: 10,000 sends would each count the mailbox for its bound.
    const e = await Engine.open(db);
    await e.putQueue('q', { retention_ms: 0 });
    const id = await e.enqueue('q', 'job', {});
    await e.query(
      `insert into ripresa.messages (task_id, topic, position, payload, sent_at)
       select $1, 't', g, to_jsonb(g), ripresa.now() from generate_series(1, 10000) as g`,
      [id],
    );
    await e.query('update ripresa.tasks set mailbox_seq = 10000 where id = $1', [id]);
    expect(await e.complete(await e.claimOne('q', { caps: CAPS }), null)).toBe('ok');
    const total = await drain(e, id, 40);
    expect({ history: total.history, deleted: total.deleted }).toEqual({ history: 10_001, deleted: 1 });
    expect(total.ticks).toBeGreaterThanOrEqual(20);
  });

  test("a recorded child result another transaction holds defers its task as locked, and the tick doesn't wait", async ({ db, sessions }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', { retention_ms: 60_000 });
    await e.putQueue('kids', { retention_ms: 0 });
    const parent = await e.enqueue('q', 'parent', {});
    const p = await e.claimOne('q', { caps: CAPS });
    const child = (await spawn(e, p, 0, 'spawn', 'child', {}, { queue: 'kids' })).child_id as string;
    expect((await waitTasks(e, p, 1, 'kid', [child])).status).toBe('waiting');
    expect(await e.complete(await e.claimOne('kids', { caps: CAPS }), 1)).toBe('ok');
    expect(await e.complete(await e.claimOne('q', { caps: CAPS }), null)).toBe('ok');
    // The cascade clears the parent's flag and the child goes (E17: once the retention fence the
    // first tick publishes is settled by the next); the parent expires a minute later.
    expect((await e.tick(60_000)).report.retention).toMatchObject({ fence_published: true, deleted: 0 });
    expect((await e.tick(60_000)).report.retention).toMatchObject({ deleted: 1 });
    expect([await exists(e, child), await exists(e, parent)]).toEqual([false, true]);
    // A minute on, the fence is published again and settled in a tick whose retention job another
    // session holds off (its lock, 4, needs no xid), since a held row's xid would hold the seal's
    // barrier: then the held row's tick reaches the parent.
    await e.advance(60_000);
    expect((await e.tick(60_000)).report.retention).toMatchObject({ fence_published: true, deleted: 0 });
    await settlePublished(db, e);
    const holder = await sessions.holding('holder', 'select 1 from ripresa.wait_results where task_id = $1 for update', [parent]);
    const watched = await tickWatched(db, e);
    expect(watched.blocked).toBeNull();
    expect(watched.report!.retention).toMatchObject({ deleted: 0, locked: 1, errors: 0 });
    expect(await exists(e, parent)).toBe(true);
    expect(await e.query('select backoff_ms from ripresa.retention_deferred where task_id = $1', [parent])).toEqual([{ backoff_ms: 0 }]);
    await holder.rollback();
    await e.advance(1_000);
    expect((await e.tick(60_000)).report.retention).toMatchObject({ deleted: 1, locked: 0 });
    expect(await exists(e, parent)).toBe(false);
  });

  // E17 (L2, P1): no table names a task by a foreign key, since a final transition moves the task
  // and leaves the history its bound didn't fit behind. So a hand-written delete neither cascades
  // nor fails: it leaves the rows it didn't drain, which is why operators use purge.
  test("a delete of a task that names rows it didn't drain doesn't cascade", async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {});
    expect((await send(e, id, 't', 1)).status).toBe('queued');
    await e.query('delete from ripresa.tasks where id = $1', [id]);
    expect(await exists(e, id)).toBe(false);
    expect(await e.query('select topic from ripresa.messages where task_id = $1', [id])).toEqual([{ topic: 't' }]);
  });

  test('purge reads at most its 10,000 rows of history across 1,000 ids, and deletes a mailbox through retention', async ({ db }) => {
    const e = await Engine.open(db);
    await e.query(`select ripresa_v1.enqueue('q', 'job', '{}', '{}') from generate_series(1, 1000)`);
    await completeAll(e, await e.claim('q', { caps: CAPS, limit: 1000 }));
    const ids = (await e.query<{ id: string }>("select id from ripresa_test.tasks where queue = 'q' order by id")).map((r) => r.id);
    expect(ids).toHaveLength(1000);
    // In id order: one attempt and 10,001 checkpoints, past the budget, then 999 of one attempt.
    await e.query(
      `insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at)
       select $1, g, 'step', 's', '{"ok": 1}', 1, ripresa.now() from generate_series(0, 10000) as g`,
      [ids[0]],
    );
    const s = await db.session();
    const plans = await statementPlans(s, `select * from ripresa_v1.purge(array[${ids.map((i) => `'${i}'`).join(',')}]::uuid[], 'budget')`);
    expect(historyReads(plans.map((pl) => pl.plan))).toBeLessThanOrEqual(10_000);
    const statuses = await e.query<{ status: string; n: number }>(
      "select status, count(*)::int as n from ripresa_v1.purge($1::uuid[], 'budget') group by status",
      [ids],
    );
    expect(statuses).toEqual([{ status: 'scheduled', n: 1000 }]);

    // A mailbox goes with its task, through retention's statement.
    const boxed = await e.enqueue('m', 'job', {});
    await e.query(`select ripresa_v1.send(jsonb_build_object('task_id', $1::text), 't', to_jsonb(g)) from generate_series(1, 30) as g`, [boxed]);
    expect(await e.complete(await e.claimOne('m', { caps: CAPS }), null)).toBe('ok');
    expect(await e.query("select * from ripresa_v1.purge(array[$1::uuid], 'mailbox')", [boxed])).toEqual([{ task_id: boxed, status: 'purged' }]);
    expect(await e.query('select 1 from ripresa.messages where task_id = $1', [boxed])).toEqual([]);
  });
});
