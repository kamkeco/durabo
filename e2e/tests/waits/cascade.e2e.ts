// Ownership: when a parent finishes or is cancelled, the cascade (a tick job) cancels its open
// descendants one level per batch, never by recursion, so a 10,000-level chain goes through. With
// RIPRESA_E2E_HEAVY=1 the chain tests run again at 100,000 levels (E05, Done-when 2): cancelling the
// root, completing it, and reaping its lease, each pass within tick's one budget, with the time and
// the passes printed.

import { expect, test } from '../../fixtures/index.ts';
import { Engine, T0 } from '../engine/helpers.ts';
import { receive, spawn } from './helpers.ts';

const DEPTH = 10_000;
const LONG = 100_000;
const HEAVY = process.env.RIPRESA_E2E_HEAVY === '1';
const NODE_CAPS = [{ task: 'node', version: 1 }];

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
 * Ticks until the cascade has nothing left; checks each pass stayed bounded (and that the passes
 * stay under a fifth of the depth: a level per batch, many batches a pass). Returns the passes, the
 * time they took and the slowest one.
 */
async function cascadeToTheEnd(e: Engine, depth = DEPTH): Promise<{ passes: number; ms: number; slowest: number }> {
  let passes = 0;
  let slowest = 0;
  const began = Date.now();
  for (;;) {
    const at = Date.now();
    const t = await e.tick(500);
    slowest = Math.max(slowest, Date.now() - at);
    const job = t.report.cascade as { more: boolean; subxacts: number; batches: number; errors: number };
    expect(job).toMatchObject({ errors: 0, quarantined: 0 });
    // A scope per statement, within the tick's one budget of 48 for every job.
    const used = Object.values(t.report).reduce((n, r) => n + (typeof r === 'object' && r !== null ? Number(r.subxacts ?? 0) : 0), 0);
    expect(used).toBeLessThanOrEqual(48);
    passes++;
    if (!job.more) return { passes, ms: Date.now() - began, slowest };
    expect(passes).toBeLessThan(depth / 5);
  }
}

function summary(what: string, depth: number, run: { passes: number; ms: number; slowest: number }): string {
  return `${what}, ${depth.toLocaleString('en')} levels: ${run.passes} tick passes in ${(run.ms / 1000).toFixed(1)} s, the slowest ${run.slowest} ms`;
}

async function states(e: Engine): Promise<Record<string, number>> {
  const rows = await e.query<{ state: string; n: number }>(
    'select t.state, count(*)::int as n from public.chain as c join ripresa.tasks as t on t.id = c.id group by 1',
  );
  return Object.fromEntries(rows.map((r) => [r.state, r.n]));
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
  const cps = await e.one<{ n: number }>(
    "select count(*)::int as n from ripresa.checkpoints where value = '{\"outcome\": \"cancelled\"}'",
  );
  expect(cps.n).toBe(depth);
  expect(await e.query('select task_id from ripresa.waits')).toEqual([]);
  const reasons = await e.query<{ reason: string; n: number }>(
    "select error ->> 'reason' as reason, count(*)::int as n from ripresa.tasks where id <> $1 group by 1",
    [root],
  );
  expect(reasons).toEqual([{ reason: 'parent_finished', n: depth - 1 }]);
  console.log(summary('cancelling the root', depth, run));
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
    "select error ->> 'reason' as reason, count(*)::int as n from ripresa.tasks where id <> $1 group by 1",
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
    await cancelRoot(await Engine.open(db), DEPTH);
  });

  test('a root that completes has its unfinished descendants cancelled', SHORT_RUN, async ({ db, invariants }) => {
    invariants.optOut(OPT_OUT, ['I2r', 'I5']);
    await completeRoot(await Engine.open(db), DEPTH);
  });

  test('an expired lease on the root of a 10,000-level chain is still recovered, then cascades', SHORT_RUN, async ({ db, invariants }) => {
    invariants.optOut(OPT_OUT, ['I2r', 'I5']);
    await reapRoot(await Engine.open(db), DEPTH);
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
    expect(await e.query('select id from ripresa.tasks where id = $1', [child])).toEqual([]);
    // A kept task is asked again a minute later.
    await e.advance(60_000);
    await e.tick(60_000);
    expect(await e.query('select id from ripresa.tasks')).toEqual([]);
  });
});
