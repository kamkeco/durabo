// Ownership: when a parent finishes or is cancelled, the cascade (a tick job) cancels its open
// descendants one level per batch, never by recursion, so a 10,000-level chain goes through.

import { expect, test } from '../../fixtures/index.ts';
import { Engine, T0 } from '../engine/helpers.ts';
import { receive, spawn } from './helpers.ts';

const DEPTH = 10_000;
const NODE_CAPS = [{ task: 'node', version: 1 }];

/**
 * A chain of DEPTH tasks, each the child of the one before, built in one statement as spawn and
 * wait_tasks leave them: every task with a child is waiting on it, and the leaf waits for a message
 * nobody sends. The root is waiting too, or ready when rootReady. Returns the ids by level.
 */
async function chain(e: Engine, rootReady: boolean): Promise<string[]> {
  await e.putQueue('q', {});
  await e.query('create table public.chain as select g as level, ripresa.uuidv7() as id from generate_series(0, $1 - 1) as g', [DEPTH]);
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
    [DEPTH, rootReady, T0],
  );
  await e.query(
    `insert into ripresa.waits (task_id, seq, kind, name, epoch, topic, children, mode, created_at)
     select c.id, 0, 'wait', 'child', 1, null, array[k.id], 'all', $2::timestamptz
     from public.chain as c join public.chain as k on k.level = c.level + 1
     where not (c.level = 0 and $1)
     union all
     select c.id, 0, 'receive', 'never', 1, 'never', null, null, $2::timestamptz from public.chain as c where c.level = $3 - 1`,
    [rootReady, T0, DEPTH],
  );
  await e.query('analyze ripresa.tasks');
  return (await e.query<{ id: string }>('select id from public.chain order by level')).map((r) => r.id);
}

/** Ticks until the cascade has nothing left; checks each pass stayed bounded. Returns the passes. */
async function cascadeToTheEnd(e: Engine): Promise<number> {
  let passes = 0;
  for (;;) {
    const t = await e.tick(500);
    const job = t.report.cascade as { more: boolean; subxacts: number; batches: number; errors: number };
    expect(job).toMatchObject({ errors: 0, quarantined: 0 });
    // A scope per statement, within the tick's one budget of 48 for every job.
    const used = Object.values(t.report).reduce((n, r) => n + (typeof r === 'object' && r !== null ? Number(r.subxacts ?? 0) : 0), 0);
    expect(used).toBeLessThanOrEqual(48);
    passes++;
    if (!job.more) return passes;
    expect(passes).toBeLessThan(2_000);
  }
}

async function states(e: Engine): Promise<Record<string, number>> {
  const rows = await e.query<{ state: string; n: number }>(
    'select t.state, count(*)::int as n from public.chain as c join ripresa_test.tasks as t on t.id = c.id group by 1',
  );
  return Object.fromEntries(rows.map((r) => [r.state, r.n]));
}

test.describe('the cancellation cascade', () => {
  test('cancelling the root of a 10,000-level chain cancels every level, iteratively', { timeout: 300_000 }, async ({ db, invariants }) => {
    invariants.optOut('builds its chain with direct inserts, without the attempts behind its waits', ['I2r', 'I5']);
    const e = await Engine.open(db);
    const ids = await chain(e, false);
    const root = ids[0] as string;
    expect(await e.cancel(root)).toBe('cancelled');
    const passes = await cascadeToTheEnd(e);
    expect(await states(e)).toEqual({ cancelled: DEPTH });
    // Each level's wait resolved as cancelled; no wait is left behind.
    const cps = await e.one<{ n: number }>(
      "select count(*)::int as n from ripresa_test.checkpoints where value = '{\"outcome\": \"cancelled\"}'",
    );
    expect(cps.n).toBe(DEPTH);
    expect(await e.query('select task_id from ripresa.waits')).toEqual([]);
    const reasons = await e.query<{ reason: string; n: number }>(
      "select error ->> 'reason' as reason, count(*)::int as n from ripresa_test.tasks where id <> $1 group by 1",
      [root],
    );
    expect(reasons).toEqual([{ reason: 'parent_finished', n: DEPTH - 1 }]);
    console.log(`cascade of ${DEPTH} levels: ${passes} tick passes`);
  });

  test('a root that completes has its unfinished descendants cancelled', { timeout: 300_000 }, async ({ db, invariants }) => {
    invariants.optOut('builds its chain with direct inserts, without the attempts behind its waits', ['I2r', 'I5']);
    const e = await Engine.open(db);
    const ids = await chain(e, true);
    const root = await e.claimOne('q', { caps: NODE_CAPS });
    expect(root.task_id).toBe(ids[0] as string);
    expect(await e.complete(root, 'done')).toBe('ok');
    await cascadeToTheEnd(e);
    expect(await states(e)).toEqual({ succeeded: 1, cancelled: DEPTH - 1 });
  });

  test('an expired lease on the root of a 10,000-level chain is still recovered, then cascades', { timeout: 300_000 }, async ({ db, invariants }) => {
    invariants.optOut('builds its chain with direct inserts, without the attempts behind its waits', ['I2r', 'I5']);
    const e = await Engine.open(db);
    const ids = await chain(e, true);
    const root = ids[0] as string;
    // The lease runs out with attempts left: the reaper retries the root; nothing is cancelled.
    await e.claimOne('q', { caps: NODE_CAPS, leaseMs: 10_000 });
    await e.advance(10_000);
    let t = await e.tick(60_000);
    expect(t.report.running).toMatchObject({ reaped: 1 });
    expect(t.report.cascade).toMatchObject({ processed: 0 });
    expect(await states(e)).toEqual({ ready: 1, waiting: DEPTH - 1 });

    // Again with a cancel pending: the reaper ends the root cancelled, and the cascade follows.
    const again = await e.claimOne('q', { caps: NODE_CAPS, leaseMs: 10_000 });
    expect(again.task_id).toBe(root);
    expect(await e.cancel(root)).toBe('cancel_requested');
    await e.advance(10_000);
    t = await e.tick(500);
    expect(t.report.running).toMatchObject({ reaped: 1 });
    expect((await e.task(root)).state).toBe('cancelled');
    await cascadeToTheEnd(e);
    expect(await states(e)).toEqual({ cancelled: DEPTH });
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
  test.skip('until E17 B3 (retention deletes finished tasks by the row-delete cursor): retention keeps a finished parent until the cascade has passed it', async ({ db }) => {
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
    expect(await e.query('select id from ripresa_test.tasks where id = $1', [child])).toEqual([]);
    // A kept task is asked again a minute later.
    await e.advance(60_000);
    await e.tick(60_000);
    expect(await e.query('select id from ripresa_test.tasks')).toEqual([]);
  });
});
