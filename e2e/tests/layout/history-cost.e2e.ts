// The history move reads what it moves (final review A3; epics/README.md, "cost follows the work";
// contract section 8, tick reads no history it doesn't move): a final transition and one batch of
// job 72 each move at most 500 rows (history_move_rows_max), and read the member in its order only
// that far plus one row, whatever the history's size. Before the fix the move ran its window over
// every row of the member: a complete fetched 1,000 and 20,000 checkpoints for the same 500 moved,
// and one batch 20,500 for 500 (the reviewer's .empryo/tmp/rv-a/history-cost.sql and
// tick-history-cost.sql). Histories built through the public API (put_checkpoint); the reads are
// pg_stat_xact_user_tables' tuple counters of the open transaction.

import { expect, test } from '../../fixtures/index.ts';
import { Engine } from '../engine/helpers.ts';
import { buckets } from './helpers.ts';

/** Tuples the open transaction has read so far, per table of the engine (index fetches and seq scans). */
const READS = `select relname, (coalesce(idx_tup_fetch, 0) + coalesce(seq_tup_read, 0))::int as n
                 from pg_stat_xact_user_tables where schemaname = 'ripresa'`;
/** One batch of job 72: its time budget is spent from the start, so it runs its first batch only. */
const ONE_BATCH = 'select ripresa.tick_history(ripresa.now(), clock_timestamp(), 40) as r';

type Reads = Map<string, number>;

async function reads(e: Engine): Promise<Reads> {
  return new Map((await e.query<{ relname: string; n: number }>(READS)).map((r) => [r.relname, r.n]));
}

/** What `body` read, per table, and in all, inside a READ COMMITTED transaction it commits. */
async function measured<T>(e: Engine, body: () => Promise<T>): Promise<{ value: T; checkpoints: number; total: number }> {
  await e.query('begin isolation level read committed');
  const before = await reads(e);
  const value = await body();
  const after = await reads(e);
  await e.query('commit');
  let total = 0;
  for (const [name, n] of after) total += n - (before.get(name) ?? 0);
  return { value, checkpoints: (after.get('checkpoints') ?? 0) - (before.get('checkpoints') ?? 0), total };
}

/** A claimed task with n checkpoints written through put_checkpoint. */
async function withHistory(e: Engine, n: number) {
  const id = await e.enqueue('q', 'job', {});
  const lease = await e.claimOne('q', { leaseMs: 3_600_000 });
  expect(lease.task_id).toBe(id);
  await e.query(
    `select count(*) from generate_series(0, $4::int - 1) as g
       cross join lateral ripresa_v1.put_checkpoint($1, $2, $3, g, 'step', 's', '{"ok": null}') as c`,
    [id, lease.epoch, lease.lease_token, n],
  );
  return { id, lease };
}

/** Ticks until task id has no history pending. */
async function drain(e: Engine, id: string): Promise<void> {
  for (let i = 0; i < 100; i++) {
    if ((await e.query('select 1 from ripresa.history_moves where task_id = $1', [id])).length === 0) return;
    await e.tick(60_000);
  }
  throw new Error(`task ${id}'s history did not drain`);
}

test('a final transition and a batch of job 72 read a bounded prefix of the history, at 1,000 and at 20,000 checkpoints (final review A3)', { timeout: 240_000 }, async ({ db }) => {
  const e = await Engine.open(db);
  await buckets(e);
  await e.putQueue('q', {});
  const counted = (await e.one<{ on: boolean }>("select current_setting('track_counts')::boolean as on")).on;
  test.skip(!counted, 'track_counts is off: the tuple counters stay at zero');
  // The session's plans warmed: a completion that leaves history pending, and its batches.
  const warm = await withHistory(e, 600);
  expect(await e.complete(warm.lease, null)).toBe('ok');
  await drain(e, warm.id);

  const sizes: Record<number, { complete: { checkpoints: number; total: number }; batch: { checkpoints: number; total: number } }> = {};
  let previous: string | null = null;
  for (const n of [1_000, 20_000]) {
    if (previous) await drain(e, previous);
    const { id, lease } = await withHistory(e, n);
    const complete = await measured(e, () => e.complete(lease, null));
    expect(complete.value).toBe('ok');
    expect(await e.one('select count(*)::int as live from ripresa.checkpoints where task_id = $1', [id])).toEqual({ live: n - 500 });
    const batch = await measured(e, async () => (await e.one<{ r: Record<string, unknown> }>(ONE_BATCH)).r);
    expect(batch.value).toMatchObject({ batches: 1, moved: 500, errors: 0, tasks_done: 0 });
    expect(await e.one('select count(*)::int as live from ripresa.checkpoints where task_id = $1', [id])).toEqual({ live: n - 1_000 });
    sizes[n] = { complete: { checkpoints: complete.checkpoints, total: complete.total }, batch: { checkpoints: batch.checkpoints, total: batch.total } };
    previous = id;
  }
  const [small, big] = [sizes[1_000]!, sizes[20_000]!];
  const seen = JSON.stringify(sizes);
  // The same reads at both sizes, within a few tuples (an index's other pages), and each bounded by
  // the 500 rows it moves: a complete reads the 500 plus the probe past them; a batch, also the
  // prelock's two reads of the first 500 (history_members_out, rule c).
  expect(Math.abs(big.complete.checkpoints - small.complete.checkpoints), seen).toBeLessThanOrEqual(5);
  expect(Math.abs(big.batch.checkpoints - small.batch.checkpoints), seen).toBeLessThanOrEqual(5);
  expect(Math.abs(big.complete.total - small.complete.total), seen).toBeLessThanOrEqual(25);
  expect(Math.abs(big.batch.total - small.batch.total), seen).toBeLessThanOrEqual(25);
  expect(big.complete.checkpoints, seen).toBeLessThanOrEqual(510);
  expect(big.batch.checkpoints, seen).toBeLessThanOrEqual(1_510);
});
