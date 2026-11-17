// Every history row the value profile accepts moves (final review A1). A final transition moves at
// most 1 MiB (history_move_bytes) and leaves a row bigger than what is left of that pending; job 72
// moves pending history in batches of 8 MiB (history_job_steps times history_move_bytes), so the
// largest row a member can hold moves in a batch on its own: a wait result's, a child's result of
// 1 MiB as JSON text plus the 64 KiB error an earlier attempt left (500_waits.sql's stored_size, kept
// by a successful completion: 300_leases.sql). Every other member's rows are 1 MiB at most
// (checkpoints, messages, log entries) or 64 KiB (attempts, stream chunks), and heads count 0.
// Before the fix the job moved 1 MiB a step and stopped at a step that moved nothing, so such a row
// never moved: the task stayed pending, its bucket pinned past expiry, and no error was reported
// (the reviewer's .empryo/tmp/rv-a/oversize.sql and oversize-expiry.sql). A row bigger than a whole
// batch (none the profile accepts: here written into the live table by hand) is reported as the
// task's error and deferred (rule d), and the job goes on with the other tasks.

import { expect, test } from '../../fixtures/index.ts';
import { Engine } from '../engine/helpers.ts';
import { spawn, waitTasks } from '../waits/helpers.ts';
import { buckets, history, place, running } from './helpers.ts';

type Report = Record<string, Record<string, unknown>>;

async function tick(e: Engine): Promise<Report> {
  return (await e.one<{ report: Report }>('select report from ripresa_v1.tick(null, 5000)')).report;
}

test.describe('job 72 moves every row the value profile accepts (final review A1)', () => {
  test('a child that failed once, then returned the largest result: its wait result moves, the pin clears, and the bucket retires past expiry', { timeout: 120_000 }, async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('big', { retention_ms: 604_800_000, default_lease_ms: 3_600_000 });
    const parent = await e.enqueue('big', 'parent', {});
    const p = await e.claimOne('big', { caps: [{ task: 'parent', version: 1 }], leaseMs: 3_600_000 });
    const child = (await spawn(e, p, 0, 'spawn', 'child', {}, { retry: { kind: 'fixed', delay_ms: 0 }, max_attempts: 2 })).child_id as string;
    let c = await e.claimOne('big', { caps: [{ task: 'child', version: 1 }], leaseMs: 3_600_000 });
    expect((await e.fail(c, { type: 'retry', message: 'a previous error' }, true)).status).toBe('retry_scheduled');
    c = await e.claimOne('big', { caps: [{ task: 'child', version: 1 }], leaseMs: 3_600_000 });
    // The largest result the profile accepts: 1 MiB as JSON text.
    expect(await e.one("select ripresa_v1.complete($1, $2, $3, to_jsonb(repeat('x', 1048574))) as s", [c.task_id, c.epoch, c.lease_token]))
      .toEqual({ s: 'ok' });
    expect((await waitTasks(e, p, 1, 'join', [child])).status).toBe('resolved');
    expect(await e.complete(p, {})).toBe('ok');
    const row = await e.one<{ size: number }>('select stored_size as size from ripresa.wait_results where task_id = $1', [parent]);
    expect(row.size).toBe(1_048_576 + 48);
    // The final transition's 1 MiB leaves it pending.
    expect(await place(e, parent)).toEqual({ place: 'bucket', state: 'succeeded', pending: true });

    const report = await tick(e);
    expect(report.history).toMatchObject({ errors: 0, tasks_done: 1 });
    expect(await place(e, parent)).toEqual({ place: 'bucket', state: 'succeeded', pending: false });
    expect(await history(e, parent)).toMatchObject({ wait_results: { live: 0, finished: 1 }, attempts: { live: 0, finished: 1 } });
    expect(await e.query('select 1 from ripresa.history_moves where task_id = $1', [parent])).toEqual([]);
    const { bucket, hi } = await e.one<{ bucket: string; hi: Date }>(
      'select f.bucket::text as bucket, b.hi from ripresa.finished as f join ripresa.history_buckets as b on b.id = f.bucket where f.id = $1',
      [parent],
    );
    expect(await e.one('select ripresa.history_bucket_pinned($1) as pinned', [bucket])).toEqual({ pinned: false });

    // Past the bucket's end, which is past both tasks' expiry, the bucket retires.
    await e.setNow(hi);
    let state = '';
    for (let i = 0; i < 20; i++) {
      await tick(e);
      state = (await e.one<{ state: string }>('select state from ripresa.history_buckets where id = $1', [bucket])).state;
      if (['retiring', 'emptied', 'detached'].includes(state)) break;
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
    expect(state).toMatch(/^(retiring|emptied|detached)$/);
  });

  test('a row bigger than a whole batch is reported as its task\'s error and deferred, and the job moves the next task', { timeout: 120_000 }, async ({ db, invariants }) => {
    invariants.optOut('writes a 9 MiB checkpoint, outside the value profile, straight into its row: the fault the job must report', ['I8']);
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', {});
    // A fault the profile never lets in: a 9 MiB checkpoint, written into the live table by hand.
    const bad = await running(e, 0);
    await e.query(`insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at)
                   values ($1, 0, 'step', 's', jsonb_build_object('outcome', 'value', 'value', repeat('x', 9 * 1024 * 1024)), $2, ripresa.now())`,
      [bad.id, bad.lease.epoch]);
    expect(await e.complete(bad.lease, null)).toBe('ok');
    const good = await running(e, 600);
    expect(await e.complete(good.lease, null)).toBe('ok');
    expect(bad.id < good.id).toBe(true);
    expect(await place(e, bad.id)).toMatchObject({ pending: true });

    const report = await tick(e);
    expect(report.history).toMatchObject({ errors: 1, deferred: 1, moved: 101, tasks_done: 1 });
    expect(await place(e, good.id)).toMatchObject({ pending: false });
    expect(await place(e, bad.id)).toMatchObject({ pending: true });
    expect(await e.query(`select job, sqlstate from ripresa.maintenance_errors where task_id = $1`, [bad.id]))
      .toEqual([{ job: 'history', sqlstate: '54000' }]);
    const message = (await e.one<{ message: string }>('select message from ripresa.maintenance_errors where task_id = $1', [bad.id])).message;
    expect(message).toContain('ripresa.checkpoints');
    expect(await e.query('select 1 from ripresa.tick_deferrals where job = 72 and task_id = $1', [bad.id])).toHaveLength(1);
  });
});
