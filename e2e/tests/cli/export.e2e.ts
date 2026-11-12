// `ripresa export` (CLI slice 9; E11; contract "Changing workflow code (E11)", export_page; design
// docs/design/versioning.md, section 2.4): export format 1, each task's lines under one snapshot.
// A task read across two calls (33 values of 1 MiB) is held at its continuation by an advisory lock a
// wrapper of export_page takes there, so a test acts between the pages: a patch inserted, the run
// replaced by continue_as_new, the task deleted as retention would, the backend terminated. The CLI's
// REPEATABLE READ READ ONLY transaction writes the history as of its snapshot with an end line, a
// client continuing at READ COMMITTED or in another transaction is refused, a terminated backend makes
// the CLI export the task again from its first line, and a task that can't be continued three times is
// left out (exit 7).

import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import type pg from 'pg';

import { expect, test } from '../../fixtures/index.ts';
import type { ManagedProcess, TestDb } from '../../fixtures/index.ts';
import { cli, enqueue, finished, json, startCli, WORKER_ID } from './helpers.ts';

const HOLD = 77011;

type Line = Record<string, unknown> & { type: string; task_id?: string };

/** The SQLSTATE a statement failed with; undefined when it didn't fail. */
async function sqlstate(run: Promise<unknown>): Promise<string | undefined> {
  try {
    await run;
    return undefined;
  } catch (err) {
    return (err as { code?: string }).code;
  }
}

function readLines(file: string): Line[] {
  return readFileSync(file, 'utf8').split('\n').filter((l) => l !== '').map((l) => JSON.parse(l) as Line);
}

function of(lines: Line[], id: string): Line[] {
  return lines.filter((l) => l.task_id === id);
}

/** A running task whose history doesn't fit one call: 33 step values of about 1 MiB (versioning.md 2.9, row 3). */
async function bigTask(db: TestDb, queue = 'q'): Promise<{ id: string; epoch: string; token: string }> {
  const [id] = await enqueue(db, queue, 'big', 1);
  const [lease] = await db.query<{ task_id: string; epoch: string; lease_token: string }>('select task_id, epoch, lease_token from ripresa_v1.claim($1, $2, $3::jsonb, 1, 600000)', [
    WORKER_ID, queue, JSON.stringify([{ task: 'big', version: 1 }]),
  ]);
  expect(lease?.task_id).toBe(id);
  // Each value 1,048,010 bytes as jsonb text, within the profile's 1 MiB; 33 of them, about 34.6 MB, more
  // than one call's 32 MiB.
  await db.query(`select ripresa_v1.put_checkpoint($1, $2, $3, s, 'step', 'v' || s, jsonb_build_object('ok', repeat('x', 1048000))) from generate_series(0, 32) as s`, [
    id, lease?.epoch, lease?.lease_token,
  ]);
  return { id: id as string, epoch: lease?.epoch as string, token: lease?.lease_token as string };
}

/** export_page wrapped: a continuation (a cursor inside a task) first waits for HOLD, or raises 25000 with `refuse`. */
async function holdContinuations(db: TestDb, refuse = false): Promise<void> {
  await db.query('alter function ripresa_v1.export_page(jsonb, jsonb, integer) rename to export_page_e2e');
  await db.query(`create function ripresa_v1.export_page(p_filter jsonb, p_after jsonb default null, p_limit int default 100)
    returns setof jsonb language plpgsql as $$
    begin
      if p_after is not null and p_after -> 'task' <> 'null'::jsonb then
        ${refuse ? "raise exception 'export continues a task only in the transaction that began it' using errcode = 'invalid_transaction_state';" : `perform pg_advisory_lock_shared(${HOLD}); perform pg_advisory_unlock_shared(${HOLD});`}
      end if;
      return query select * from ripresa_v1.export_page_e2e(p_filter, p_after, p_limit);
    end $$`);
}

/** The CLI's backend, once it waits for HOLD at its continuation. */
async function heldBackend(db: TestDb): Promise<number> {
  let pid: number | undefined;
  await expect.poll(async () => {
    const rows = await db.query<{ pid: number }>(
      "select pid from pg_stat_activity where datname = current_database() and wait_event_type = 'Lock' and wait_event = 'advisory'");
    pid = rows[0]?.pid;
    return pid !== undefined;
  }, { timeout: 60_000 }).toBe(true);
  return pid as number;
}

async function withHold<T>(db: TestDb, fn: (holder: pg.Client) => Promise<T>): Promise<T> {
  const holder = await db.session();
  try {
    await holder.query('select pg_advisory_lock($1)', [HOLD]);
    return await fn(holder);
  } finally {
    await holder.end();
  }
}

test.describe('cli: export (E11)', () => {
  let dir: string;
  test.beforeEach(() => {
    dir = mkdtempSync(join(tmpdir(), 'ripresa-export-'));
  });
  test.afterEach(() => {
    rmSync(dir, { recursive: true, force: true });
  });

  test('format 1: the header, each task\'s lines together ending with its end line, and the filters', { timeout: 120_000 }, async ({ db, procs }) => {
    const [a, b] = await enqueue(db, 'q', 'job', 2);
    const [other] = await enqueue(db, 'q', 'job', 1, { handler_version: 2 });
    const [lease] = await db.query<{ task_id: string; epoch: string; lease_token: string }>('select task_id, epoch, lease_token from ripresa_v1.claim($1, $2, $3::jsonb, 1, 600000)', [
      WORKER_ID, 'q', JSON.stringify([{ task: 'job', version: 1 }]),
    ]);
    await db.query(`select ripresa_v1.put_checkpoint($1, $2, $3, 0, 'step', 'one', '{"ok": 1}')`, [lease?.task_id, lease?.epoch, lease?.lease_token]);
    await db.query(`select ripresa_v1.complete($1, $2, $3, '{"done": true}')`, [lease?.task_id, lease?.epoch, lease?.lease_token]);
    const finishedId = lease?.task_id as string;

    const file = join(dir, 'all.jsonl');
    const run = await cli(procs, db, ['export', '--queue', 'q', '--all', '--out', file]);
    expect(run.code, run.stderr).toBe(0);
    expect(run.stderr).toContain('the file holds production data');
    expect(run.stderr).toMatch(/export: 3 task\(s\), \d+ lines, [\d,]+ bytes to /);
    expect(run.stderr).toContain('isn\'t one point in time');
    const lines = readLines(file);
    expect(lines[0]).toMatchObject({ type: 'export', format: 1, protocol: 1, snapshot: 'task', filter: { queue: 'q', which: 'all' } });
    expect(lines[0]?.exported_at).toMatch(/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z$/);
    expect(lines.filter((l) => l.type === 'task').map((l) => l.task_id).sort()).toEqual([a, b, other].sort());
    const done = of(lines, finishedId);
    expect(done.map((l) => l.type)).toEqual(['task', 'attempt', 'checkpoint', 'end']);
    expect(done.at(-1)).toMatchObject({ attempts: 1, checkpoints: 1, wait_results: 0 });
    expect(done[0]).toMatchObject({ state: 'succeeded', result: { done: true } });
    expect(lines.some((l) => l.type === 'page')).toBe(false);

    // Live only (the default), a version, ids, no results, a limit.
    const live = join(dir, 'live.jsonl');
    expect((await cli(procs, db, ['export', '--queue', 'q', '--task', 'job', '--out', live])).code).toBe(0);
    expect(readLines(live).filter((l) => l.type === 'task').map((l) => l.task_id).sort()).toEqual([a, b, other].filter((x) => x !== finishedId).sort());
    const v2 = join(dir, 'v2.jsonl');
    expect((await cli(procs, db, ['export', '--queue', 'q', '--version', '2', '--all', '--out', v2])).code).toBe(0);
    expect(readLines(v2).filter((l) => l.type === 'task').map((l) => l.task_id)).toEqual([other]);
    const ids = join(dir, 'ids.txt');
    writeFileSync(ids, `${finishedId}\n`);
    const one = join(dir, 'one.jsonl');
    expect((await cli(procs, db, ['export', '--ids', ids, '--all', '--no-results', '--out', one])).code).toBe(0);
    expect(of(readLines(one), finishedId)[0]).toMatchObject({ result: null });
    const limited = join(dir, 'limited.jsonl');
    const lim = await cli(procs, db, ['export', '--queue', 'q', '--all', '--limit', '1', '--out', limited, '--json']);
    expect(json(lim)).toMatchObject({ tasks: 1, limit_reached: true, incomplete: 0 });
    expect((await cli(procs, db, ['export', '--live', '--all'])).code).toBe(2);
    expect((await cli(procs, db, ['export', '--snapshot', 'some'])).code).toBe(2);
  });

  for (const between of ['a patch', 'continue_as_new', 'retention'] as const) {
    test(`a task read across two calls: ${between} between its pages, and the CLI writes the history as of its snapshot with an end line`, { timeout: 180_000 }, async ({ db, procs }) => {
      const big = await bigTask(db);
      await holdContinuations(db);
      const file = join(dir, 'big.jsonl');
      let cliRun: ManagedProcess | undefined;
      await withHold(db, async (holder) => {
        cliRun = await startCli(procs, db, ['export', '--queue', 'q', '--task', 'big', '--out', file]);
        await heldBackend(db);
        if (between === 'a patch') {
          await db.query(`select * from ripresa_v1.patched($1, $2, $3, 33, 'late-patch')`, [big.id, big.epoch, big.token]);
        } else if (between === 'continue_as_new') {
          await db.query(`select * from ripresa_v1.continue_as_new($1, $2, $3, '{"n": 2}'::jsonb, '{}'::jsonb)`, [big.id, big.epoch, big.token]);
        } else {
          // The task finishes and is deleted, as retention (or purge) deletes a finished task.
          await db.query(`select ripresa_v1.complete($1, $2, $3, '{}'::jsonb)`, [big.id, big.epoch, big.token]);
          const purged = await db.one<{ status: string }>(`select status from ripresa_v1.purge(array[$1::uuid], 'e2e')`, [big.id]);
          expect(purged.status).toBe('purged');
          expect(await db.query('select 1 from ripresa_test.tasks where id = $1', [big.id])).toEqual([]);
        }
        await holder.query('select pg_advisory_unlock($1)', [HOLD]);
      });
      const done = await finished(cliRun as ManagedProcess, 120_000);
      expect(done.code, done.stderr).toBe(0);
      const task = of(readLines(file), big.id);
      expect(task.map((l) => l.type)).toEqual(['task', 'attempt', ...Array.from({ length: 33 }, () => 'checkpoint'), 'end']);
      expect(task.at(-1)).toMatchObject({ attempts: 1, checkpoints: 33, wait_results: 0 });
      expect(task.filter((l) => l.type === 'checkpoint').map((l) => l.seq)).toEqual(Array.from({ length: 33 }, (_, i) => i));
      expect(task[0]).toMatchObject({ state: 'running', run: 1 });
    });
  }

  test('a client continuing a task at READ COMMITTED, or in another transaction, is refused and gets no end line', { timeout: 120_000 }, async ({ db }) => {
    const big = await bigTask(db);
    const filter = JSON.stringify({ task_ids: [big.id] });
    const page = async (s: pg.Client, after: unknown): Promise<{ lines: Line[]; next: { task: unknown; txn: string | null } | null }> => {
      const rows = (await s.query<{ line: Line }>('select line from ripresa_v1.export_page($1::jsonb, $2::jsonb, 100) as line', [filter, after === null ? null : JSON.stringify(after)])).rows.map((r) => r.line);
      return { lines: rows.filter((l) => l.type !== 'page'), next: (rows.find((l) => l.type === 'page')?.next ?? null) as { task: unknown; txn: string | null } | null };
    };
    const s = await db.session();
    try {
      const first = await page(s, null); // READ COMMITTED: no token
      expect(first.next?.task).not.toBeNull();
      expect(first.next?.txn).toBeNull();
      expect(first.lines.some((l) => l.type === 'end')).toBe(false);
      expect(await sqlstate(page(s, first.next))).toBe('25000');
      // REPEATABLE READ READ ONLY: a token, which another transaction can't use.
      await s.query('begin isolation level repeatable read read only');
      const rr = await page(s, null);
      expect(rr.next?.txn).toEqual(expect.any(String));
      await s.query('commit');
      await s.query('begin isolation level repeatable read read only');
      expect(await sqlstate(page(s, rr.next))).toBe('25000');
      await s.query('rollback');
    } finally {
      await s.end();
    }
  });

  test('a terminated backend mid-task: the CLI exports the task again from its first line; one that fails three times is left out (exit 7)', { timeout: 240_000 }, async ({ db, procs }) => {
    const big = await bigTask(db);
    const [small] = await enqueue(db, 'q', 'big', 1);
    await holdContinuations(db);
    const file = join(dir, 'restart.jsonl');
    let cliRun: ManagedProcess | undefined;
    await withHold(db, async (holder) => {
      cliRun = await startCli(procs, db, ['export', '--queue', 'q', '--task', 'big', '--out', file]);
      const pid = await heldBackend(db);
      await db.query('select pg_terminate_backend($1)', [pid]);
      await holder.query('select pg_advisory_unlock($1)', [HOLD]);
    });
    const done = await finished(cliRun as ManagedProcess, 120_000);
    expect(done.code, done.stderr).toBe(0);
    expect(done.stderr).toContain(`task ${big.id}: its export failed`);
    expect(done.stderr).toContain('exporting it again from its first line (1 of 3)');
    const lines = readLines(file);
    expect(lines.filter((l) => l.type === 'task').map((l) => l.task_id).sort()).toEqual([big.id, small].sort());
    expect(of(lines, big.id).filter((l) => l.type === 'end')).toHaveLength(1);
    expect(of(lines, big.id)).toHaveLength(36);

    // Every continuation refused: three restarts, then the task is left out, named, and the rest exported.
    await db.query('drop function ripresa_v1.export_page(jsonb, jsonb, integer)');
    await db.query('alter function ripresa_v1.export_page_e2e(jsonb, jsonb, integer) rename to export_page');
    await holdContinuations(db, true);
    const out = join(dir, 'left-out.jsonl');
    const left = await cli(procs, db, ['export', '--queue', 'q', '--task', 'big', '--out', out], { timeoutMs: 120_000 });
    expect(left.code, left.stderr).toBe(7);
    expect(left.stderr).toContain(`task ${big.id}: left out after 3 restarts`);
    expect(left.stderr).toContain(`1 task(s) left out of the export: ${big.id}`);
    expect(of(readLines(out), big.id)).toEqual([]);
    expect(readLines(out).filter((l) => l.type === 'task').map((l) => l.task_id)).toEqual([small]);
  });

  test('--snapshot whole: one transaction for the whole export, said in the header', { timeout: 120_000 }, async ({ db, procs }) => {
    await bigTask(db);
    await enqueue(db, 'q', 'job', 3);
    const file = join(dir, 'whole.jsonl');
    const run = await cli(procs, db, ['export', '--all', '--snapshot', 'whole', '--out', file, '--json']);
    expect(run.code, run.stderr).toBe(0);
    expect(json(run)).toMatchObject({ tasks: 4, incomplete: 0, snapshot: 'whole', point_in_time: true });
    expect(readLines(file)[0]).toMatchObject({ snapshot: 'whole' });
    expect(readLines(file).filter((l) => l.type === 'end')).toHaveLength(4);
  });
});
