// Every exit of `ripresa migrate` closes the session it opened for the run, and one deadline covers
// the whole lock acquisition (STATUS.md, "Every exit from a migration client cleans up" and "One
// deadline for the whole lock acquisition"; contract, "The loop"). A load that fails and a failed
// dry run leave the lock to the next session once the CLI has exited; SIGTERM and SIGINT during a
// step, a held wait or a dry run exit 143 and 130 only once the run's sessions have ended (STATUS,
// "A migration client exits only once its server session has ended"), and a session that won't end
// is named rather than said to be gone; and a holder that doesn't end when the own-login takeover
// terminates it (a backend blocked writing to a COPY program) stops the run at --lock-wait-ms,
// naming its pid, instead of pg_terminate_backend's own 5 s wait.

import { randomUUID } from 'node:crypto';

import pg from 'pg';

import { expect, test } from '../../fixtures/index.ts';
import type { TestDb } from '../../fixtures/index.ts';
import type { ManagedProcess } from '../../support/processes.ts';
import { waitUntil } from '../../support/wait.ts';
import { DEMO, FINISH, bundleFile, bundleWith, gone, releaseBundle, steps, waitingOn, withLoginRoles as migratorLogins } from '../migrations/helpers.ts';
import type { Step } from '../migrations/helpers.ts';
import { withScratch } from '../security/helpers.ts';
import { cli, finished, startCli } from './helpers.ts';

/** Another session takes the migration lock at once, then gives it back. */
async function lockIsFree(db: Pick<TestDb, 'query'>): Promise<string> {
  const status = (await db.query<{ status: string }>('select status from ripresa.migrate_lock(false)'))[0]?.status as string;
  if (status === 'acquired') await db.query('select ripresa.migrate_unlock()');
  return status;
}

const CLI_SESSIONS = "select count(*)::int as n from pg_stat_activity where datname = current_database() and application_name in ('ripresa-cli', 'ripresa-migrate', 'ripresa-stop')";

/** The CLI's sessions on this database (ripresa-cli, ripresa-migrate, and a stop's ripresa-stop). */
async function cliSessions(db: Pick<TestDb, 'query'>): Promise<number> {
  return (await db.query<{ n: number }>(CLI_SESSIONS))[0]?.n as number;
}

/** Whether backend `pid` is there. */
async function present(db: Pick<TestDb, 'query'>, pid: number): Promise<boolean> {
  return (await db.query('select 1 from pg_stat_activity where pid = $1', [pid])).length > 0;
}

/**
 * Signals the CLI and looks the moment it exits, with no poll: its exit code, its sessions, and
 * whether the migration's backend `pid` is there; then its stderr.
 */
async function signalAndLook(db: TestDb, proc: ManagedProcess, signal: NodeJS.Signals, pid: number): Promise<{ code: number | null; sessions: number; backend: boolean; ms: number; stderr: string }> {
  const t0 = performance.now();
  proc.signal(signal);
  const exit = await proc.waitForExit({ timeoutMs: 30_000 });
  const ms = performance.now() - t0;
  const sessions = await cliSessions(db);
  const backend = await present(db, pid);
  await proc.settle(5_000);
  return { code: exit.code, sessions, backend, ms, stderr: proc.output('err') };
}

const SIGNALS = [['SIGTERM', 143, 'stopped by SIGTERM'], ['SIGINT', 130, 'interrupted by SIGINT']] as const;

test('a load that fails, a failed dry run and a step that fails close the run\'s session: the next session takes the migration lock as soon as the CLI has exited', async ({ db, procs }) => {
  // A bundle edited under its checksum: migrate_load refuses it after the lock was taken (call 2) and adopt ran (call 3).
  const bundle = structuredClone(await bundleWith(db, [{ name: 'every kind', steps: DEMO }]));
  ((bundle.migrations[1] as { steps: Step[] }).steps)[0] = { ...DEMO[0], statement: 'select 1' };
  const file = bundleFile(bundle);
  // A check that finds nothing: migrate_done refuses it (55000), which stops the run in a step (exit 7).
  const check: Step = { kind: 'check', statement: 'select 1 where false', message: 'the s3 check found nothing', locks: 'AccessShareLock', lock_budget_ms: 0, timeout_ms: 10_000 };
  const failing = bundleFile(await bundleWith(db, [{ name: 'fails', steps: [check, FINISH] }]));
  try {
    for (const args of [['migrate'], ['migrate', '--dry-run'], ['migrate', '--json'], ['migrate', '--dry-run', '--json']]) {
      const run = await cli(procs, db, args, { env: { RIPRESA_BUNDLE: file.path } });
      expect({ args, code: run.code, refused: run.stderr.includes('migrate_load failed') }).toEqual({ args, code: 4, refused: true });
      // No poll: the CLI ended its sessions before it exited, and the server released the lock with them.
      expect({ args, sessions: await cliSessions(db), lock: await lockIsFree(db) }).toEqual({ args, sessions: 0, lock: 'acquired' });
    }
    expect(await db.query('select version from ripresa.migrations')).toEqual([{ version: 1 }]);
    const stopped = await cli(procs, db, ['migrate'], { env: { RIPRESA_BUNDLE: failing.path } });
    expect({ code: stopped.code, said: stopped.stderr.includes('55000: migration 2 step 1: the s3 check found nothing') }).toEqual({ code: 7, said: true });
    expect({ sessions: await cliSessions(db), lock: await lockIsFree(db) }).toEqual({ sessions: 0, lock: 'acquired' });
  } finally {
    file.cleanup();
    failing.cleanup();
  }
});

test('CLI Astra review 2, B3: SIGTERM and SIGINT during a step, a held wait and a dry run exit 143 and 130 only once the run\'s sessions have ended: at the moment the CLI exits, none is left and another session takes the migration lock at once; the next run finishes the step', { timeout: 180_000 }, async ({ db, procs }) => {
  await db.query('create table public.s3_gate (x int); insert into public.s3_gate values (1)');
  const sleeper: Step = { kind: 'tx', statement: 'select pg_sleep(600) from public.s3_gate', locks: 'AccessShareLock', lock_budget_ms: 0, timeout_ms: 900_000 };
  const file = bundleFile(await bundleWith(db, [{ name: 'sleeps', steps: [sleeper, FINISH] }]));
  const env = { RIPRESA_BUNDLE: file.path };
  const other = new pg.Client({ connectionString: db.directUrl, application_name: 'e2e-other' });
  other.on('error', () => {});
  await other.connect();
  try {
    for (const [signal, code, said] of SIGNALS) {
      // During a step: its statement is canceled, the transaction rolled back, the lock released.
      const proc = await startCli(procs, db, ['migrate'], { env });
      const pid = await waitUntil(async (abort) => (await db.query<{ pid: number }>(
        "select pid from pg_stat_activity where datname = current_database() and application_name = 'ripresa-migrate' and state = 'active' and query like 'select pg_sleep(600)%'", [], { signal: abort }))[0]?.pid,
      'the step never started', { timeoutMs: 60_000, intervalMs: 50 });
      const run = await signalAndLook(db, proc, signal, pid);
      // At 7a19862 the step's backend went on for about a second after the exit, holding the lock.
      expect({ signal, code: run.code, sessions: run.sessions, backend: run.backend, lock: await lockIsFree(db) }).toEqual({ signal, code, sessions: 0, backend: false, lock: 'acquired' });
      expect(run.stderr).toContain(`ripresa: ${said}: canceled the statement session ${pid} was running, rolled back session ${pid}'s transaction, released the migration lock (migrate_unlock); session(s) `);
      expect(run.stderr).toContain('ended (gone from pg_stat_activity), so this run holds no lock');
      expect({ signal, steps: (await steps(db, 2)).map((s) => s.done) }).toEqual({ signal, steps: [false, false] });

      // During a held wait: nothing runs; the session ends, holding nothing.
      expect((await other.query('select status from ripresa.migrate_lock()')).rows).toEqual([{ status: 'acquired' }]);
      const waiting = await startCli(procs, db, ['migrate', '--lock-wait-ms', '600000'], { env });
      await waiting.waitForLine(/waiting for the migration lock/, { timeoutMs: 60_000 });
      const waiter = (await db.query<{ pid: number }>("select pid from pg_stat_activity where datname = current_database() and application_name = 'ripresa-migrate'"))[0]?.pid as number;
      const held = await signalAndLook(db, waiting, signal, waiter);
      expect({ signal, code: held.code, sessions: held.sessions, backend: held.backend }).toEqual({ signal, code, sessions: 0, backend: false });
      expect(held.stderr).toContain(`ripresa: ${said}: session(s) `);
      expect((await other.query('select ripresa.migrate_unlock() as s')).rows).toEqual([{ s: 'released' }]);
      expect({ signal, lock: await lockIsFree(db) }).toEqual({ signal, lock: 'acquired' });

      // During a dry run: its call waits on a lock inside the run's transaction, the migration lock held.
      await other.query('begin');
      await other.query('lock table ripresa.migrations in access exclusive mode');
      const dry = await startCli(procs, db, ['migrate', '--dry-run'], { env });
      const planner = await waitingOn(db, 'ripresa-migrate', 'select ripresa.migrate_');
      const planned = await signalAndLook(db, dry, signal, planner);
      expect({ signal, code: planned.code, sessions: planned.sessions, backend: planned.backend, lock: await lockIsFree(db) }).toEqual({ signal, code, sessions: 0, backend: false, lock: 'acquired' });
      expect(planned.stderr).toContain(`ripresa: ${said}: canceled the statement session ${planner} was running, rolled back session ${planner}'s transaction, released the migration lock (migrate_unlock); session(s) `);
      await other.query('rollback');
    }
    await db.query('delete from public.s3_gate');
    const rerun = await cli(procs, db, ['migrate'], { env: { RIPRESA_BUNDLE: file.path } });
    expect({ code: rerun.code, stderr: rerun.stderr }).toEqual({ code: 0, stderr: '' });
    expect(rerun.stdout).toContain('migrated to schema version 2');
    // A run that succeeds closes its session too.
    expect({ sessions: await cliSessions(db), lock: await lockIsFree(db) }).toEqual({ sessions: 0, lock: 'acquired' });
  } finally {
    await other.query('rollback').catch(() => undefined);
    await other.end().catch(() => undefined);
    file.cleanup();
  }
});

test('CLI Astra review 2, B3: a step that ends neither on its cancel nor on pg_terminate_backend is named at SIGTERM, still there and holding the lock, never said to be gone; it ends once its program returns', { timeout: 120_000 }, async ({ db, procs }) => {
  // The step blocks writing to a COPY program that ignores SIGINT and SIGTERM (PostgreSQL signals
  // the backend's process group) and doesn't read until this file exists on the server.
  const release = `/tmp/ripresa-e2e-${randomUUID()}`;
  const stuck: Step = {
    kind: 'tx', locks: 'AccessShareLock', lock_budget_ms: 0, timeout_ms: 900_000,
    statement: `copy (select repeat('x', 1000) from generate_series(1, 2000)) to program 'trap "" INT TERM; while [ ! -e ${release} ]; do sleep 0.1; done'`,
  };
  const file = bundleFile(await bundleWith(db, [{ name: 'stuck', steps: [stuck, FINISH] }]));
  try {
    const proc = await startCli(procs, db, ['migrate'], { env: { RIPRESA_BUNDLE: file.path } });
    const pid = await waitUntil(async (abort) => (await db.query<{ pid: number }>(
      "select pid from pg_stat_activity where datname = current_database() and application_name = 'ripresa-migrate' and state = 'active' and query like 'copy %'", [], { signal: abort }))[0]?.pid,
    'the step never started', { timeoutMs: 60_000, intervalMs: 50 });
    const run = await signalAndLook(db, proc, 'SIGTERM', pid);
    // Canceled at once, terminated after 1 s, looked for until 5 s after the signal: still there,
    // as the message says, which tells what it sent and never that the statement was canceled or
    // the session ended (CLI Astra review 3, S8: at e1099db it said "ended session <pid>").
    expect({ code: run.code, backend: run.backend, lock: await lockIsFree(db) }).toEqual({ code: 143, backend: true, lock: 'held' });
    expect(run.stderr).toContain(`ripresa: stopped by SIGTERM: requested cancellation of the statement session ${pid} was running, then, with it still running 1 s later, sent pg_terminate_backend to session ${pid} (requested termination); session(s) ${pid} at `);
    expect(run.stderr).toContain('still there 5 s after the signal (pg_stat_activity): the migration lock, if this run held it, is released when that session ends');
    expect(run.stderr).not.toMatch(/\bended\b|\bcanceled the statement\b|gone from pg_stat_activity/);
    await db.query(`copy (select 1) to '${release}'`);
    await gone(db, pid);
    expect({ lock: await lockIsFree(db), sessions: await cliSessions(db) }).toEqual({ lock: 'acquired', sessions: 0 });
  } finally {
    // Whatever happened, the program returns, and the file stays until every backend blocked in
    // it is gone: a backend left blocked would hold up every DROP DATABASE on the server (its
    // ProcSignalBarrier), other runs' included.
    await db.query(`copy (select 1) to '${release}'`).catch(() => undefined);
    await waitUntil(async () => ((await db.query('select 1 from pg_stat_activity where pid <> pg_backend_pid() and query like $1', [`%${release}%`])).length === 0 ? true : undefined),
      'the blocked step never ended', { timeoutMs: 30_000, intervalMs: 50 }).catch(() => undefined);
    await db.query(`copy (select 1) to program 'rm -f ${release}'`).catch(() => undefined);
    file.cleanup();
  }
});

test('the own-login takeover stops at --lock-wait-ms when the old session doesn\'t end, naming its pid, and closes its own session', { timeout: 120_000 }, async ({ procs }) => {
  await withScratch(async (scratch) => {
    await scratch.install();
    const admin = await scratch.session();
    const migration = { version: 2, name: 'noop', steps: [FINISH] };
    const sum = (await admin.query<{ sum: string }>('select ripresa.migration_checksum($1::jsonb) as sum', [JSON.stringify(migration)])).rows[0]?.sum;
    const bundle = releaseBundle();
    bundle.migrations.push({ ...migration, checksum: sum });
    const file = bundleFile(bundle);
    // The old session blocks writing to a COPY program that ignores SIGTERM (which PostgreSQL sends
    // to the backend's process group) and doesn't read until this file exists on the server: a
    // backend blocked in a write handles pg_terminate_backend's signal only once the write returns.
    const release = `/tmp/ripresa-e2e-${randomUUID()}`;
    try {
      await migratorLogins(scratch, ['member'], async ({ member }) => {
        await admin.query(`grant "${scratch.owner}" to "${member?.name}"`);
        await admin.query(`grant pg_execute_server_program to "${member?.name}"`);
        const options = { url: member?.url as string, env: { RIPRESA_BUNDLE: file.path } };
        const stuck = new pg.Client({ connectionString: member?.url, application_name: 'e17-stuck' });
        stuck.on('error', () => {});
        await stuck.connect();
        const pid = (await stuck.query<{ pid: number }>('select pg_backend_pid() as pid')).rows[0]?.pid as number;
        const ended = async (): Promise<void> => {
          await waitUntil(async () => ((await admin.query('select 1 from pg_stat_activity where pid = $1', [pid])).rows.length === 0 ? true : undefined),
            `session ${pid} never ended`, { timeoutMs: 30_000, intervalMs: 50 });
        };
        try {
          await stuck.query("select set_config('role', $1, false)", [scratch.owner]);
          expect((await stuck.query('select status from ripresa.migrate_lock()')).rows).toEqual([{ status: 'acquired' }]);
          await stuck.query('reset role');
          const blocked = stuck.query(`copy (select repeat('x', 1000) from generate_series(1, 2000)) to program 'trap "" TERM; while [ ! -e ${release} ]; do sleep 0.1; done'`).catch((e: unknown) => e);
          await waitUntil(async () => ((await admin.query("select 1 from pg_stat_activity where pid = $1 and state = 'active' and query like 'copy %'", [pid])).rows.length > 0 ? true : undefined),
            'the old session never blocked in its COPY', { timeoutMs: 30_000, intervalMs: 50 });
          const run = await cli(procs, null, ['migrate', '--role', scratch.owner, '--takeover', '--lock-wait-ms', '1000', '--json'], options);
          expect({ code: run.code, stdout: run.stdout }).toEqual({ code: 6, stdout: '' });
          const error = (JSON.parse(run.stderr) as { error: { kind: string; message: string; fix: string; exit: number } }).error;
          expect(error.kind).toBe('held');
          expect(error.message).toMatch(new RegExp(`^session ${pid} at [^\\n]+, which holds the migration lock, didn't end within --lock-wait-ms \\(1000 ms\\)$`));
          expect(error.fix).toContain(`pg_stat_activity shows session ${pid}'s state`);
          // Its own sessions are closed; the old one is still there, holding the lock.
          expect({ cli: (await admin.query(CLI_SESSIONS)).rows[0]?.n, old: (await admin.query('select 1 from pg_stat_activity where pid = $1', [pid])).rows.length }).toEqual({ cli: 0, old: 1 });
          // Once the program returns, the old session ends (the signal was sent), and a takeover run migrates.
          await admin.query(`copy (select 1) to '${release}'`);
          expect(String(await blocked)).toMatch(/terminating connection due to administrator command|COPY program|Connection terminated/);
          await ended();
          const after = await cli(procs, null, ['migrate', '--role', scratch.owner, '--takeover'], options);
          expect({ code: after.code, stderr: after.stderr }).toEqual({ code: 0, stderr: '' });
        } finally {
          // The program returns whatever happened, so the old session can end; then the file goes.
          await admin.query(`copy (select 1) to '${release}'`).catch(() => undefined);
          await stuck.end().catch(() => {});
          await ended().catch(() => undefined);
          await admin.query(`copy (select 1) to program 'rm -f ${release}'`).catch(() => undefined);
        }
      });
    } finally {
      file.cleanup();
    }
  });
});
