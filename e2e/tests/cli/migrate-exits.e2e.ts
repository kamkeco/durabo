// Every exit of `ripresa migrate` closes the session it opened for the run, and one deadline covers
// the whole lock acquisition (STATUS.md, "Every exit from a migration client cleans up" and "One
// deadline for the whole lock acquisition"; contract, "The loop"). A load that fails and a failed
// dry run leave the lock to the next session once the CLI has exited; SIGTERM and SIGINT during a
// step close the session first and exit 143 and 130; and a holder that doesn't end when the
// own-login takeover terminates it (a backend blocked writing to a COPY program) stops the run at
// --lock-wait-ms, naming its pid, instead of pg_terminate_backend's own 5 s wait.

import { randomUUID } from 'node:crypto';

import pg from 'pg';

import { expect, test } from '../../fixtures/index.ts';
import type { TestDb } from '../../fixtures/index.ts';
import { waitUntil } from '../../support/wait.ts';
import { DEMO, FINISH, bundleFile, bundleWith, gone, releaseBundle, steps, withLoginRoles as migratorLogins } from '../migrations/helpers.ts';
import type { Step } from '../migrations/helpers.ts';
import { withScratch } from '../security/helpers.ts';
import { cli, finished, startCli } from './helpers.ts';

/** Another session takes the migration lock at once, then gives it back. */
async function lockIsFree(db: Pick<TestDb, 'query'>): Promise<string> {
  const status = (await db.query<{ status: string }>('select status from ripresa.migrate_lock(false)'))[0]?.status as string;
  if (status === 'acquired') await db.query('select ripresa.migrate_unlock()');
  return status;
}

const CLI_SESSIONS = "select count(*)::int as n from pg_stat_activity where datname = current_database() and application_name in ('ripresa-cli', 'ripresa-migrate')";

/** The CLI's sessions on this database (ripresa-cli, ripresa-migrate). */
async function cliSessions(db: Pick<TestDb, 'query'>): Promise<number> {
  return (await db.query<{ n: number }>(CLI_SESSIONS))[0]?.n as number;
}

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

test('SIGTERM and SIGINT during a step close the run\'s session first and exit 143 and 130; the step rolls back, the lock is free, and the next run finishes it', { timeout: 120_000 }, async ({ db, procs }) => {
  await db.query('create table public.s3_gate (x int); insert into public.s3_gate values (1)');
  const sleeper: Step = { kind: 'tx', statement: 'select pg_sleep(600) from public.s3_gate', locks: 'AccessShareLock', lock_budget_ms: 0, timeout_ms: 900_000 };
  const file = bundleFile(await bundleWith(db, [{ name: 'sleeps', steps: [sleeper, FINISH] }]));
  try {
    for (const [signal, code, said] of [['SIGTERM', 143, 'stopped by SIGTERM'], ['SIGINT', 130, 'interrupted by SIGINT']] as const) {
      const proc = await startCli(procs, db, ['migrate'], { env: { RIPRESA_BUNDLE: file.path } });
      const pid = await waitUntil(async (abort) => (await db.query<{ pid: number }>(
        "select pid from pg_stat_activity where datname = current_database() and application_name = 'ripresa-migrate' and state = 'active' and query like 'select pg_sleep(600)%'", [], { signal: abort }))[0]?.pid,
      'the step never started', { timeoutMs: 60_000, intervalMs: 50 });
      proc.signal(signal);
      const run = await finished(proc);
      // At 1887f27 SIGTERM killed the process (no exit code) without closing anything.
      expect({ signal, code: run.code }).toEqual({ signal, code });
      expect(run.stderr).toContain(`ripresa: ${said}: the command's database sessions were closed first`);
      // The server ends the statement of a closed session (client_connection_check_interval) and releases its locks.
      await gone(db, pid);
      expect({ signal, lock: await lockIsFree(db), steps: (await steps(db, 2)).map((s) => s.done) }).toEqual({ signal, lock: 'acquired', steps: [false, false] });
    }
    await db.query('delete from public.s3_gate');
    const rerun = await cli(procs, db, ['migrate'], { env: { RIPRESA_BUNDLE: file.path } });
    expect({ code: rerun.code, stderr: rerun.stderr }).toEqual({ code: 0, stderr: '' });
    expect(rerun.stdout).toContain('migrated to schema version 2');
    // A run that succeeds closes its session too.
    expect({ sessions: await cliSessions(db), lock: await lockIsFree(db) }).toEqual({ sessions: 0, lock: 'acquired' });
  } finally {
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
