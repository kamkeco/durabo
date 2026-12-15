// Helpers for the migration tests (E17): bundles made of the release bundle's base and the
// migrations a test needs, checksummed by the engine as a release build would; the reference
// client, in process or as a process a test can kill; and probes of a migration's progress.
// Contract: docs/design/core-contract.md, "Upgrades and history (E17)".

import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import pg from 'pg';

import { ADMIN_URL, REPO_ROOT } from '../../fixtures/db.ts';
import type { TestDb } from '../../fixtures/index.ts';
import { SCRIPTS_DIR } from '../../support/paths.ts';
import { waitUntil } from '../../support/wait.ts';
import { quoteIdent, withRoles } from '../security/helpers.ts';

/** The release bundle every SDK and the CLI ship: today, the base every install records. */
export const BUNDLE_FILE = join(REPO_ROOT, 'sql', 'migrations', 'bundle.json');
/** The reference client as a process: `node migrate.ts <bundle file>`, DATABASE_URL the owner's. */
export const MIGRATE_SCRIPT = join(SCRIPTS_DIR, 'migrate.ts');

export type Step = Readonly<Record<string, unknown>>;

/** The last step of every migration. */
export const FINISH: Step = { kind: 'tx', statement: 'select durabo.migration_finish()', locks: 'RowExclusiveLock', lock_budget_ms: 0, timeout_ms: 60_000 };

/** A report's 42501 for a step that wrote these cluster-wide catalogs (migration_cluster_check, 973). */
export const clusterRefusal = (catalogs: string): string =>
  "migration: a migration step changed the cluster's roles, role settings, tablespaces, parameter privileges or databases, which belong to " +
  `the operator, so nothing of the step commits (it wrote ${catalogs})`;

/** What migrate_begin's and a report's 55000 say about track_counts, which the cluster check reads. */
export const TRACK_COUNTS =
  "the cluster's roles, role settings, tablespaces, parameter privileges or databases, which it reads from the transaction's counts of rows written";

/**
 * The prototype's demo migration (research/e17/migrate/demo_bundle.json), an expand step of each
 * kind: a column (tx, under a 300 ms lock budget), its index built concurrently (nontx, cleaned up
 * by dropping it), a backfill in batches of 500, a check that it reached every task, a new public
 * function placed in the role map with protocol_range() raised to (1, 2), and the end.
 */
export const DEMO: readonly Step[] = [
  {
    kind: 'tx',
    statement: 'alter table durabo.tasks add column e17_bucket int',
    verify: { column: ['durabo.tasks', 'e17_bucket'] },
    locks: 'AccessExclusiveLock',
    lock_budget_ms: 300,
    timeout_ms: 5_000,
    estimate: { fixed_ms: 5 },
  },
  {
    kind: 'nontx',
    // Include NULLs so each batch can find the next 500 unfilled rows in index order.
    statement: 'create index concurrently e17_tasks_bucket on durabo.tasks (e17_bucket, id)',
    verify: { index_valid: 'durabo.e17_tasks_bucket' },
    cleanup: 'drop index concurrently if exists durabo.e17_tasks_bucket',
    cleanup_effect: 'undoes',
    locks: 'ShareUpdateExclusiveLock',
    lock_budget_ms: 0,
    timeout_ms: 600_000,
    estimate: { rows_of: 'durabo.tasks', us_per_row: 3, fixed_ms: 50 },
  },
  {
    kind: 'batch',
    statement:
      'update durabo.tasks as t set e17_bucket = 0 where t.id = any (array(select t2.id from durabo.tasks as t2 where t2.e17_bucket is null order by t2.e17_bucket, t2.id limit 500 for update skip locked))',
    locks: 'RowExclusiveLock',
    lock_budget_ms: 0,
    timeout_ms: 10_000,
    estimate: { rows_of: 'durabo.tasks', us_per_row: 20 },
  },
  {
    kind: 'check',
    statement: 'select 1 where not exists (select 1 from durabo.tasks where e17_bucket is null)',
    message: 'the backfill left tasks without a bucket',
    locks: 'AccessShareLock',
    lock_budget_ms: 0,
    timeout_ms: 10_000,
  },
  {
    kind: 'tx',
    statement:
      "create function durabo_v1.e17_ping() returns text language sql stable security definer set search_path = pg_catalog, durabo, pg_temp as $$ select 'pong' $$; " +
      "insert into durabo.role_functions (role, signature) values ('producer', 'e17_ping()'), ('worker', 'e17_ping()'); " +
      'create or replace function durabo_v1.protocol_range() returns table (min int, max int) language sql stable security definer set search_path = pg_catalog, durabo, pg_temp as $$ select 1, 2 $$',
    verify: { function: 'durabo_v1.e17_ping()' },
    locks: 'RowExclusiveLock',
    lock_budget_ms: 0,
    timeout_ms: 5_000,
    estimate: { fixed_ms: 5 },
  },
  FINISH,
];

export interface Bundle {
  format: number;
  migrations: Record<string, unknown>[];
}

export function releaseBundle(): Bundle {
  return JSON.parse(readFileSync(BUNDLE_FILE, 'utf8')) as Bundle;
}

/** The engine's checksum of a migration, as the release build computes it. */
export async function checksum(db: TestDb, migration: Readonly<Record<string, unknown>>): Promise<string> {
  return (await db.one<{ sum: string }>('select durabo.migration_checksum($1::jsonb) as sum', [JSON.stringify(migration)])).sum;
}

/** The release bundle followed by `migrations`, numbered after it and checksummed. */
export async function bundleWith(db: TestDb, migrations: readonly { name: string; steps: readonly Step[] }[]): Promise<Bundle> {
  const bundle = releaseBundle();
  let version = Number(bundle.migrations.at(-1)?.version);
  for (const m of migrations) {
    version += 1;
    const migration = { version, name: m.name, steps: m.steps };
    bundle.migrations.push({ ...migration, checksum: await checksum(db, migration) });
  }
  return bundle;
}

/** A bundle as a file, for the client as a process; removed with the directory by `cleanup`. */
export function bundleFile(bundle: Bundle | string): { path: string; cleanup: () => void } {
  const dir = mkdtempSync(join(tmpdir(), 'durabo-e17-'));
  const path = join(dir, 'bundle.json');
  writeFileSync(path, typeof bundle === 'string' ? bundle : JSON.stringify(bundle, null, 1));
  return { path, cleanup: () => rmSync(dir, { recursive: true, force: true }) };
}

export interface StepState {
  step: number;
  started: boolean;
  done: boolean;
  attempts: number;
  cleanups: number;
}

/** Each step of migration `version`: started, done, its attempts and its cleanups run to their end. */
export async function steps(db: TestDb, version: number): Promise<StepState[]> {
  return db.query<StepState>(
    `select step, started_at is not null as started, done_at is not null as done, attempts, cleanups
       from durabo.migration_steps where version = $1 order by step`,
    [version],
  );
}

/** The pid of the backend named `application` once its statement starting with `prefix` waits on a lock. */
export async function waitingOn(db: TestDb, application: string, prefix: string, timeoutMs = 60_000): Promise<number> {
  return waitUntil(
    async (signal) =>
      (
        await db.query<{ pid: number }>(
          `select pid from pg_stat_activity
            where datname = current_database() and application_name = $1 and wait_event_type = 'Lock' and query ilike $2`,
          [application, `${prefix}%`],
          { signal },
        )
      )[0]?.pid,
    `no backend named ${application} waiting in ${prefix}`,
    { timeoutMs, intervalMs: 50 },
  );
}

/** Waits until backend `pid` is gone. */
export async function gone(db: TestDb, pid: number, timeoutMs = 30_000): Promise<void> {
  await waitUntil(
    async (signal) => ((await db.query('select 1 from pg_stat_activity where pid = $1', [pid], { signal })).length === 0 ? true : undefined),
    `backend ${pid} is still there`,
    { timeoutMs, intervalMs: 50 },
  );
}

/**
 * Login roles named `<database>_<suffix>` (security/helpers.ts's withRoles, made LOGIN), with a
 * URL to the database (a test's, or a scratch one) for each; dropped when `fn` ends, pass or fail.
 */
export async function withLoginRoles<T>(
  db: { readonly name: string; readonly directUrl: string },
  suffixes: readonly string[],
  fn: (roles: Record<string, { name: string; url: string }>) => Promise<T>,
): Promise<T> {
  return withRoles(db, suffixes, async (names) => {
    const admin = new pg.Client({ connectionString: ADMIN_URL });
    admin.on('error', () => {});
    await admin.connect();
    const roles: Record<string, { name: string; url: string }> = {};
    try {
      for (const [suffix, name] of Object.entries(names)) {
        await admin.query(`alter role ${quoteIdent(name)} login password 'e17'`);
        const url = new URL(db.directUrl);
        url.username = name;
        url.password = 'e17';
        roles[suffix] = { name, url: url.toString() };
      }
    } finally {
      await admin.end().catch(() => {});
    }
    return fn(roles);
  });
}

/**
 * Keeps `session`'s backend alive for about `seconds` once its termination is requested: a COPY TO
 * PROGRAM whose program never reads and ignores SIGTERM, which pg_terminate_backend sends to the
 * backend's whole process group (a program that died of it would close the pipe, and the session
 * would end at once). The backend blocks writing to the pipe, the write restarted after the signal,
 * until the program exits. The session's role needs pg_execute_server_program. Returns once the
 * program has set its trap, which it says with a marker file that `admin`, a superuser, looks for
 * (pg_stat_file): a signal sent before that would end the session at once, a race a busy machine
 * loses. `copying` settles once the COPY ends.
 */
export async function lingering(session: pg.Client, admin: pg.Client, seconds: number): Promise<{ copying: Promise<unknown> }> {
  const marker = `/tmp/durabo-e17-lingers-${process.pid}-${Date.now()}-${Math.floor(Math.random() * 1e9)}`;
  const copying = session
    .query(`copy (select repeat('x', 1000) from generate_series(1, 2000)) to program 'trap "" TERM; : > ${marker}; sleep ${seconds}; rm -f ${marker}'`)
    .catch(() => undefined);
  await waitUntil(
    async () => ((await admin.query<{ ready: boolean }>('select (pg_stat_file($1, true)).size is not null as ready', [marker])).rows[0]?.ready ? true : undefined),
    `the program of the session's COPY never set its trap (${marker})`,
    { timeoutMs: 30_000, intervalMs: 20 },
  );
  return { copying };
}

/** Whether an index exists, and whether it is valid. */
export async function indexState(db: TestDb, name: string): Promise<'valid' | 'invalid' | 'none'> {
  const rows = await db.query<{ valid: boolean }>('select i.indisvalid and i.indisready as valid from pg_index i where i.indexrelid = to_regclass($1)', [name]);
  return rows[0] === undefined ? 'none' : rows[0].valid ? 'valid' : 'invalid';
}
