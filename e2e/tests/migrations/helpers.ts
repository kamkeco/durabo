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
export const FINISH: Step = { kind: 'tx', statement: 'select ripresa.migration_finish()', locks: 'RowExclusiveLock', lock_budget_ms: 0, timeout_ms: 60_000 };

export interface Bundle {
  format: number;
  migrations: Record<string, unknown>[];
}

export function releaseBundle(): Bundle {
  return JSON.parse(readFileSync(BUNDLE_FILE, 'utf8')) as Bundle;
}

/** The engine's checksum of a migration, as the release build computes it. */
export async function checksum(db: TestDb, migration: Readonly<Record<string, unknown>>): Promise<string> {
  return (await db.one<{ sum: string }>('select ripresa.migration_checksum($1::jsonb) as sum', [JSON.stringify(migration)])).sum;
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
  const dir = mkdtempSync(join(tmpdir(), 'ripresa-e17-'));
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
       from ripresa.migration_steps where version = $1 order by step`,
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
 * URL to the test database for each; dropped when `fn` ends, pass or fail.
 */
export async function withLoginRoles<T>(
  db: TestDb,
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

/** Whether an index exists, and whether it is valid. */
export async function indexState(db: TestDb, name: string): Promise<'valid' | 'invalid' | 'none'> {
  const rows = await db.query<{ valid: boolean }>('select i.indisvalid and i.indisready as valid from pg_index i where i.indexrelid = to_regclass($1)', [name]);
  return rows[0] === undefined ? 'none' : rows[0].valid ? 'valid' : 'invalid';
}
