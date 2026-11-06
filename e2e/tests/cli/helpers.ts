// Helpers for the CLI's tests: the built CLI, run as a process through `procs` against test
// databases, and login roles mapped onto Ripresa's roles.
//
// The CLI under test is cli/dist/ripresa.cjs, run with this Node, or RIPRESA_CLI_BIN when set (CI
// points it at the single executable). The bundle is built here when it's missing or older than
// its sources (cli/src, the SDK's sources, sql/ripresa, sql/migrations), once per run: test
// workers take a lock directory, and the first builds while the others wait.

import { execFileSync } from 'node:child_process';
import { existsSync, mkdirSync, readdirSync, rmSync, statSync } from 'node:fs';
import { join } from 'node:path';

import { REPO_ROOT } from '../../fixtures/db.ts';
import type { Processes, TestDb } from '../../fixtures/index.ts';
import type { ManagedProcess } from '../../support/processes.ts';
import { quoteIdent, withRoles } from '../security/helpers.ts';

export const CLI_DIR = join(REPO_ROOT, 'cli');
const BUNDLE = join(CLI_DIR, 'dist', 'ripresa.cjs');
const LOCK = join(CLI_DIR, '.build-lock');

function newest(dir: string): number {
  let latest = 0;
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    const path = join(dir, entry.name);
    latest = Math.max(latest, entry.isDirectory() ? newest(path) : statSync(path).mtimeMs);
  }
  return latest;
}

function stale(): boolean {
  if (!existsSync(BUNDLE)) return true;
  const built = statSync(BUNDLE).mtimeMs;
  const sources = Math.max(
    newest(join(CLI_DIR, 'src')), statSync(join(CLI_DIR, 'build.mjs')).mtimeMs, statSync(join(CLI_DIR, 'package-lock.json')).mtimeMs,
    newest(join(REPO_ROOT, 'sdk', 'typescript', 'src')), newest(join(REPO_ROOT, 'sql', 'ripresa')), newest(join(REPO_ROOT, 'sql', 'migrations')),
  );
  return sources > built;
}

function build(): void {
  const modules = join(CLI_DIR, 'node_modules');
  const installed = join(modules, '.package-lock.json');
  if (!existsSync(installed) || statSync(join(CLI_DIR, 'package-lock.json')).mtimeMs > statSync(installed).mtimeMs) {
    execFileSync('npm', ['ci', '--no-audit', '--no-fund', '--silent'], { cwd: CLI_DIR, stdio: 'pipe' });
  }
  execFileSync(process.execPath, [join(CLI_DIR, 'build.mjs')], { cwd: CLI_DIR, stdio: 'pipe' });
}

let ready = false;

/** Builds the bundle if it's stale, under a lock the other test workers wait on. */
async function ensureBuilt(): Promise<void> {
  if (ready) return;
  const deadline = Date.now() + 300_000;
  for (;;) {
    try {
      mkdirSync(LOCK);
      break;
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== 'EEXIST') throw error;
      // A lock left by a crashed run is stale after five minutes.
      const held = statSync(LOCK, { throwIfNoEntry: false });
      if (held !== undefined && Date.now() - held.mtimeMs > 300_000) rmSync(LOCK, { recursive: true, force: true });
      if (Date.now() > deadline) throw new Error(`the CLI build lock ${LOCK} is still held after 5 minutes`);
      await new Promise((resolve) => setTimeout(resolve, 200));
    }
  }
  try {
    if (stale()) build();
    ready = true;
  } finally {
    rmSync(LOCK, { recursive: true, force: true });
  }
}

/** The bundle, built if stale, even when RIPRESA_CLI_BIN names the single executable: to copy it. */
export async function cliBundle(): Promise<string> {
  await ensureBuilt();
  return BUNDLE;
}

/** The command that runs the CLI. */
export async function cliCommand(): Promise<string[]> {
  const bin = process.env.RIPRESA_CLI_BIN;
  if (bin) return [bin];
  await ensureBuilt();
  return [process.execPath, BUNDLE];
}

export interface CliRun {
  readonly code: number | null;
  readonly stdout: string;
  readonly stderr: string;
}

export interface CliOptions {
  /** --url, unless env says otherwise; null passes none. */
  readonly url?: string | null;
  readonly env?: Readonly<Record<string, string | undefined>>;
  readonly timeoutMs?: number;
  /** Another bundle to run with this Node instead of the CLI under test (a mutated copy of it). */
  readonly bundle?: string;
}

/** Variables a developer's shell may set that would point the CLI elsewhere. */
const CLEAN_ENV: Record<string, undefined> = Object.fromEntries(
  ['RIPRESA_URL', 'PGHOST', 'PGHOSTADDR', 'PGPORT', 'PGDATABASE', 'PGUSER', 'PGPASSWORD', 'PGSSLMODE', 'PGSSLROOTCERT', 'PGSSLCERT', 'PGSSLKEY', 'PGOPTIONS', 'PGSERVICE', 'RIPRESA_SQL_DIR', 'RIPRESA_BUNDLE', 'RIPRESA_MIGRATE_BACKOFF_MS', 'RIPRESA_ON_BEHALF_OF'].map((k) => [k, undefined]),
);

/** Starts the CLI and returns its process, for a test that stops it or runs another beside it. */
export async function startCli(procs: Processes, db: Pick<TestDb, 'directUrl'> | null, args: readonly string[], options: CliOptions = {}): Promise<ManagedProcess> {
  const url = options.url === undefined ? db?.directUrl : options.url;
  const command = [...(options.bundle === undefined ? await cliCommand() : [process.execPath, options.bundle]), ...args, ...(url ? ['--url', url] : [])];
  return procs.spawn(`ripresa-${args[0] ?? 'cli'}`, command, { env: { ...CLEAN_ENV, ...options.env } });
}

/** A process the CLI ran, waited for: its exit code and output. */
export async function finished(proc: ManagedProcess, timeoutMs = 60_000): Promise<CliRun> {
  const exit = await proc.waitForExit({ timeoutMs });
  await proc.settle(5_000);
  return { code: exit.code, stdout: proc.output('out'), stderr: proc.output('err') };
}

/** Runs the CLI to completion and returns its exit code and output. */
export async function cli(procs: Processes, db: Pick<TestDb, 'directUrl'> | null, args: readonly string[], options: CliOptions = {}): Promise<CliRun> {
  return finished(await startCli(procs, db, args, options), options.timeoutMs ?? 60_000);
}

/** The JSON document a --json run printed on stdout. */
export function json<T = Record<string, unknown>>(run: CliRun): T {
  try {
    return JSON.parse(run.stdout) as T;
  } catch {
    throw new Error(`stdout is not JSON (exit ${run.code}):\n${run.stdout}\nstderr:\n${run.stderr}`);
  }
}

/** A stack trace's marks: "    at f (file:1:2)", "Error: ...\n    at", node:internal frames. */
export function stackTraceIn(text: string): string | null {
  const m = /^\s+at .+[:(]\d+|node:internal|^\w*Error: .*\n\s+at /m.exec(text);
  return m === null ? null : m[0];
}

/**
 * Login roles named `<database>_<suffix>` with password `secret`, mapped onto Ripresa roles by
 * configure_grants, and URLs for them; dropped afterwards, pass or fail.
 */
export async function withLoginRoles<T>(
  db: TestDb,
  mapping: Record<string, readonly ('producer' | 'worker' | 'observer' | 'administrator')[]>,
  fn: (urls: Record<string, string>, roles: Record<string, string>) => Promise<T>,
): Promise<T> {
  return withRoles(db, Object.keys(mapping), async (roles) => {
    const grants: Record<string, string[]> = {};
    const urls: Record<string, string> = {};
    for (const [suffix, ripresaRoles] of Object.entries(mapping)) {
      const role = roles[suffix] as string;
      await db.query(`alter role ${quoteIdent(role)} login password 'secret'`);
      for (const r of ripresaRoles) (grants[r] ??= []).push(role);
      const url = new URL(db.directUrl);
      url.username = role;
      url.password = 'secret';
      urls[suffix] = url.toString();
    }
    await db.query('select * from ripresa_v1.configure_grants($1)', [JSON.stringify(grants)]);
    return fn(urls, roles);
  });
}

export const WORKER_ID = '00000000-0000-4000-8000-0000000000e1';

/** Enqueues `n` tasks of `task` in `queue`; returns their ids in order. */
export async function enqueue(db: TestDb, queue: string, task: string, n: number, options: Record<string, unknown> = {}): Promise<string[]> {
  const rows = await db.query<{ task_id: string }>(
    `select (ripresa_v1.enqueue($1, $2, '{}'::jsonb, $3::jsonb)).task_id from generate_series(1, $4::int)`,
    [queue, task, JSON.stringify(options), n],
  );
  return rows.map((r) => r.task_id);
}

/** Claims up to `limit` tasks of `task`@`version` in `queue` as WORKER_ID. */
export async function claim(db: TestDb, queue: string, task: string, limit = 1, version = 1): Promise<Array<{ task_id: string; epoch: string; lease_token: string }>> {
  return db.query('select task_id, epoch, lease_token from ripresa_v1.claim($1, $2, $3::jsonb, $4, 30000)', [
    WORKER_ID, queue, JSON.stringify([{ task, version }]), limit,
  ]);
}
