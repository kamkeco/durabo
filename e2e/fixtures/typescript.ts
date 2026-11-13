// The `typescript` fixture: what's specific to the TypeScript SDK on top of `procs`. It checks that the
// SDK's dependencies are installed (scripts/e2e.sh installs them in sdk/typescript), and builds the command
// (this Node, which runs the TypeScript sources directly through type stripping) and the environment
// (RIPRESA_DSN for the SDK, FX_URL for the side-effect ledger) for the scripts in
// e2e/workers/typescript. Process control, logs and cleanup are the `procs` fixture's.
import { existsSync, statSync } from 'node:fs';
import { join } from 'node:path';

import type { FixtureDefinitions, TestFixtures } from 'e2e';

import type { ExitStatus, ManagedProcess, Processes } from '../support/processes.ts';
import { type DbFixture, REPO_ROOT, type TestDb } from './db.ts';
import type { Ledger, LedgerFixture } from './fx.ts';
import type { ProcessFixture } from './processes.ts';

const SDK_DIR = join(REPO_ROOT, 'sdk', 'typescript');
const SCRIPTS_DIR = join(REPO_ROOT, 'e2e', 'workers', 'typescript');

let depsReady = false;

/**
 * Checks once per run that sdk/typescript's dependencies are a complete, current install. scripts/e2e.sh
 * installs them before the test workers start: workers installing them at the same time corrupt
 * node_modules. npm writes node_modules/.package-lock.json only once an install completes, so a
 * partial or interrupted install has none, or lacks `pg`.
 */
function ensureDeps(): void {
  if (depsReady) return;
  const modules = join(SDK_DIR, 'node_modules');
  const installed = join(modules, '.package-lock.json');
  if (
    !existsSync(installed) ||
    !existsSync(join(modules, 'pg', 'package.json')) ||
    statSync(join(SDK_DIR, 'package-lock.json')).mtimeMs > statSync(installed).mtimeMs
  ) {
    throw new Error(
      "sdk/typescript's dependencies are missing, incomplete or stale: run the suite with scripts/e2e.sh, which installs them before the test workers start (or run `npm ci` in sdk/typescript)",
    );
  }
  depsReady = true;
}

export interface TypeScriptOptions {
  /** The process name in `procs` and in the logs. */
  readonly name?: string;
  readonly env?: Readonly<Record<string, string | undefined>>;
}

export interface TypeScriptRun extends ExitStatus {
  readonly stdout: string;
  readonly process: ManagedProcess;
}

export class TypeScriptScripts {
  readonly #db: TestDb;
  readonly #fx: Ledger;
  readonly #procs: Processes;

  constructor(db: TestDb, fx: Ledger, procs: Processes) {
    this.#db = db;
    this.#fx = fx;
    this.#procs = procs;
  }

  /** The environment of every SDK process: the database for the SDK, the ledger for effects. */
  env(extra: Readonly<Record<string, string | undefined>> = {}): Record<string, string | undefined> {
    return { RIPRESA_DSN: this.#db.url, FX_URL: this.#fx.url, ...extra };
  }

  /** Starts `e2e/workers/typescript/<script>` with this Node as a managed process. */
  spawn(script: string, args: readonly string[] = [], options: TypeScriptOptions & { ready?: RegExp; stdin?: boolean } = {}): Promise<ManagedProcess> {
    ensureDeps();
    const name = options.name ?? script.replace(/\.ts$/, '');
    return this.#procs.spawn(name, [process.execPath, join(SCRIPTS_DIR, script), ...args], {
      cwd: SCRIPTS_DIR,
      env: this.env(options.env),
      ...(options.ready ? { ready: options.ready } : {}),
      ...(options.stdin === true ? { stdin: true } : {}),
    });
  }

  /** Starts worker.ts and resolves once it has registered and is claiming. */
  worker(args: readonly string[] = [], options: TypeScriptOptions = {}): Promise<ManagedProcess> {
    return this.spawn('worker.ts', args, { name: 'ts-worker', ...options, ready: /ripresa\.worker: worker \S+ started/ });
  }

  /** Runs a script to completion; its last stdout line is usually JSON. */
  async run(script: string, args: readonly string[] = [], options: TypeScriptOptions & { timeoutMs?: number } = {}): Promise<TypeScriptRun> {
    const proc = await this.spawn(script, args, options);
    const exit = await proc.waitForExit({ timeoutMs: options.timeoutMs ?? 60_000 });
    return { ...exit, stdout: proc.output('out'), process: proc };
  }
}

export interface TypeScriptFixture {
  /** TypeScript SDK workers and scripts, run through `procs` against the test database. */
  typescript: TypeScriptScripts;
}

export const typescriptFixture: FixtureDefinitions<TestFixtures & DbFixture & LedgerFixture & ProcessFixture, TypeScriptFixture> = {
  typescript: async ({ db, fx, procs }, use) => {
    await use(new TypeScriptScripts(db, fx, procs));
  },
};
