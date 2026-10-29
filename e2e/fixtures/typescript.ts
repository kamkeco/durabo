// The `typescript` fixture: what's specific to the TypeScript SDK on top of `procs`. It makes sure the
// SDK's dependencies are installed (`npm ci` in sdk/typescript on first use), and builds the command
// (this Node, which runs the TypeScript sources directly through type stripping) and the environment
// (RIPRESA_DSN for the SDK, FX_URL for the side-effect ledger) for the scripts in
// e2e/workers/typescript. Process control, logs and cleanup are the `procs` fixture's.

import { execFileSync } from 'node:child_process';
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

/** Installs sdk/typescript's dependencies once per run, when they're missing or stale. */
function ensureDeps(): void {
      if (depsReady) return;
      // npm writes node_modules/.package-lock.json only after a complete install: a node_modules made by
      // something else (a partial or interrupted install, or one package added by hand) has no such
      // file, or lacks `pg`, and gets a clean `npm ci` instead of failing every test with a missing
      // package.
      const modules = join(SDK_DIR, 'node_modules');
      const installed = join(modules, '.package-lock.json');
      const lock = join(SDK_DIR, 'package-lock.json');
      if (
        !existsSync(installed) ||
        !existsSync(join(modules, 'pg', 'package.json')) ||
        statSync(lock).mtimeMs > statSync(installed).mtimeMs
      ) {
        execFileSync('npm', ['ci', '--no-audit', '--no-fund', '--silent'], { cwd: SDK_DIR, stdio: 'pipe' });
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
  spawn(script: string, args: readonly string[] = [], options: TypeScriptOptions & { ready?: RegExp } = {}): Promise<ManagedProcess> {
    ensureDeps();
    const name = options.name ?? script.replace(/\.ts$/, '');
    return this.#procs.spawn(name, [process.execPath, join(SCRIPTS_DIR, script), ...args], {
      cwd: SCRIPTS_DIR,
      env: this.env(options.env),
      ...(options.ready ? { ready: options.ready } : {}),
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
