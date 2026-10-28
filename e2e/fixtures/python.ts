// The `python` fixture: what's specific to the Python SDK on top of `procs`. It builds the command
// (the SDK's own virtualenv, sdk/python/.venv, made with `uv sync` on first use) and the environment
// (RIPRESA_DSN for the SDK, FX_URL for the side-effect ledger) for the scripts in
// e2e/workers/python. Process control, logs and cleanup are the `procs` fixture's.

import { execFileSync } from 'node:child_process';
import { join } from 'node:path';

import type { FixtureDefinitions, TestFixtures } from 'e2e';

import type { ExitStatus, ManagedProcess, Processes } from '../support/processes.ts';
import { type DbFixture, REPO_ROOT, type TestDb } from './db.ts';
import type { Ledger, LedgerFixture } from './fx.ts';
import type { ProcessFixture } from './processes.ts';

const SDK_DIR = join(REPO_ROOT, 'sdk', 'python');
const SCRIPTS_DIR = join(REPO_ROOT, 'e2e', 'workers', 'python');
const PYTHON = join(SDK_DIR, '.venv', 'bin', 'python');

let venvReady = false;

/** Creates or updates sdk/python/.venv once per run. `RIPRESA_UV` overrides the uv binary. */
function ensureVenv(): void {
  if (venvReady) return;
  execFileSync(process.env.RIPRESA_UV ?? 'uv', ['sync', '--quiet', '--python', '3.13'], { cwd: SDK_DIR, stdio: 'pipe' });
  venvReady = true;
}

export interface PythonOptions {
  /** The process name in `procs` and in the logs. */
  readonly name?: string;
  readonly env?: Readonly<Record<string, string | undefined>>;
}

export interface PythonRun extends ExitStatus {
  readonly stdout: string;
  readonly process: ManagedProcess;
}

export class PythonScripts {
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

  /** Starts `e2e/workers/python/<script>` as a managed process. */
  spawn(script: string, args: readonly string[] = [], options: PythonOptions & { ready?: RegExp } = {}): Promise<ManagedProcess> {
    ensureVenv();
    const name = options.name ?? script.replace(/\.py$/, '');
    return this.#procs.spawn(name, [PYTHON, join(SCRIPTS_DIR, script), ...args], {
      cwd: SCRIPTS_DIR,
      env: this.env(options.env),
      ...(options.ready ? { ready: options.ready } : {}),
    });
  }

  /** Starts worker.py and resolves once it has registered and is claiming. */
  worker(args: readonly string[] = [], options: PythonOptions = {}): Promise<ManagedProcess> {
    return this.spawn('worker.py', args, { name: 'worker', ...options, ready: /ripresa\.worker: worker \S+ started/ });
  }

  /** Runs a script to completion; its last stdout line is usually JSON. */
  async run(script: string, args: readonly string[] = [], options: PythonOptions & { timeoutMs?: number } = {}): Promise<PythonRun> {
    const proc = await this.spawn(script, args, options);
    const exit = await proc.waitForExit({ timeoutMs: options.timeoutMs ?? 60_000 });
    return { ...exit, stdout: proc.output('out'), process: proc };
  }
}

export interface PythonFixture {
  /** Python SDK workers and scripts, run through `procs` against the test database. */
  python: PythonScripts;
}

export const pythonFixture: FixtureDefinitions<TestFixtures & DbFixture & LedgerFixture & ProcessFixture, PythonFixture> = {
  python: async ({ db, fx, procs }, use) => {
    await use(new PythonScripts(db, fx, procs));
  },
};
