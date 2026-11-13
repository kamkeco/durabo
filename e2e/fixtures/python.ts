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
// RIPRESA_PYTHON runs the scripts on another CPython version: CI's e2e matrix runs tests/sdk-python
// on each version the SDK lists (sdk/python/pyproject.toml's classifiers).
const DEFAULT_PYTHON = process.env.RIPRESA_PYTHON || '3.13';
const SDK_VENV_PYTHON = '3.13'; // the version of the SDK's own virtualenv, sdk/python/.venv

const interpreters = new Map<string, string>();

/**
 * The interpreter of the SDK's virtualenv for a Python version, created or updated with `uv sync`
 * once per run: sdk/python/.venv for 3.13, e2e/.e2e/python-<version> for any other (uv downloads
 * the Python if it must). `RIPRESA_UV` overrides the uv binary.
 */
function interpreter(version = DEFAULT_PYTHON): string {
  const known = interpreters.get(version);
  if (known !== undefined) return known;
  const venv = version === SDK_VENV_PYTHON ? join(SDK_DIR, '.venv') : join(REPO_ROOT, 'e2e', '.e2e', `python-${version}`);
  execFileSync(process.env.RIPRESA_UV ?? 'uv', ['sync', '--quiet', '--python', version], {
    cwd: SDK_DIR,
    stdio: 'pipe',
    env: { ...process.env, UV_PROJECT_ENVIRONMENT: venv },
  });
  const python = join(venv, 'bin', 'python');
  interpreters.set(version, python);
  return python;
}

export interface PythonOptions {
  /** The process name in `procs` and in the logs. */
  readonly name?: string;
  readonly env?: Readonly<Record<string, string | undefined>>;
  /** The Python version, `3.13` by default (or `RIPRESA_PYTHON`); `3.11` is the oldest the SDK supports. */
  readonly python?: string;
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
  spawn(script: string, args: readonly string[] = [], options: PythonOptions & { ready?: RegExp; stdin?: boolean } = {}): Promise<ManagedProcess> {
    const python = interpreter(options.python);
    const name = options.name ?? script.replace(/\.py$/, '');
    return this.#procs.spawn(name, [python, join(SCRIPTS_DIR, script), ...args], {
      cwd: SCRIPTS_DIR,
      env: this.env(options.env),
      ...(options.ready ? { ready: options.ready } : {}),
      ...(options.stdin === true ? { stdin: true } : {}),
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
