// Python processes for SDK tests: workers and one-shot scripts from e2e/workers/python, run with the
// SDK's own virtualenv (sdk/python/.venv, created with `uv sync` on first use) against the test's
// database. Tests can kill (SIGKILL), pause (SIGSTOP), resume (SIGCONT) and stop (SIGTERM) them.
// Every process's output is kept in memory for assertions and written to
// $TMPDIR/ripresa-e2e/python/<database>/<name>.log, which survives the test for debugging.

import { type ChildProcess, execFileSync, spawn } from 'node:child_process';
import { appendFileSync, mkdirSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { REPO_ROOT, type TestDb } from './db.ts';

const SDK_DIR = join(REPO_ROOT, 'sdk', 'python');
const SCRIPTS_DIR = join(REPO_ROOT, 'e2e', 'workers', 'python');
const PYTHON = join(SDK_DIR, '.venv', 'bin', 'python');
const LOG_ROOT = join(tmpdir(), 'ripresa-e2e', 'python');

let venvReady = false;

/** Creates or updates sdk/python/.venv once per run. `RIPRESA_UV` overrides the uv binary. */
function ensureVenv(): void {
  if (venvReady) return;
  execFileSync(process.env.RIPRESA_UV ?? 'uv', ['sync', '--quiet', '--python', '3.13'], { cwd: SDK_DIR, stdio: 'pipe' });
  venvReady = true;
}

export interface Exit {
  readonly code: number | null;
  readonly signal: NodeJS.Signals | null;
}

export interface PythonProcess {
  readonly name: string;
  readonly pid: number;
  readonly logFile: string;
  /** Everything the process wrote to stdout and stderr so far. */
  output(): string;
  /** What it wrote to stdout so far. */
  stdout(): string;
  /** Resolves when the output matches, or rejects after `timeoutMs` (default 15 s). */
  waitForOutput(pattern: RegExp | string, timeoutMs?: number): Promise<void>;
  /** SIGKILL: no cleanup, like a crash or the OOM killer. */
  kill(): void;
  /** SIGSTOP: the process freezes mid-instruction, like a long GC pause or a stopped VM. */
  pause(): void;
  /** SIGCONT after pause(). */
  resume(): void;
  /** SIGTERM, then waits for the exit; SIGKILL after `timeoutMs` (default 15 s). */
  stop(timeoutMs?: number): Promise<Exit>;
  readonly exited: Promise<Exit>;
  running(): boolean;
}

export interface PythonRun extends Exit {
  readonly stdout: string;
  readonly stderr: string;
}

export interface PythonOptions {
  /** A name for the logs; defaults to the script name and a counter. */
  readonly name?: string;
  readonly env?: Readonly<Record<string, string>>;
}

export interface PythonProcesses {
  /** Starts `e2e/workers/python/<script>` with `args`. RIPRESA_DSN is the test database. */
  start(script: string, args?: readonly string[], options?: PythonOptions): PythonProcess;
  /** Starts worker.py and waits until it has registered and is claiming. */
  worker(args?: readonly string[], options?: PythonOptions): Promise<PythonProcess>;
  /** Runs a script to completion (default timeout 60 s) and returns its exit and output. */
  run(script: string, args?: readonly string[], options?: PythonOptions & { readonly timeoutMs?: number }): Promise<PythonRun>;
}

export function pythonProcesses(db: TestDb): PythonProcesses & { close(): Promise<void> } {
  const logDir = join(LOG_ROOT, db.name);
  const all: ProcessHandle[] = [];
  let counter = 0;

  const start = (script: string, args: readonly string[] = [], options: PythonOptions = {}): ProcessHandle => {
    ensureVenv();
    mkdirSync(logDir, { recursive: true });
    counter += 1;
    const name = options.name ?? `${script.replace(/\.py$/, '')}-${counter}`;
    const child = spawn(PYTHON, [join(SCRIPTS_DIR, script), ...args], {
      cwd: SCRIPTS_DIR,
      env: { ...process.env, RIPRESA_DSN: db.url, PYTHONUNBUFFERED: '1', ...options.env },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    const handle = new ProcessHandle(name, child, join(logDir, `${name}.log`));
    all.push(handle);
    return handle;
  };

  return {
    start,
    async worker(args = [], options = {}) {
      const handle = start('worker.py', args, { ...options, name: options.name ?? `worker-${counter + 1}` });
      await handle.waitForOutput(/ripresa\.worker: worker \S+ started/, 30_000);
      return handle;
    },
    async run(script, args = [], options = {}) {
      const handle = start(script, args, options);
      const timeoutMs = options.timeoutMs ?? 60_000;
      const timer = setTimeout(() => handle.kill(), timeoutMs);
      const exit = await handle.exited;
      clearTimeout(timer);
      return { ...exit, stdout: handle.stdout(), stderr: handle.stderrText() };
    },
    async close() {
      await Promise.all(
        all.map(async (handle) => {
          if (!handle.running()) return;
          handle.kill();
          await handle.exited;
        }),
      );
    },
  };
}

class ProcessHandle implements PythonProcess {
  readonly pid: number;
  readonly exited: Promise<Exit>;
  #out = '';
  #err = '';
  #all = '';
  #exit: Exit | null = null;
  #listeners = new Set<() => void>();

  constructor(
    readonly name: string,
    private readonly child: ChildProcess,
    readonly logFile: string,
  ) {
    if (child.pid === undefined) throw new Error(`could not start ${name}`);
    this.pid = child.pid;
    const record = (stream: 'out' | 'err') => (chunk: Buffer) => {
      const text = chunk.toString('utf8');
      if (stream === 'out') this.#out += text;
      else this.#err += text;
      this.#all += text;
      appendFileSync(this.logFile, text);
      for (const listener of this.#listeners) listener();
    };
    child.stdout?.on('data', record('out'));
    child.stderr?.on('data', record('err'));
    this.exited = new Promise((resolve) => {
      child.on('exit', (code, signal) => {
        this.#exit = { code, signal };
        appendFileSync(this.logFile, `\n[exit code=${code} signal=${signal}]\n`);
        for (const listener of this.#listeners) listener();
        resolve(this.#exit);
      });
    });
  }

  output(): string {
    return this.#all;
  }

  stdout(): string {
    return this.#out;
  }

  stderrText(): string {
    return this.#err;
  }

  running(): boolean {
    return this.#exit === null;
  }

  waitForOutput(pattern: RegExp | string, timeoutMs = 15_000): Promise<void> {
    const matches = () => (typeof pattern === 'string' ? this.#all.includes(pattern) : pattern.test(this.#all));
    return new Promise((resolve, reject) => {
      const check = () => {
        if (matches()) {
          done();
          resolve();
        } else if (this.#exit !== null) {
          done();
          reject(new Error(`${this.name} exited (${JSON.stringify(this.#exit)}) before printing ${pattern}:\n${this.#all}`));
        }
      };
      const timer = setTimeout(() => {
        done();
        reject(new Error(`${this.name} did not print ${pattern} within ${timeoutMs} ms:\n${this.#all}`));
      }, timeoutMs);
      const done = () => {
        clearTimeout(timer);
        this.#listeners.delete(check);
      };
      this.#listeners.add(check);
      check();
    });
  }

  kill(): void {
    this.signal('SIGKILL');
  }

  pause(): void {
    this.signal('SIGSTOP');
  }

  resume(): void {
    this.signal('SIGCONT');
  }

  async stop(timeoutMs = 15_000): Promise<Exit> {
    this.signal('SIGTERM');
    const timer = setTimeout(() => this.kill(), timeoutMs);
    const exit = await this.exited;
    clearTimeout(timer);
    return exit;
  }

  private signal(signal: NodeJS.Signals): void {
    if (this.#exit === null) this.child.kill(signal);
  }
}

/** The `python` fixture: Python processes against the test's database, killed at teardown. */
export async function pythonFixture({ db }: { db: TestDb }, use: (python: PythonProcesses) => Promise<void>): Promise<void> {
  const python = pythonProcesses(db);
  try {
    await use(python);
  } finally {
    await python.close();
  }
}
