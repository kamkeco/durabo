// Process control for scenarios: launch any command, keep its output, wait for a line, and kill,
// terminate, pause or resume it, always as a whole process group.
//
// Every process starts in its own process group (`detached`), so a signal reaches what it
// spawned too: `uv run python worker.py` is uv plus a Python child, and killing only uv would
// leave the worker running. Three layers make sure nothing outlives its test: the fixture's
// teardown, an exit hook in the e2e worker, and a reaper process that kills every registered
// group if the e2e worker itself dies (support/reaper.ts).

import { type ChildProcess, execFile, spawn } from 'node:child_process';
import { mkdirSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { promisify } from 'node:util';

import { EVIDENCE, type EvidenceContext, type EvidenceSource } from './evidence.ts';
import { SUPPORT_DIR } from './paths.ts';
import { sleep } from './wait.ts';

export type LogStream = 'out' | 'err';

export interface LogLine {
  /** Position in the process's output, from 0. Stays valid when old lines are dropped. */
  readonly seq: number;
  readonly stream: LogStream;
  /** When the line arrived, in epoch milliseconds. */
  readonly at: number;
  readonly text: string;
}

export interface LineMatch extends LogLine {
  readonly match: RegExpExecArray;
}

export interface ExitStatus {
  /** The exit code, or null when a signal ended the process. */
  readonly code: number | null;
  readonly signal: NodeJS.Signals | null;
}

export interface SpawnOptions {
  readonly cwd?: string;
  /** Merged over the e2e worker's environment; `undefined` removes a variable. */
  readonly env?: Readonly<Record<string, string | undefined>>;
  /** Resolve `spawn` only once a line matches (a substring, or a RegExp). */
  readonly ready?: string | RegExp;
  /** How long to wait for `ready`. Default 30 s, enough for a cold `uv run`. */
  readonly readyTimeoutMs?: number;
  /** Keep a pipe to stdin, for `write()`. Default: stdin is /dev/null. */
  readonly stdin?: boolean;
}

const MAX_LINES = 20_000;
const MAX_LINE_CHARS = 16_384;
const ECHO = process.env.RIPRESA_E2E_LOGS === '1';

function clock(at: number): string {
  return new Date(at).toTimeString().slice(0, 8) + '.' + String(at % 1000).padStart(3, '0');
}

function quote(arg: string): string {
  return /^[\w@%+=:,./-]+$/.test(arg) ? arg : `'${arg.replaceAll("'", "'\\''")}'`;
}

function describePattern(pattern: string | RegExp): string {
  return typeof pattern === 'string' ? JSON.stringify(pattern) : String(pattern);
}

function matcher(pattern: string | RegExp): (text: string) => RegExpExecArray | null {
  if (typeof pattern === 'string') {
    const literal = new RegExp(pattern.replace(/[.*+?^${}()|[\]\\]/g, '\\$&'));
    return (text) => literal.exec(text);
  }
  // A global or sticky RegExp keeps state between calls; a copy without those flags doesn't.
  const regex = new RegExp(pattern.source, pattern.flags.replace(/[gy]/g, ''));
  return (text) => regex.exec(text);
}

function isAlive(pgid: number): boolean {
  try {
    process.kill(-pgid, 0);
    return true;
  } catch (error) {
    const code = (error as NodeJS.ErrnoException).code;
    if (code === 'ESRCH') return false;
    if (code === 'EPERM') return true;
    throw error;
  }
}

// --- Safety nets -------------------------------------------------------------------------------

const live = new Set<ManagedProcess>();
let exitHook = false;

function trackLive(proc: ManagedProcess): void {
  live.add(proc);
  if (!exitHook) {
    exitHook = true;
    // Runs when the e2e worker exits normally; the reaper covers the abnormal exits.
    process.once('exit', () => {
      for (const p of live) p.signal('SIGKILL');
    });
  }
}

/** Kills every registered process group when the e2e worker goes away (support/reaper.ts). */
class Reaper {
  #child: ChildProcess | undefined;
  readonly #groups = new Set<number>();

  register(pgid: number): void {
    this.#groups.add(pgid);
    this.#send(`+${pgid}\n`);
  }

  unregister(pgid: number): void {
    if (this.#groups.delete(pgid)) this.#send(`-${pgid}\n`);
  }

  #send(line: string): void {
    if (this.#child === undefined || this.#child.exitCode !== null || this.#child.signalCode !== null) {
      // Its own process group, so whatever kills the worker's group doesn't take the reaper with it.
      const child = spawn(process.execPath, [join(SUPPORT_DIR, 'reaper.ts')], { stdio: ['pipe', 'ignore', 'inherit'], detached: true });
      child.on('error', () => {});
      child.stdin?.on('error', () => {});
      // Neither the reaper nor its pipe may keep the e2e worker alive.
      child.unref();
      (child.stdin as unknown as { unref?: () => void } | null)?.unref?.();
      this.#child = child;
      for (const pgid of this.#groups) if (`+${pgid}\n` !== line) child.stdin?.write(`+${pgid}\n`);
    }
    this.#child.stdin?.write(line);
  }
}

const reaper = new Reaper();

// --- One process -------------------------------------------------------------------------------

export class ManagedProcess {
  readonly name: string;
  readonly command: readonly string[];
  readonly pid: number;
  readonly startedAt = Date.now();
  /** Resolves when the process itself exits (its group may outlive it for a moment). */
  readonly exited: Promise<ExitStatus>;

  readonly #lines: LogLine[] = [];
  #next = 0;
  readonly #partial: Record<LogStream, string> = { out: '', err: '' };
  #exit: ExitStatus | undefined;
  #closed = false;
  #paused = false;
  #gone = false;
  readonly #signals: string[] = [];
  readonly #listeners = new Set<() => void>();
  readonly #child: ChildProcess;

  constructor(name: string, command: readonly string[], child: ChildProcess) {
    if (child.pid === undefined || child.pid <= 1) throw new Error(`${name} has no pid`);
    this.name = name;
    this.command = command;
    this.pid = child.pid;
    this.#child = child;
    for (const [stream, readable] of [
      ['out', child.stdout],
      ['err', child.stderr],
    ] as const) {
      readable?.setEncoding('utf8');
      readable?.on('data', (chunk: string) => this.#take(stream, chunk));
      readable?.on('end', () => this.#flush(stream));
    }
    this.exited = new Promise((resolve) => {
      child.on('exit', (code, signal) => {
        this.#exit = { code, signal };
        // Marking the group gone as early as possible keeps a later signal from ever reaching
        // another group that reused the id.
        if (!isAlive(this.pid)) this.#markGone();
        this.#notify();
        resolve(this.#exit);
      });
    });
    child.on('close', () => {
      this.#flush('out');
      this.#flush('err');
      this.#closed = true;
      this.#notify();
    });
    reaper.register(this.pid);
    trackLive(this);
  }

  /** True until the process itself has exited. */
  get running(): boolean {
    return this.#exit === undefined;
  }

  /** True between `pause()` and `resume()`. */
  get paused(): boolean {
    return this.#paused;
  }

  /** How the process exited, once it has. */
  get exitStatus(): ExitStatus | undefined {
    return this.#exit;
  }

  /** True once the process and every member of its group are gone. */
  get gone(): boolean {
    return this.#gone;
  }

  /** The output kept so far (the most recent 20,000 lines). */
  get lines(): readonly LogLine[] {
    return this.#lines;
  }

  /** The `seq` the next line will get: pass it as `after` to wait only for lines printed from now on. */
  get cursor(): number {
    return this.#next;
  }

  /** The kept output as text, one line per line, optionally one stream only. */
  output(stream?: LogStream): string {
    return this.#lines
      .filter((line) => stream === undefined || line.stream === stream)
      .map((line) => line.text)
      .join('\n');
  }

  /** The last `count` lines, with time and stream, for error messages. */
  tail(count = 30): string {
    const shown = this.#lines.slice(-count);
    const hidden = this.#next - shown.length;
    const head = hidden > 0 ? [`  … ${hidden} earlier line(s)`] : [];
    const body = shown.map((line) => `  ${clock(line.at)} ${line.stream}| ${line.text.slice(0, 300)}`);
    return [...head, ...body].join('\n') || '  (no output)';
  }

  /** "running", "paused", "exited with code 3", "killed by SIGKILL". */
  status(): string {
    if (this.#exit === undefined) return this.#paused ? 'paused (SIGSTOP)' : 'running';
    const how = this.#exit.signal !== null ? `killed by ${this.#exit.signal}` : `exited with code ${this.#exit.code}`;
    return this.#gone || !isAlive(this.pid) ? how : `${how}, but its process group is still alive`;
  }

  /** Waits for a line matching `pattern`, among the lines printed so far (or since `after`) and later. */
  waitForLine(pattern: string | RegExp, options: { timeoutMs?: number; after?: number } = {}): Promise<LineMatch> {
    const timeoutMs = options.timeoutMs ?? 10_000;
    const test = matcher(pattern);
    let scanned = options.after ?? 0;
    return new Promise((resolve, reject) => {
      const finish = (): void => {
        clearTimeout(timer);
        this.#listeners.delete(check);
      };
      const check = (): void => {
        const first = this.#lines[0]?.seq ?? this.#next;
        for (let i = Math.max(0, scanned - first); i < this.#lines.length; i += 1) {
          const line = this.#lines[i] as LogLine;
          scanned = line.seq + 1;
          const match = test(line.text);
          if (match !== null) {
            finish();
            resolve({ ...line, match });
            return;
          }
        }
        if (this.#closed) {
          finish();
          reject(this.#error(`ended without printing a line matching ${describePattern(pattern)}`));
        }
      };
      const timer = setTimeout(() => {
        finish();
        reject(this.#error(`printed no line matching ${describePattern(pattern)} within ${timeoutMs} ms`));
      }, timeoutMs);
      this.#listeners.add(check);
      check();
    });
  }

  /** Waits for the process to exit by itself. */
  async waitForExit(options: { timeoutMs?: number } = {}): Promise<ExitStatus> {
    const timeoutMs = options.timeoutMs ?? 10_000;
    let timer: NodeJS.Timeout | undefined;
    const timeout = new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(this.#error(`did not exit within ${timeoutMs} ms`)), timeoutMs);
    });
    try {
      return await Promise.race([this.exited, timeout]);
    } finally {
      clearTimeout(timer);
    }
  }

  /** Sends `signal` to the whole process group. Returns false when the group is already gone. */
  signal(signal: NodeJS.Signals): boolean {
    if (this.#gone) return false;
    try {
      process.kill(-this.pid, signal);
      this.#signals.push(`${clock(Date.now())} ${signal}`);
      return true;
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === 'ESRCH') return false;
      throw error;
    }
  }

  /** SIGKILL to the group; resolves once every member is gone. */
  async kill(options: { timeoutMs?: number } = {}): Promise<ExitStatus> {
    this.signal('SIGKILL');
    await this.settle(options.timeoutMs ?? 10_000);
    return this.#exit as ExitStatus;
  }

  /**
   * SIGTERM to the group (with SIGCONT, so a paused group can act on it), then SIGKILL if
   * anything is left after `timeoutMs`. `forced` tells which happened.
   */
  async terminate(options: { timeoutMs?: number } = {}): Promise<ExitStatus & { forced: boolean }> {
    const timeoutMs = options.timeoutMs ?? 5_000;
    if (!this.#gone) {
      this.signal('SIGTERM');
      this.signal('SIGCONT');
      this.#paused = false;
    }
    if (await this.#waitGone(timeoutMs)) return { ...(this.#exit as ExitStatus), forced: false };
    this.signal('SIGKILL');
    await this.settle(10_000);
    return { ...(this.#exit as ExitStatus), forced: true };
  }

  /** SIGSTOP to the group: the process stops dead, like a stalled VM or a long GC pause. */
  pause(): void {
    if (this.signal('SIGSTOP')) this.#paused = true;
  }

  /** SIGCONT to the group. */
  resume(): void {
    this.signal('SIGCONT');
    this.#paused = false;
  }

  /** Writes to the process's stdin (spawn it with `stdin: true`). */
  write(text: string): void {
    if (this.#child.stdin === null) throw new Error(`${this.name} was started without stdin: pass { stdin: true }`);
    this.#child.stdin.write(text);
  }

  /** The members of the process group, from `ps`: pid and state (T means stopped). */
  async members(): Promise<{ pid: number; state: string }[]> {
    const { stdout } = await promisify(execFile)('ps', ['-A', '-o', 'pid=,pgid=,stat=']);
    return stdout
      .split('\n')
      .map((line) => line.trim().split(/\s+/))
      .filter((cols) => cols.length === 3 && Number(cols[1]) === this.pid)
      .map((cols) => ({ pid: Number(cols[0]), state: cols[2] as string }));
  }

  /** Waits until the process and its whole group are gone and its output is read; throws after `timeoutMs`. */
  async settle(timeoutMs: number): Promise<void> {
    if (!(await this.#waitGone(timeoutMs))) {
      throw this.#error(`was signalled but its process group is still alive after ${timeoutMs} ms`);
    }
    const deadline = Date.now() + 2_000;
    while (!this.#closed && Date.now() < deadline) await sleep(10);
  }

  async #waitGone(timeoutMs: number): Promise<boolean> {
    const deadline = Date.now() + timeoutMs;
    for (;;) {
      if (this.#gone) return true;
      if (this.#exit !== undefined && !isAlive(this.pid)) {
        this.#markGone();
        return true;
      }
      if (Date.now() >= deadline) return false;
      await sleep(10);
    }
  }

  #markGone(): void {
    this.#gone = true;
    this.#paused = false;
    live.delete(this);
    reaper.unregister(this.pid);
  }

  #error(what: string): Error {
    return new Error(`${this.name} (pid ${this.pid}, ${this.commandLine()}) ${what}; it is ${this.status()}.\n${this.tail()}`);
  }

  /** The command as a shell would show it. */
  commandLine(): string {
    return this.command.map(quote).join(' ');
  }

  /** Signals sent so far, with times, for evidence. */
  get signals(): readonly string[] {
    return this.#signals;
  }

  #take(stream: LogStream, chunk: string): void {
    const parts = (this.#partial[stream] + chunk).split('\n');
    this.#partial[stream] = parts.pop() ?? '';
    for (const part of parts) this.#push(stream, part.endsWith('\r') ? part.slice(0, -1) : part);
    if (this.#partial[stream].length > MAX_LINE_CHARS) {
      this.#push(stream, this.#partial[stream]);
      this.#partial[stream] = '';
    }
  }

  #flush(stream: LogStream): void {
    if (this.#partial[stream] !== '') {
      this.#push(stream, this.#partial[stream]);
      this.#partial[stream] = '';
    }
  }

  #push(stream: LogStream, text: string): void {
    const line: LogLine = { seq: this.#next, stream, at: Date.now(), text };
    this.#next += 1;
    this.#lines.push(line);
    if (this.#lines.length > MAX_LINES) this.#lines.splice(0, this.#lines.length - MAX_LINES);
    if (ECHO) console.log(`[${this.name}] ${stream}| ${text}`);
    this.#notify();
  }

  #notify(): void {
    for (const listener of [...this.#listeners]) listener();
  }

  /** The complete kept log as a file body. */
  logFile(): string {
    const header = `# ${this.name} (pid ${this.pid}): ${this.commandLine()}\n# started ${new Date(this.startedAt).toISOString()}; ${this.status()}\n`;
    return header + this.#lines.map((line) => `${clock(line.at)} ${line.stream}| ${line.text}`).join('\n') + '\n';
  }
}

// --- The fixture value -------------------------------------------------------------------------

export class Processes implements EvidenceSource {
  readonly #all: ManagedProcess[] = [];

  /**
   * Starts `command` (no shell) in its own process group and returns once it has started, or,
   * with `ready`, once it has printed a matching line. A process that dies first, or never gets
   * ready, fails the call with its output.
   */
  async spawn(name: string, command: readonly string[], options: SpawnOptions = {}): Promise<ManagedProcess> {
    const [file, ...args] = command;
    if (file === undefined) throw new Error(`${name}: empty command`);
    const env: Record<string, string> = { PYTHONUNBUFFERED: '1' };
    for (const [key, value] of Object.entries({ ...process.env, ...options.env })) {
      if (value !== undefined) env[key] = value;
      else delete env[key];
    }
    const child = spawn(file, args, {
      cwd: options.cwd,
      env,
      detached: true,
      stdio: [options.stdin === true ? 'pipe' : 'ignore', 'pipe', 'pipe'],
    });
    await new Promise<void>((resolve, reject) => {
      child.once('spawn', resolve);
      child.once('error', (error) => reject(new Error(`cannot start ${name} (${command.map(quote).join(' ')}): ${error.message}`)));
    });
    const taken = this.#all.filter((p) => p.name === name || p.name.startsWith(`${name}#`)).length;
    const proc = new ManagedProcess(taken === 0 ? name : `${name}#${taken + 1}`, command, child);
    this.#all.push(proc);
    if (options.ready !== undefined) {
      try {
        await proc.waitForLine(options.ready, { timeoutMs: options.readyTimeoutMs ?? 30_000 });
      } catch (error) {
        await proc.kill().catch(() => {});
        throw error;
      }
    }
    return proc;
  }

  /** Runs a script with the e2e worker's Node (24: TypeScript runs as is). */
  node(name: string, script: string, args: readonly string[] = [], options: SpawnOptions = {}): Promise<ManagedProcess> {
    return this.spawn(name, [process.execPath, script, ...args], options);
  }

  /** The most recent process started under `name`. */
  get(name: string): ManagedProcess {
    const found = this.#all.findLast((p) => p.name === name || p.name.startsWith(`${name}#`));
    if (found === undefined) throw new Error(`no process named ${name}; started: ${this.#all.map((p) => p.name).join(', ') || 'none'}`);
    return found;
  }

  /** Every process started in this test, in start order. */
  list(): readonly ManagedProcess[] {
    return this.#all;
  }

  /** SIGKILLs every process group still alive and waits for them; throws if one survives. */
  async killAll(): Promise<void> {
    const alive = this.#all.filter((p) => !p.gone);
    for (const p of alive) p.signal('SIGKILL');
    const results = await Promise.allSettled(alive.map((p) => p.settle(10_000)));
    const failed = results.flatMap((r) => (r.status === 'rejected' ? [(r.reason as Error).message] : []));
    if (failed.length > 0) throw new Error(`could not stop every process:\n${failed.join('\n')}`);
  }

  [EVIDENCE](context: EvidenceContext): string {
    if (this.#all.length === 0) return '';
    mkdirSync(context.dir, { recursive: true });
    const sections = this.#all.map((p) => {
      const file = join(context.dir, `${p.name.replace(/[^\w.#-]/g, '_')}.log`);
      writeFileSync(file, p.logFile());
      const signals = p.signals.length > 0 ? `; signals: ${p.signals.join(', ')}` : '';
      return `process ${p.name} (pid ${p.pid}, ${p.commandLine()}): ${p.status()}${signals}\n${p.tail(15)}`;
    });
    return `${sections.join('\n')}\nfull process logs: ${context.dir}`;
  }
}
