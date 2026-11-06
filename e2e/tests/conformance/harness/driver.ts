// The suite's side of the runner protocol (conformance/runner-protocol.md): starts a runner
// process, sends it commands on stdin, reads its events from stdout, and holds it at the kill
// points the scenario asks for (every other kill point is answered with `continue` at once).

import { execFileSync } from 'node:child_process';
import { join } from 'node:path';

import type { ManagedProcess, Processes } from '../../../fixtures/index.ts';
import { ROOT, type RunnerSpec } from './scenario.ts';

let python: string | undefined;

/**
 * "python" in a runner's command: the Python SDK's own virtualenv, sdk/python/.venv, made or brought
 * up to date with `uv sync` once per test process, as the python fixture makes it (RIPRESA_UV names
 * another uv). The Python runner is never skipped for want of it: a failure here fails the scenario.
 */
function pythonInterpreter(): string {
  if (python !== undefined) return python;
  const sdk = join(ROOT, 'sdk', 'python');
  const venv = join(sdk, '.venv');
  execFileSync(process.env.RIPRESA_UV ?? 'uv', ['sync', '--quiet', '--python', '3.13'], { cwd: sdk, stdio: 'pipe', env: { ...process.env, UV_PROJECT_ENVIRONMENT: venv } });
  python = join(venv, 'bin', 'python');
  return python;
}

export interface RunnerEvent {
  event: string;
  id?: number;
  task_id?: string;
  attempt?: number;
  op?: number;
  name?: string;
  point?: string;
  outcome?: string;
  [key: string]: unknown;
}

/** Decides, for each kill point a runner reports, whether the suite holds it there. */
export type HoldPolicy = (runner: RunnerProcess, event: RunnerEvent) => 'hold' | 'continue' | 'undecided';

export class RunnerProcess {
  readonly events: RunnerEvent[] = [];
  /** When the suite read each event, `Date.now()`, index for index with `events` (review 3 N2: calls sent after handler_done). */
  readonly arrivals: number[] = [];
  /** Kill points the runner is stopped at, waiting for `continue`. */
  readonly held = new Map<number, RunnerEvent>();
  readonly #undecided: RunnerEvent[] = [];
  readonly #listeners = new Set<() => void>();
  #cursor = 0;
  #next = 1_000_000; // command ids, apart from the runner's kill point ids
  #ended = false;

  private constructor(readonly label: string, readonly proc: ManagedProcess, readonly policy: HoldPolicy) {}

  static async start(options: {
    procs: Processes;
    label: string;
    spec: RunnerSpec;
    args?: string[];
    policy: HoldPolicy;
    start: Record<string, unknown>;
  }): Promise<RunnerProcess> {
    const [file, ...rest] = options.spec.command;
    const command = [file === 'node' ? process.execPath : file === 'python' ? pythonInterpreter() : file!, ...rest, ...(options.args ?? [])];
    const proc = await options.procs.spawn(`runner-${options.label}`, command, { cwd: ROOT, stdin: true, ...(options.spec.env === undefined ? {} : { env: options.spec.env }) });
    const runner = new RunnerProcess(options.label, proc, options.policy);
    void runner.#pump();
    runner.send({ type: 'start', ...options.start });
    const ready = await runner.waitFor((e) => e.event === 'ready' || e.event === 'fatal', 30_000, 'ready');
    if (ready.event === 'fatal') throw new Error(`runner ${options.label} failed to start: ${String(ready.message)}`);
    return runner;
  }

  get supports(): string[] {
    return (this.events.find((e) => e.event === 'ready')?.supports as string[] | undefined) ?? [];
  }

  send(command: Record<string, unknown>): void {
    // U+2028 and U+2029 escaped: a runner's line reader may end a line there (runner-protocol.md).
    if (this.proc.running) this.proc.write(`${JSON.stringify(command).replace(/\u2028/g, '\\u2028').replace(/\u2029/g, '\\u2029')}\n`);
  }

  /** Sends a command and waits for the event answering it (same id). */
  async request(command: Record<string, unknown>, timeoutMs = 30_000): Promise<RunnerEvent> {
    const id = ++this.#next;
    const from = this.events.length;
    this.send({ ...command, id });
    return this.waitFor((e) => e.id === id && e.event !== 'kill_point', timeoutMs, `the answer to ${String(command.type)} ${id}`, from);
  }

  /** The first event from index `from` on that satisfies `test`, now or later. */
  waitFor(test: (e: RunnerEvent) => boolean, timeoutMs: number, what: string, from = 0): Promise<RunnerEvent> {
    return new Promise((resolve, reject) => {
      let scanned = from;
      const check = (): void => {
        for (; scanned < this.events.length; scanned++) {
          const e = this.events[scanned]!;
          if (test(e)) return done(() => resolve(e));
        }
        if (this.#ended) done(() => reject(new Error(`runner ${this.label} ended (${this.proc.status()}) before ${what}`)));
      };
      const timer = setTimeout(() => done(() => reject(new Error(`runner ${this.label}: no ${what} within ${timeoutMs} ms`))), timeoutMs);
      const done = (then: () => void): void => {
        clearTimeout(timer);
        this.#listeners.delete(check);
        then();
      };
      this.#listeners.add(check);
      check();
    });
  }

  /** Re-applies the hold policy to kill points it couldn't decide yet (a task id it didn't know). */
  redecide(): void {
    for (const event of this.#undecided.splice(0)) this.#decide(event);
  }

  /** Lets every held kill point go on. */
  continueAll(): void {
    for (const id of this.held.keys()) this.send({ type: 'continue', id });
    this.held.clear();
  }

  async kill(): Promise<void> {
    this.held.clear();
    await this.proc.kill();
  }

  #decide(event: RunnerEvent): void {
    const decision = this.policy(this, event);
    if (decision === 'undecided') this.#undecided.push(event);
    else if (decision === 'hold') this.held.set(event.id!, event);
    else this.send({ type: 'continue', id: event.id });
  }

  async #pump(): Promise<void> {
    for (;;) {
      let line;
      try {
        line = await this.proc.waitForLine(/^\{/, { after: this.#cursor, timeoutMs: 3_600_000 });
      } catch {
        if (this.proc.running) continue;
        break;
      }
      this.#cursor = line.seq + 1;
      if (line.stream !== 'out') continue;
      let event: RunnerEvent;
      try {
        event = JSON.parse(line.text) as RunnerEvent;
      } catch {
        continue;
      }
      if (typeof event.event !== 'string') continue;
      this.events.push(event);
      this.arrivals.push(Date.now());
      if (event.event === 'kill_point') this.#decide(event);
      for (const listener of [...this.#listeners]) listener();
    }
    this.#ended = true;
    for (const listener of [...this.#listeners]) listener();
  }
}
