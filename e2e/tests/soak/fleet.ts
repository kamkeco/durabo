// The soak's processes: Python and TypeScript workers, each behind a fault proxy of its own (its
// pool, renewal and listener connections all go through it; the ledger doesn't), restarted when
// they exit, and one producer per SDK, which enqueues and sends for the soak over stdin and stdout.
// Every exit is counted by its status; a status no fault explains is a violation. Every process's
// log is scanned for records at ERROR, which go to `onError`.

import type { FaultProxy, Network } from '../../fixtures/network.ts';
import type { TestDb } from '../../fixtures/db.ts';
import type { PythonScripts } from '../../fixtures/python.ts';
import type { TypeScriptScripts } from '../../fixtures/typescript.ts';
import type { ManagedProcess } from '../../support/processes.ts';
import type { NotificationFaults } from '../../support/notify-faults.ts';
import { Rng } from '../../support/random.ts';
import { sleep } from '../../support/wait.ts';
import type { Journal } from './journal.ts';
import type { Sdk } from './plan.ts';

export interface FleetOptions {
  readonly python: number;
  readonly typescript: number;
  /** Each worker's lease. */
  readonly leaseMs: number;
  readonly concurrency: number;
  /** The fault proxies' notification faults (drop, duplicate, reorder); none by default. */
  readonly notifications?: NotificationFaults;
  /** How long a worker that exited stays down, at most. */
  readonly restartMaxMs: number;
}

export interface WorkerProc {
  readonly name: string;
  readonly sdk: Sdk;
  readonly proc: ManagedProcess;
  readonly proxy: FaultProxy;
  readonly deploy: number;
  /** RIPRESA_FAULTS it was started with (Python), if any. */
  readonly faults?: string;
  /** A stop fault (SIGSTOP) has struck it. */
  stopped: boolean;
}

/** A log record at ERROR (or a Python traceback): the process, and the line. */
export interface ErrorLine {
  readonly process: string;
  /** When the process wrote it (epoch ms). */
  readonly at: number;
  readonly sdk: Sdk | 'producer';
  readonly text: string;
}

/** Exit statuses the faults explain: SIGKILL, a kill point's os._exit(137), 70 (user code at its local lease deadline after a stop or a partition), 71 (the TypeScript lease thread), and a clean stop. */
const EXPECTED_CODES = new Set([0, 70, 71, 137]);

const PY_ERROR = /"level": "(ERROR|CRITICAL)"|^Traceback \(most recent call last\)/;
// A record at ERROR. An uncaught exception ends the process with status 1, which the exit check names.
const TS_ERROR = /^\S+Z ERROR /;

/** A producer process: requests on stdin, one JSON answer line each. */
export class Producer {
  readonly sdk: Sdk;
  readonly proc: ManagedProcess;
  #n = 0;

  constructor(sdk: Sdk, proc: ManagedProcess) {
    this.sdk = sdk;
    this.proc = proc;
  }

  get alive(): boolean {
    return this.proc.running;
  }

  /** Sends one request and waits for its answer; rejects when the producer dies or doesn't answer in time. */
  async request(body: Record<string, unknown>, timeoutMs = 15_000): Promise<Record<string, unknown>> {
    this.#n += 1;
    const n = this.#n;
    const after = this.proc.cursor;
    this.proc.write(`${JSON.stringify({ ...body, n })}\n`);
    const line = await this.proc.waitForLine(new RegExp(`^\\{"n": ?${n}[,}]`), { after, timeoutMs });
    return JSON.parse(line.text) as Record<string, unknown>;
  }
}

export class Fleet {
  readonly #options: FleetOptions;
  readonly #db: TestDb;
  readonly #network: Network;
  readonly #python: PythonScripts;
  readonly #typescript: TypeScriptScripts;
  readonly #journal: Journal;
  readonly #rng: Rng;
  readonly #workers = new Set<WorkerProc>();
  readonly #producers = new Map<Sdk, Producer>();
  readonly #scanned = new Map<ManagedProcess, { cursor: number; sdk: Sdk | 'producer' }>();
  readonly #pending = new Set<Promise<unknown>>();
  #deploy = 1;
  #rolling = false;
  #stopping = false;
  /** Extra environment for a worker about to start (the fault scheduler arms kill points here). */
  onStart: (sdk: Sdk) => Record<string, string> = () => ({});
  /** A worker's exit the faults don't explain. */
  onError: (line: ErrorLine) => void = () => {};

  constructor(
    deps: { db: TestDb; network: Network; python: PythonScripts; typescript: TypeScriptScripts; journal: Journal; seed: number },
    options: FleetOptions,
  ) {
    this.#options = options;
    this.#db = deps.db;
    this.#network = deps.network;
    this.#python = deps.python;
    this.#typescript = deps.typescript;
    this.#journal = deps.journal;
    this.#rng = new Rng(deps.seed).fork('fleet');
  }

  get deploy(): number {
    return this.#deploy;
  }

  /** The workers running now. */
  get workers(): readonly WorkerProc[] {
    return [...this.#workers].filter((w) => w.proc.running);
  }

  get producers(): readonly Producer[] {
    return [...this.#producers.values()];
  }

  /** Starts the workers and producers. */
  async start(): Promise<void> {
    const starts: Promise<unknown>[] = [];
    for (let i = 0; i < this.#options.python; i += 1) starts.push(this.#startWorker('py'));
    for (let i = 0; i < this.#options.typescript; i += 1) starts.push(this.#startWorker('ts'));
    starts.push(this.producer('py'), this.producer('ts'));
    await Promise.all(starts);
  }

  /** The SDK's producer, started (again) if it isn't running. */
  async producer(sdk: Sdk): Promise<Producer> {
    const known = this.#producers.get(sdk);
    if (known?.alive) return known;
    const proc =
      sdk === 'py'
        ? await this.#python.spawn('soak.py', ['produce'], { name: 'py-producer', ready: /soak producer ready/, stdin: true })
        : await this.#typescript.spawn('soak.ts', ['produce'], { name: 'ts-producer', ready: /soak producer ready/, stdin: true, env: { RIPRESA_LOG_LEVEL: 'warn' } });
    const producer = new Producer(sdk, proc);
    this.#producers.set(sdk, producer);
    this.#scanned.set(proc, { cursor: 0, sdk: 'producer' });
    return producer;
  }

  /** Rolls the Python workers forward to the next deploy (one more patch): stops them all, then starts the new ones. */
  async rollPython(): Promise<void> {
    this.#rolling = true;
    try {
      this.#deploy += 1;
      const old = [...this.#workers].filter((w) => w.sdk === 'py');
      await Promise.all(old.map((w) => w.proc.terminate({ timeoutMs: 15_000 })));
      for (const w of old) {
        this.#workers.delete(w);
        await w.proxy.close();
      }
      while (this.#count('py') < this.#options.python && !this.#stopping) await this.#startWorker('py');
      this.#journal.count('fleet:deploy');
      this.#journal.note(`python workers rolled forward to deploy ${this.#deploy}`);
    } finally {
      this.#rolling = false;
    }
  }

  /** Heals every worker: proxies pass, paused processes resume. */
  heal(): void {
    for (const w of this.#workers) {
      if (w.proc.paused) w.proc.resume();
      w.proxy.pass();
    }
  }

  /** Scans the logs of every process since the last scan: lines at ERROR go to onError. */
  scanLogs(): void {
    for (const [proc, state] of this.#scanned) {
      const lines = proc.lines;
      const first = lines[0]?.seq ?? proc.cursor;
      for (let i = Math.max(0, state.cursor - first); i < lines.length; i += 1) {
        const line = lines[i];
        if (line === undefined) continue;
        state.cursor = line.seq + 1;
        const pattern = state.sdk === 'py' || proc.name.startsWith('py-') ? PY_ERROR : TS_ERROR;
        if (pattern.test(line.text)) this.onError({ process: proc.name, at: line.at, sdk: state.sdk, text: line.text.slice(0, 2_000) });
      }
      if (!proc.running && state.cursor >= proc.cursor) this.#scanned.delete(proc);
    }
  }

  /** Stops everything: no restarts; workers get SIGTERM (then SIGKILL), producers SIGKILL. */
  async stop(options: { kill?: boolean } = {}): Promise<void> {
    this.#stopping = true;
    const procs = [...this.#workers].map((w) => w.proc);
    if (options.kill === true) await Promise.allSettled(procs.map((p) => p.kill()));
    else await Promise.allSettled(procs.map((p) => p.terminate({ timeoutMs: 15_000 })));
    await Promise.allSettled([...this.#producers.values()].map((p) => p.proc.kill()));
    await Promise.allSettled([...this.#pending]);
    this.scanLogs();
  }

  async #startWorker(sdk: Sdk): Promise<void> {
    const proxy = await this.#network.proxy({
      name: `${sdk}-proxy`,
      ...(this.#options.notifications === undefined ? {} : { notifications: this.#options.notifications }),
    });
    const url = new URL(proxy.url);
    url.searchParams.set('sslmode', 'disable'); // a TLS connection's notifications can't be shaped
    const env = { RIPRESA_DSN: url.toString(), ...this.onStart(sdk) };
    const lease = this.#options.leaseMs;
    let proc: ManagedProcess;
    try {
      proc =
        sdk === 'py'
          ? await this.#python.spawn(
              'soak.py',
              ['worker', '--lease', String(lease / 1000), '--concurrency', String(this.#options.concurrency)],
              { name: 'py-worker', env: { ...env, SOAK_DEPLOY: String(this.#deploy) }, ready: /soak worker ready/ },
            )
          : await this.#typescript.spawn(
              'soak.ts',
              ['worker', '--lease', String(lease), '--concurrency', String(this.#options.concurrency)],
              { name: 'ts-worker', env: { ...env, RIPRESA_LOG_LEVEL: 'warn' }, ready: /soak worker ready/ },
            );
    } catch (error) {
      await proxy.close();
      this.#journal.note(`a ${sdk} worker didn't start: ${(error as Error).message.split('\n')[0]}`);
      this.#journal.count(`fleet:start-failed:${sdk}`);
      if (!this.#stopping) this.#later(this.#rng.int(500, this.#options.restartMaxMs), () => this.#startWorker(sdk));
      return;
    }
    const faults = 'RIPRESA_FAULTS' in env ? String((env as Record<string, string>).RIPRESA_FAULTS) : undefined;
    const worker: WorkerProc = { name: proc.name, sdk, proc, proxy, deploy: this.#deploy, stopped: false, ...(faults === undefined ? {} : { faults }) };
    this.#workers.add(worker);
    this.#scanned.set(proc, { cursor: 0, sdk });
    this.#journal.count(`fleet:started:${sdk}`);
    void proc.exited.then((status) => this.#exited(worker, status));
  }

  #exited(worker: WorkerProc, status: { code: number | null; signal: NodeJS.Signals | null }): void {
    const how = status.signal ?? `exit ${status.code}`;
    this.#journal.count(`fleet:exit:${worker.sdk}:${how}`);
    // The Python SDK's faulthandler backstop (sdk/python/src/ripresa/_lease.py): a process stopped
    // past its local lease deadline wakes with the watchdog's exit (70) and the backstop's (status
    // 1, a "Timeout (h:mm:ss)!" dump of every thread) both overdue, and either may end it first.
    const backstop = status.code === 1 && worker.sdk === 'py' && worker.stopped && /^Timeout \(\d+:\d\d:\d\d/m.test(worker.proc.output('err'));
    if (backstop) this.#journal.count('fleet:backstop-after-stop');
    else if (status.signal === null && !EXPECTED_CODES.has(status.code ?? -1) && !this.#stopping) {
      this.onError({ process: worker.name, at: Date.now(), sdk: worker.sdk, text: `exited with status ${status.code}, which no fault explains` });
    }
    this.#journal.note(`${worker.name} ${how}${worker.faults === undefined ? '' : ` (armed ${worker.faults})`}`);
    // A roll stops and replaces the workers it found itself.
    if (this.#stopping || !this.#workers.has(worker)) return;
    this.#workers.delete(worker);
    this.#later(this.#rng.int(200, this.#options.restartMaxMs), async () => {
      await worker.proxy.close();
      // Never a worker of the old deploy beside the new one's: wait for a roll to end.
      while (this.#rolling && !this.#stopping) await sleep(200);
      if (!this.#stopping && this.#count(worker.sdk) < this.#target(worker.sdk)) await this.#startWorker(worker.sdk);
    });
  }

  #count(sdk: Sdk): number {
    return [...this.#workers].filter((w) => w.sdk === sdk && w.proc.running).length;
  }

  #target(sdk: Sdk): number {
    return sdk === 'py' ? this.#options.python : this.#options.typescript;
  }

  #later(ms: number, fn: () => Promise<void>): void {
    const run = sleep(ms).then(fn).catch((error: Error) => this.#journal.note(`fleet: ${error.message.split('\n')[0]}`));
    this.#pending.add(run);
    void run.finally(() => this.#pending.delete(run));
  }

  /** The database's URL for the soak's own sessions (never through a proxy). */
  get url(): string {
    return this.#db.directUrl;
  }
}
