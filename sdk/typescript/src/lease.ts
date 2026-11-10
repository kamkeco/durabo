// The main thread's side of the leases: slots in shared memory, the lease thread's lifecycle, and
// the synchronous lease check every durable call makes.

import { writeSync } from 'node:fs';
import { url as inspectorUrl } from 'node:inspector';
import { Worker as Thread } from 'node:worker_threads';

import type pg from 'pg';

import { describe, type Logger } from './log.ts';
import {
  ACTIVE, DEADLINE, DONE, EXIT_LEASE_THREAD_FAILED, FINISHING, FREE, type FromKeeper, genOf, IDLE, type KeeperInit, LOST, monoUs, REASON_OF,
  type Reason, sharedBytes, sharedLeases, stateOf, STOPPING, stuckAfterUs, type StuckHandler, SUSPENSION_GRACE_MS, type ToKeeper, transition, watched, word,
} from './lease-shared.ts';

/** One claimed task's lease, as this process knows it. */
export class Lease {
  readonly #leases: Leases;
  readonly slot: number;
  readonly gen: number;
  readonly taskId: string;
  readonly epoch: number;

  constructor(leases: Leases, slot: number, gen: number, taskId: string, epoch: number) {
    this.#leases = leases;
    this.slot = slot;
    this.gen = gen;
    this.taskId = taskId;
    this.epoch = epoch;
  }

  /** null while the lease is good; otherwise why not. Checks the local deadline itself. */
  state(): Reason | null {
    return this.#leases.state(this);
  }

  /** Moves the lease to `to` if its state allows it; false if it didn't move. */
  mark(to: 'lost' | 'stopping' | 'done'): boolean {
    const state = to === 'lost' ? LOST : to === 'stopping' ? STOPPING : DONE;
    return transition(this.#leases.words, this.slot, this.gen, state);
  }

  /**
   * Before a final call (complete, fail, release, sleep, quarantine): the lease is still renewed,
   * but a `lost` from a renew racing the call is expected and ignored. Returns the state to
   * restore if the call fails, or null if the lease wasn't in a state that allows it.
   */
  finishing(): number | null {
    const words = this.#leases.words;
    for (;;) {
      const w = Atomics.load(words, this.slot);
      if (genOf(w) !== this.gen) return null;
      const state = stateOf(w);
      if (state === FINISHING) return null;
      if (!transition(words, this.slot, this.gen, FINISHING)) {
        if (Atomics.load(words, this.slot) === w) return null;
        continue;
      }
      return state;
    }
  }

  /** Undoes `finishing()` after a failed call. */
  restore(previous: number | null): void {
    if (previous === null) return;
    const words = this.#leases.words;
    Atomics.compareExchange(words, this.slot, word(this.gen, FINISHING), word(this.gen, previous));
  }

  /**
   * The worker still holds the lease by its local deadline: not lost, let go or done, and less than
   * the lease minus the exit margin since the last renewal was sent. Reads the shared words only.
   */
  held(): boolean {
    const leases = this.#leases;
    const w = Atomics.load(leases.words, this.slot);
    if (genOf(w) !== this.gen) return false;
    const state = stateOf(w);
    if (state === FREE || state === LOST || state === DONE) return false;
    return monoUs() - Atomics.load(leases.renewed, this.slot) < stuckAfterUs(leases.leaseMs);
  }

  /** Milliseconds since the last successful renewal (or the claim) was sent. */
  sinceRenewedMs(): number {
    return Number(monoUs() - Atomics.load(this.#leases.renewed, this.slot)) / 1000;
  }

  /**
   * What user code runs (IDLE, WORKING, ABANDONED): the lease thread renews and watches by it. Only
   * while the slot is this lease's: slots are reused on this thread, so the check can't go stale.
   */
  setRunning(what: number): void {
    if (this.#mine()) Atomics.store(this.#leases.running, this.slot, what);
  }

  /** The engine let go of the lease (a suspension): user code has SUSPENSION_GRACE_MS to settle. */
  startGrace(): void {
    const until = monoUs() + BigInt(SUSPENSION_GRACE_MS * 1000);
    if (this.#mine()) Atomics.compareExchange(this.#leases.grace, this.slot, 0n, until);
  }

  /** When user code given up on now must have settled: the current lease deadline, less the margin. */
  stuckAtUs(): bigint {
    return Atomics.load(this.#leases.renewed, this.slot) + stuckAfterUs(this.#leases.leaseMs);
  }

  /** The earliest deadline of the step functions given up on that still run, or 0n for none. */
  setBodiesDeadline(us: bigint): void {
    if (this.#mine()) Atomics.store(this.#leases.bodies, this.slot, us);
  }

  #mine(): boolean {
    return genOf(Atomics.load(this.#leases.words, this.slot)) === (this.gen & 0x0fffffff);
  }
}

export interface LeasesOptions {
  readonly config: pg.ClientConfig;
  readonly workerId: string;
  readonly leaseMs: number;
  readonly slots: number;
  readonly logger: Logger;
  readonly stuckHandler: StuckHandler;
  readonly onAbort: (slot: number, gen: number, reason: Reason) => void;
  /** A slot came back (the lease thread dropped its last holder): the claim loop may wait on it. */
  readonly onFreed: () => void;
}

/** The lease table and the lease thread. */
export class Leases {
  readonly words: Int32Array;
  readonly running: Int32Array;
  readonly renewed: BigInt64Array;
  readonly grace: BigInt64Array;
  readonly bodies: BigInt64Array;
  readonly leaseMs: number;
  readonly #deadlineUs: bigint;
  readonly #options: LeasesOptions;
  readonly #free: number[] = [];
  readonly #gens: number[];
  readonly #buffer: SharedArrayBuffer;
  #thread: Thread | undefined;
  #stopped: Promise<void> | undefined;
  #onStopped: (() => void) | undefined;
  #stopRequested = false;

  constructor(options: LeasesOptions) {
    this.#options = options;
    this.leaseMs = options.leaseMs;
    this.#deadlineUs = BigInt(Math.floor((options.leaseMs * 2000) / 3));
    this.#buffer = new SharedArrayBuffer(sharedBytes(options.slots));
    ({ words: this.words, running: this.running, renewed: this.renewed, grace: this.grace, bodies: this.bodies } = sharedLeases(this.#buffer, options.slots));
    this.#gens = new Array<number>(options.slots).fill(0);
    for (let slot = options.slots - 1; slot >= 0; slot -= 1) this.#free.push(slot);
  }

  start(): void {
    const ext = import.meta.url.endsWith('.ts') ? '.ts' : '.js';
    const init: KeeperInit = {
      config: cloneable(this.#options.config, this.#options.logger),
      workerId: this.#options.workerId,
      leaseMs: this.leaseMs,
      slots: this.#options.slots,
      buffer: this.#buffer,
      stuckHandler: this.#options.stuckHandler,
      inspectorOpen: inspectorUrl() !== undefined,
    };
    const thread = new Thread(new URL(`./keeper-thread${ext}`, import.meta.url), { workerData: init, name: 'ripresa-leases' });
    this.#stopped = new Promise((resolve) => {
      this.#onStopped = resolve;
    });
    thread.on('message', (message: FromKeeper) => this.#receive(message));
    // Fatal unless stop() asked for it; the thread usually ends the process itself first (status 71).
    thread.on('error', (err) => fatal(`the lease thread failed (${describe(err)})`));
    thread.on('exit', (code) => {
      if (!this.#stopRequested) fatal(`the lease thread exited with code ${code}`);
      this.#onStopped?.();
    });
    this.#thread = thread;
  }

  /** Free slots; a slot is reused only after the lease thread has dropped its last holder. */
  get available(): number {
    return this.#free.length;
  }

  /** Takes a slot for a claimed lease whose claim was sent at `sentAtUs`, and hands it to the thread. */
  acquire(taskId: string, epoch: number, token: string, sentAtUs: bigint): Lease {
    const slot = this.#free.pop();
    if (slot === undefined) throw new Error('no free lease slot');
    const gen = ((this.#gens[slot] ?? 0) + 1) & 0x0fffffff;
    this.#gens[slot] = gen;
    Atomics.store(this.renewed, slot, sentAtUs);
    Atomics.store(this.grace, slot, 0n);
    Atomics.store(this.bodies, slot, 0n);
    Atomics.store(this.running, slot, IDLE);
    Atomics.store(this.words, slot, word(gen, ACTIVE));
    this.#post({ t: 'add', slot, gen, taskId, epoch, token });
    return new Lease(this, slot, gen, taskId, epoch);
  }

  /** The run is over: stop renewing; the slot comes back once the thread confirms. */
  release(lease: Lease): void {
    lease.mark('done');
    this.#post({ t: 'remove', slot: lease.slot, gen: lease.gen });
  }

  state(lease: Lease): Reason | null {
    const w = Atomics.load(this.words, lease.slot);
    if (genOf(w) !== lease.gen) return 'done';
    const state = stateOf(w);
    const since = monoUs() - Atomics.load(this.renewed, lease.slot);
    if (watched(state) && since > this.#deadlineUs) {
      // The lease thread's watchdog usually gets here first; whichever thread does says so.
      if (transition(this.words, lease.slot, lease.gen, DEADLINE)) {
        const seconds = (Number(since) / 1e6).toFixed(2);
        this.#options.logger.error(`task ${lease.taskId}: lease not renewed for ${seconds} s (2/3 of the lease); aborting its handler`, { taskId: lease.taskId, epoch: lease.epoch });
      }
      return this.state(lease);
    }
    const reason = REASON_OF[state];
    return reason === undefined ? 'done' : reason;
  }

  /** Stops the thread: no more renewals. Waits up to `timeoutMs`, then terminates it. */
  async stop(timeoutMs = 2_000): Promise<void> {
    const thread = this.#thread;
    if (thread === undefined) return;
    this.#stopRequested = true;
    this.#post({ t: 'stop' });
    let timer: NodeJS.Timeout | undefined;
    await Promise.race([this.#stopped, new Promise<void>((resolve) => (timer = setTimeout(resolve, timeoutMs)))]);
    clearTimeout(timer);
    this.#thread = undefined;
    await thread.terminate();
  }

  #post(message: ToKeeper): void {
    this.#thread?.postMessage(message);
  }

  #receive(message: FromKeeper): void {
    const log = this.#options.logger;
    switch (message.t) {
      case 'abort':
        this.#options.onAbort(message.slot, message.gen, message.reason);
        break;
      case 'removed': {
        const w = Atomics.load(this.words, message.slot);
        if (genOf(w) === message.gen && Atomics.compareExchange(this.words, message.slot, w, word(message.gen, FREE)) === w) {
          this.#free.push(message.slot);
          this.#options.onFreed();
        }
        break;
      }
      case 'log':
        log[message.level](message.message, message.fields);
        break;
      case 'exit':
        // The lease thread ends the process (it said why on stderr); from here when this thread is free.
        process.exit(message.code);
        break;
      case 'stopped':
        this.#onStopped?.();
        break;
    }
  }
}

/** Without the lease thread no lease is renewed or watched: the process must go, at once (status 71). */
function fatal(what: string): void {
  try {
    writeSync(2, `${new Date().toISOString()} ERROR ripresa.worker: ${what}; exiting the process with status ${EXIT_LEASE_THREAD_FAILED}: without it no lease is renewed or watched\n`);
  } catch {
    // stderr is gone: exit all the same
  }
  process.exit(EXIT_LEASE_THREAD_FAILED);
}

/** The settings the lease thread can receive: functions (a password callback...) can't cross threads. */
function cloneable(config: pg.ClientConfig, logger: Logger): Record<string, unknown> {
  const out: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(config)) {
    if (typeof value === 'function' || key === 'types' || key === 'stream') {
      logger.warn(`the lease thread can't use the connection setting ${key} (it can't cross threads); ignoring it there`);
      continue;
    }
    out[key] = value;
  }
  // The thread bounds a hanging renew itself, by destroying its socket.
  delete out.query_timeout;
  return out;
}
