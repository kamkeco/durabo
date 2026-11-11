// The soak's fault scheduler: seeded faults at configurable rates, until the quiet period.
//
//   kill          SIGKILL a random worker (the fleet restarts it)
//   stop          SIGSTOP a random worker for 0.3 to 2 leases, then SIGCONT
//   blackhole     a worker's connections (pool, renewal, listener) silent, both ways or one, for 0.3 to 1.5 leases
//   reset         a worker's connections reset, new ones refused, for up to 1.5 s
//   locks         a session holding 1 to 20 unfinished task rows FOR UPDATE (or NO KEY UPDATE, or
//                 SHARE) for up to half a lease
//   tick-race     2 to 4 sessions calling tick 3 to 10 times each, at once
//   producer-kill SIGKILL a producer (its enqueues in flight are in doubt; the workload retries the key)
//   clock-jump    one tick on a session whose clock (ripresa.fake_now) is 1 to 3 leases ahead: the
//                 database clock jumping forward and back. Off by default: the catalog's I2 and I4
//                 compare fence_now() samples and hold only on a clock that never runs backwards
//                 (docs/spec/invariant-catalog.ts), so the soak leaves them out while it is on.
// and kill points: a Python worker starts with one of the SDK's fault points armed
// (RIPRESA_FAULTS, testing.arm_from_env), at a random hit: kill (os._exit(137)), drop_answer (the
// in-doubt paths) or raise. The proxies' notification faults (drop, duplicate, reorder) are the fleet's.
//
// The i-th fault is drawn from its own stream of the seed (faultPlan), so a seed replays the same
// faults in the same order, at the same times from the start; which worker or row each hits is
// up to what runs then.

import pg from 'pg';

import type { TestDb } from '../../fixtures/db.ts';
import { Rng } from '../../support/random.ts';
import { sleep } from '../../support/wait.ts';
import type { Fleet } from './fleet.ts';
import type { Journal } from './journal.ts';
import type { Sdk } from './plan.ts';

export const FAULT_KINDS = ['kill', 'stop', 'blackhole', 'reset', 'locks', 'tick-race', 'producer-kill', 'clock-jump'] as const;
export type FaultKind = (typeof FAULT_KINDS)[number];

/** Faults a minute, by kind. */
export type FaultRates = Readonly<Record<FaultKind, number>>;

export const DEFAULT_RATES: FaultRates = {
  kill: 2,
  stop: 1,
  blackhole: 1,
  reset: 1.5,
  locks: 3,
  'tick-race': 3,
  'producer-kill': 0.5,
  'clock-jump': 0,
};

/** The SDK's fault points the soak arms, with the actions that make sense at each (soak.py's RIPRESA_FAULTS). */
export const KILL_POINTS: readonly string[] = [
  'claim.sent:kill', 'claim.sent:drop_answer',
  'checkpoint.before_write:kill', 'checkpoint.before_write:raise',
  'checkpoint.committed_unanswered:kill', 'checkpoint.committed_unanswered:drop_answer',
  'transaction.before_commit:kill', 'transaction.before_commit:raise',
  'transaction.commit_unanswered:kill', 'transaction.commit_unanswered:drop_answer',
  'renew.answer_lost:drop_answer',
  'complete.before_send:kill', 'complete.before_send:raise',
  'listener.dropped:raise',
  'after_claim:kill', 'after_checkpoint:kill', 'before_sleep:kill', 'after_sleep:kill',
  'before_complete:kill', 'after_complete:kill', 'before_fail:kill', 'after_fail:kill', 'attempt_ended:kill',
];

export interface FaultOptions {
  readonly rates: FaultRates;
  /** The chance a Python worker starts with a fault point armed. */
  readonly killPointShare: number;
  /** The armed point fires at its hit 1 to this. */
  readonly killPointMaxAt: number;
  readonly leaseMs: number;
  /** The first faults go through every kind with a nonzero rate once, in a seeded order. */
  readonly everyKindFirst?: boolean;
}

/** A fault in force from `from` to `to`, on one process (its name) or on all of them (`*`). */
export interface FaultWindow {
  readonly kind: FaultKind;
  target: string;
  readonly from: number;
  to: number;
}

/** Kinds whose fault strikes every worker at once (rows any worker's calls may need, ticks, the clock). */
const GLOBAL: ReadonlySet<FaultKind> = new Set(['locks', 'tick-race', 'clock-jump']);

export interface PlannedFault {
  readonly i: number;
  /** Since the previous fault. */
  readonly waitMs: number;
  readonly kind: FaultKind;
}

/** The i-th fault of the run with `seed`: when, after the previous one, and which kind. */
export function faultPlan(seed: number, i: number, options: Pick<FaultOptions, 'rates' | 'everyKindFirst'>): PlannedFault {
  const kinds = FAULT_KINDS.filter((k) => options.rates[k] > 0);
  const total = kinds.reduce((sum, k) => sum + options.rates[k], 0);
  const rng = new Rng(seed).fork(`fault:${i}`);
  // Exponential gaps: a Poisson process of `total` faults a minute.
  const waitMs = Math.round((-Math.log(1 - rng.next()) * 60_000) / total);
  if (options.everyKindFirst === true && i < kinds.length) {
    return { i, waitMs, kind: new Rng(seed).fork('fault:order').shuffle(kinds)[i] as FaultKind };
  }
  return { i, waitMs, kind: rng.weighted(kinds.map((k) => [k, options.rates[k]] as const)) };
}

export class FaultScheduler {
  readonly #db: TestDb;
  readonly #fleet: Fleet;
  readonly #journal: Journal;
  readonly #options: FaultOptions;
  readonly #seed: number;
  readonly #stop = new AbortController();
  readonly #running = new Set<Promise<void>>();
  /** The faults of the last ten minutes, for attributing what the processes log. */
  readonly #windows: FaultWindow[] = [];
  #loop: Promise<void> | undefined;
  #starts = 0;

  constructor(deps: { db: TestDb; fleet: Fleet; journal: Journal; seed: number }, options: FaultOptions) {
    this.#db = deps.db;
    this.#fleet = deps.fleet;
    this.#journal = deps.journal;
    this.#options = options;
    this.#seed = deps.seed;
    deps.fleet.onStart = (sdk) => this.#arm(sdk);
  }

  /** Whether the database clock jumps (clock-jump has a rate): the catalog's I2 and I4 don't hold then. */
  get clockJumps(): boolean {
    return this.#options.rates['clock-jump'] > 0;
  }

  start(): void {
    this.#loop = this.#run().catch((error: Error) => {
      if (!this.#signal().aborted) this.#journal.violate('faults', `the fault scheduler failed: ${error.message}`, error.stack);
    });
  }

  /** Stops injecting, ends the faults in force (paused workers resume, proxies pass, locks go) and stops arming kill points. */
  async stop(): Promise<void> {
    this.#stop.abort();
    this.#fleet.onStart = () => ({});
    await this.#loop;
    await Promise.allSettled([...this.#running]);
    this.#fleet.heal();
  }

  /**
   * Whether a fault of one of `kinds` was in force on `process` (or on every process) at some time
   * between `lookbackMs` before `at` and `at`.
   */
  struck(process: string, at: number, kinds: readonly FaultKind[], lookbackMs: number): boolean {
    return this.#windows.some(
      (w) => kinds.includes(w.kind) && (w.target === '*' || w.target === process) && w.from <= at && w.to >= at - lookbackMs,
    );
  }

  #window(kind: FaultKind, target: string): FaultWindow {
    const now = Date.now();
    const window: FaultWindow = { kind, target: GLOBAL.has(kind) ? '*' : target, from: now, to: now };
    this.#windows.push(window);
    while (this.#windows.length > 0 && (this.#windows[0] as FaultWindow).to < now - 600_000) this.#windows.shift();
    return window;
  }

  #signal(): AbortSignal {
    return AbortSignal.any([this.#stop.signal, this.#journal.signal]);
  }

  #arm(sdk: Sdk): Record<string, string> {
    if (sdk !== 'py') return {};
    this.#starts += 1;
    const rng = new Rng(this.#seed).fork(`arm:${this.#starts}`);
    if (!rng.bool(this.#options.killPointShare)) return {};
    const point = rng.pick(KILL_POINTS);
    const spec = `${point}@${rng.int(1, this.#options.killPointMaxAt)}`;
    this.#journal.count(`killpoint:${point}`);
    return { RIPRESA_FAULTS: spec };
  }

  async #run(): Promise<void> {
    const signal = this.#signal();
    for (let i = 0; !signal.aborted; i += 1) {
      const fault = faultPlan(this.#seed, i, this.#options);
      await sleep(fault.waitMs, signal);
      if (signal.aborted) return;
      const rng = new Rng(this.#seed).fork(`fault:${i}:do`);
      this.#journal.count(`fault:${fault.kind}`);
      const doing = this.#inject(fault.kind, rng, signal, (target) => this.#window(fault.kind, target)).catch((error: Error) => {
        this.#journal.note(`fault ${fault.kind} #${i}: ${error.message.split('\n')[0]}`);
        this.#journal.count(`fault-error:${fault.kind}`);
      });
      this.#running.add(doing);
      void doing.finally(() => this.#running.delete(doing));
    }
  }

  async #inject(kind: FaultKind, rng: Rng, signal: AbortSignal, open: (target: string) => FaultWindow): Promise<void> {
    const workers = this.#fleet.workers.filter((w) => !w.proc.paused);
    const target = workers.length === 0 ? undefined : rng.pick(workers);
    const window = target === undefined && !GLOBAL.has(kind) && kind !== 'producer-kill' ? undefined : open(target?.name ?? '*');
    try {
      await this.#strike(kind, rng, signal, target, window);
    } finally {
      if (window !== undefined) window.to = Date.now();
    }
  }

  async #strike(kind: FaultKind, rng: Rng, signal: AbortSignal, target: Fleet['workers'][number] | undefined, window: FaultWindow | undefined): Promise<void> {
    const lease = this.#options.leaseMs;
    switch (kind) {
      case 'kill':
        if (target === undefined) return;
        this.#journal.note(`fault: SIGKILL ${target.name}`);
        target.proc.signal('SIGKILL');
        return;
      case 'stop': {
        if (target === undefined) return;
        const ms = Math.round(lease * (0.3 + rng.next() * 1.7));
        this.#journal.note(`fault: SIGSTOP ${target.name} for ${ms} ms`);
        target.stopped = true;
        target.proc.pause();
        await sleep(ms, signal);
        target.proc.resume();
        return;
      }
      case 'blackhole': {
        if (target === undefined) return;
        const direction = rng.pick([undefined, 'to-target', 'from-target'] as const);
        const ms = Math.round(lease * (0.3 + rng.next() * 1.2));
        this.#journal.note(`fault: blackhole ${direction ?? 'both ways'} for ${target.name}, ${ms} ms`);
        target.proxy.blackhole(direction);
        await sleep(ms, signal);
        target.proxy.pass();
        return;
      }
      case 'reset': {
        if (target === undefined) return;
        const ms = rng.int(50, 1_500);
        this.#journal.note(`fault: reset ${target.name}'s connections, ${ms} ms`);
        target.proxy.reset();
        await sleep(ms, signal);
        target.proxy.pass();
        return;
      }
      case 'locks':
        return this.#locks(rng, signal);
      case 'tick-race':
        return this.#tickRace(rng);
      case 'producer-kill': {
        const producers = this.#fleet.producers.filter((p) => p.alive);
        if (producers.length === 0) return;
        const producer = rng.pick(producers);
        if (window !== undefined) window.target = producer.proc.name;
        this.#journal.note(`fault: SIGKILL ${producer.proc.name}`);
        producer.proc.signal('SIGKILL');
        return;
      }
      case 'clock-jump':
        return this.#clockJump(rng);
    }
  }

  async #locks(rng: Rng, signal: AbortSignal): Promise<void> {
    const mode = rng.pick(['update', 'no key update', 'share'] as const);
    const count = rng.int(1, 20);
    const ms = rng.int(100, Math.round(this.#options.leaseMs / 2));
    const session = await this.#session();
    try {
      await session.query('begin');
      // Waiting for rows another session holds is fine, but not for long.
      await session.query("set local lock_timeout = '2s'");
      const { rows } = await session.query(
        `select id from ripresa.tasks where state in ('scheduled', 'ready', 'held', 'running', 'waiting')
          order by random() limit $1 for ${mode}`,
        [count],
      );
      this.#journal.note(`fault: a session holds ${rows.length} task row(s) for ${mode} for ${ms} ms`);
      await sleep(ms, signal);
      await session.query('rollback');
    } finally {
      await session.end().catch(() => {});
    }
  }

  /**
   * A session of the soak's own, straight to the database, ended by its fault (not db.session(),
   * whose sessions the fixture keeps until the test ends: a day of faults would keep thousands).
   */
  async #session(): Promise<pg.Client> {
    const client = new pg.Client({ connectionString: this.#db.directUrl, connectionTimeoutMillis: 10_000, application_name: 'soak-fault' });
    client.on('error', () => {});
    await client.connect();
    return client;
  }

  async #tickRace(rng: Rng): Promise<void> {
    const sessions = rng.int(2, 4);
    const ticks = rng.int(3, 10);
    await Promise.all(
      Array.from({ length: sessions }, async () => {
        const session = await this.#session();
        try {
          for (let i = 0; i < ticks; i += 1) await session.query('select ripresa_v1.tick()');
        } finally {
          await session.end().catch(() => {});
        }
      }),
    );
  }

  async #clockJump(rng: Rng): Promise<void> {
    const ms = Math.round(this.#options.leaseMs * (1 + rng.next() * 2));
    const session = await this.#session();
    try {
      await session.query(
        `select set_config('ripresa.fake_now', to_char((clock_timestamp() + $1::int * interval '1 millisecond') at time zone 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"'), false)`,
        [ms],
      );
      await session.query('select ripresa_v1.tick()');
      this.#journal.note(`fault: a tick ${ms} ms ahead`);
    } finally {
      await session.end().catch(() => {});
    }
  }
}
