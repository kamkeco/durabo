// One attempt of one task: replay state, sequence numbers and the fenced durable calls.
//
// Durable operations get sequence numbers 0, 1, 2... in program order. A checkpoint at `seq` that
// holds another kind or name means the code diverged, and the task is quarantined with the
// difference. Once the run has a `halt` (suspended, cancelled, quarantined, lease lost, stopping),
// every durable call throws it again without running anything.

import type { Lease } from './lease.ts';
import { ABANDONED, IDLE, WORKING } from './lease-shared.ts';
import {
  Abandoned, Cancelled, ContinuedAsNew, type ControlFlow, isControlFlow, LeaseLost, Nondeterminism, Quarantined, RipresaError, SDK_TYPES, Suspended,
  WorkerStopping,
} from './errors.ts';
import type { Logger } from './log.ts';
import { encodeJson, type JsonValue, MAX_ERROR_BYTES, utf8Bytes } from './profile.ts';
import { cleanText, describeThrown, guard, messageOf, prop, textProp, truncate, typeOf } from './safe.ts';
import { CHECKPOINTS, type ClaimedTask, CONTINUE_AS_NEW, fence, PUT_CHECKPOINT, QUARANTINE, SLEEP, WAIT_RESULTS } from './sql.ts';

/** What a run needs from its worker. */
export interface Runtime {
  readonly checkpointPage: number;
  readonly logger: Logger;
  /** Diagnostics may carry checkpoint values and error messages (WorkerOptions.debugValues). */
  readonly debugValues: boolean;
  fetch<T extends Record<string, unknown>>(sql: string, params: unknown[]): Promise<T[]>;
}

export interface Checkpoint {
  readonly seq: number;
  readonly kind: string;
  readonly name: string;
  readonly value: unknown;
}

/** One row a child wait recorded (wait_results): the child's final state as of the resolution. */
export interface WaitRow {
  readonly idx: number;
  readonly taskId: string;
  readonly state: unknown;
  readonly result: unknown;
  readonly error: unknown;
}

/** A step that failed for good: checkpointed only once the handler survives it (see flushFailures). */
interface PendingFailure {
  readonly name: string;
  readonly value: string;
  /** What the handler got: a failure the handler throws on isn't one it survived. */
  readonly thrown: unknown;
  /** The checkpoint write, once a durable call or the completion asked for it. */
  stored?: Promise<void> | undefined;
}

export class Run {
  readonly rt: Runtime;
  readonly claimed: ClaimedTask;
  readonly lease: Lease;
  readonly controller = new AbortController();
  /** The database clock when the task was claimed: lease_expires_at minus the lease. */
  readonly claimedAtMs: number;
  seq = 0;
  halt: ControlFlow | null = null;
  /** Step failures not checkpointed yet, by seq: every one, even from steps that ran together. */
  readonly #failures = new Map<number, PendingFailure>();
  /** Failure checkpoints are written one at a time, in the order they were asked for. */
  #flushing: Promise<void> = Promise.resolve();
  readonly #checkpoints = new Map<number, Checkpoint>();
  #loadedThrough = -1;
  #more = true;
  /** The page being fetched: one at a time, so pages never overlap. */
  #loading: Promise<void> | undefined;
  /** User code of this run that started and hasn't settled: the handler and step functions. */
  #live = 0;
  /** Step functions among them, including attempts the step gave up on (a timeout, an abort). */
  #bodies = 0;
  /** Steps in flight, from their call to their checkpoint. */
  #steps = 0;
  /** Sleeps in flight, from their call until they return or suspend the run. */
  #sleeps = 0;
  /** ctx.race calls in flight: not steps, so a sleep among their calls doesn't wait for them. */
  #races = 0;
  /** The promises durable calls returned, with their kind: ctx.race takes those that settle in the attempt. */
  readonly #calls = new WeakMap<object, CallKind>();
  /** The seq of every durable call in flight, from its seq (begin) until it settles (durable). */
  readonly #open = new Set<number>();
  /**
   * The suspending calls among them (sleep, receive, a child wait): each holds every durable call
   * with a higher seq at its start until it's answered (begin; contract E06 rule 5).
   */
  readonly #holding = new Set<number>();
  /** The durable call whose op runs synchronously now: begin gives it the seq it takes (see durable). */
  #making: { seq: number; readonly suspends: boolean } | null = null;
  /** A drain waits only for step functions given up on: the lease isn't renewed for them (see drain). */
  #stalled = false;
  readonly #waiters: Array<{ readonly ready: () => boolean; readonly resolve: () => void }> = [];
  /** Set when the worker makes the run's final call: no durable call may start after that. */
  #closed = false;
  /** The handler settled: step functions still running were left behind (abandoned). */
  #handlerSettled = false;
  /** Step functions given up on (a timeout) that still run, with the deadline each had then. */
  readonly #givenUp = new Map<object, bigint>();
  /**
   * Set once the attempt is ending (a sleep, the handler settling, a quarantine; STATUS, SDK round
   * 3): its other tracked work was aborted with it, its durable calls and new user code throw it,
   * and the lease isn't renewed for it any more.
   */
  #ending: Abandoned | null = null;
  /**
   * Aborted with #ending: the signal of the work other than the handler (step attempts and their
   * retry delays, with the handler's own signal). Replaced when a sleep turns out over (elapsed).
   */
  #work = new AbortController();
  /** A call that ends the attempt (sleep, quarantine, complete...) is being made: only one at a time. */
  #final = false;
  /**
   * A durable call that failed after taking its seq (RP003, a refusal, a connection failure) left no
   * record there, so a replay would make it again and could take another branch: the attempt makes
   * no durable call after it (see spend). The handler may still return or throw.
   */
  #spent: { readonly seq: number; readonly what: string; readonly err: unknown } | null = null;

  constructor(rt: Runtime, claimed: ClaimedTask, lease: Lease, claimedAtMs: number) {
    this.rt = rt;
    this.claimed = claimed;
    this.lease = lease;
    this.claimedAtMs = claimedAtMs;
  }

  get taskId(): string {
    return this.claimed.taskId;
  }

  /** The control flow that stops this run now, if any: its halt, or what the lease says. */
  flow(): ControlFlow | null {
    if (this.halt !== null) return this.halt;
    const reason = this.lease.state();
    if (reason === null) return null;
    const id = this.taskId;
    let flow: ControlFlow;
    if (reason === 'lost' || reason === 'deadline' || reason === 'done') {
      flow = new LeaseLost(id, `task ${id}: the lease is lost (${reason === 'deadline' ? 'not renewed in time' : reason})`);
    } else if (reason === 'cancel_requested') {
      flow = new Cancelled(id, `task ${id}: cancellation requested`);
    } else {
      flow = new WorkerStopping(id, `task ${id}: the worker is shutting down`);
    }
    this.stop(flow);
    return flow;
  }

  /**
   * Throws the run's control flow, or Abandoned once the attempt is ending. Before every durable
   * call and every piece of user code the run starts.
   */
  check(): void {
    this.checkLease();
    if (this.#ending !== null) throw this.#ending;
  }

  /** Throws the run's control flow, if any: for the piece ending the attempt, and checkpoint writes. */
  checkLease(): void {
    const flow = this.flow();
    if (flow !== null) throw flow;
  }

  /**
   * Sets the halt (the first wins) and fires the handler's AbortSignal. Its listeners, and those of
   * the step signals made from it, are user code: they run tracked (STATUS, abort listeners are user
   * code), however late the abort comes.
   */
  stop(flow: ControlFlow): ControlFlow {
    if (this.halt === null) this.halt = flow;
    this.#publish();
    const halt = this.halt;
    if (!this.controller.signal.aborted) this.track(() => this.controller.abort(halt));
    this.#notify(); // an ending waiting for work to settle stops waiting
    return this.halt;
  }

  /**
   * The attempt is ending (STATUS, SDK round 3): aborts its other tracked work with Abandoned (step
   * functions see their signal fire; durable calls and new user code throw it) and stops renewing
   * the lease for it. Whatever still runs at the lease deadline ends the process (status 70).
   */
  #abandon(why: string): void {
    if (this.#ending !== null) return;
    const ending = new Abandoned(this.taskId, `task ${this.taskId}: ${why}; the work it started is aborted`);
    this.#ending = ending;
    // The handler's own signal is spared: it waits for the ending. The step signals' listeners run
    // tracked, even with no step function left running (see stop).
    this.track(() => this.#work.abort(ending));
    this.#publish();
    this.#notify(); // durable calls held or draining stop waiting
  }

  /** The signal step attempts see besides the handler's: aborted when the attempt ends (#abandon). */
  get workSignal(): AbortSignal {
    return this.#work.signal;
  }

  /**
   * continue_as_new failed without an answer: the attempt goes on under its lease, renewed again,
   * with new durable calls allowed; the work aborted for it stays aborted.
   */
  #resume(): void {
    this.#ending = null;
    this.#work = new AbortController();
    this.#publish();
  }

  /**
   * The handler settled: aborts the attempt's other work (#abandon), and resolves once no user code
   * of the run runs and no durable call is in flight (isQuiet). Then the outcome is written.
   */
  endOthers(why: string): Promise<void> {
    this.#abandon(why);
    return this.#until(() => this.isQuiet);
  }

  /** Resolves once the run has a halt (a lost lease, a cancellation...). */
  halted(): Promise<void> {
    return this.#until(() => this.halt !== null);
  }

  /**
   * continueAsNew ends the run: aborts the attempt's other work (#abandon) and resolves once no step
   * runs or checkpoints and no race is in flight; throws the run's control flow if it halts first.
   * The next run starts a fresh history.
   */
  async suspending(why: string): Promise<void> {
    this.checkLease();
    this.#abandon(why);
    await this.#until(() => this.halt !== null || (this.#steps === 0 && this.#bodies === 0 && this.#races === 0));
    this.checkLease();
  }

  /**
   * Before a suspending call (sleep, receive, a child wait) at `seq` asks the engine (contract E06
   * rule 5): it aborts nothing, and resolves once every durable call with a lower seq has settled
   * (and so been recorded, a failure in #failures) and no step function runs, given-up ones
   * included. Calls with a higher seq are held at their start meanwhile (begin), so none of them
   * runs. Throws the run's control flow, or Abandoned, if the attempt stops or ends first.
   */
  async drain(seq: number): Promise<void> {
    this.check();
    const lower = (): boolean => [...this.#open].some((s) => s < seq);
    const drained = (): boolean => this.#bodies === 0 && !lower();
    try {
      await this.#until(() => {
        if (this.halt !== null || this.#ending !== null || drained()) return true;
        // Left waiting only for step functions given up on (their timeout aborted them): the lease
        // isn't renewed for them, as for any aborted work (section 6, item 8), so this wait ends by
        // the lease deadline at the latest, whatever stuckHandler says.
        const stalled = !lower() && this.#bodies === this.#givenUp.size;
        if (stalled !== this.#stalled) {
          this.#stalled = stalled;
          this.#publish();
        }
        return false;
      });
    } finally {
      this.#stalled = false;
      this.#publish();
    }
    // A call that just failed may be one the handler doesn't survive: its reaction (a rethrow that
    // settles the handler, which ends the attempt) runs in microtasks, before this check.
    await new Promise<void>((resolve) => setImmediate(resolve));
    this.check();
    if (!drained()) await this.drain(seq);
  }

  /** Before a call that ends the attempt: one at a time, the others throw what ended it. */
  #takeFinal(): void {
    if (this.#final) throw this.halt ?? this.#ending ?? new RipresaError(`task ${this.taskId}: the attempt is ending`);
    this.#final = true;
  }

  /**
   * Tells the lease thread what user code runs: none; code the lease is renewed for (the handler,
   * not aborted, and its step functions); or only aborted code, or step functions the settled
   * handler left behind, which the lease isn't renewed for: they have until the current lease
   * deadline to settle, or the process exits (stuckHandler).
   */
  #publish(): void {
    const renewed = this.halt === null && this.#ending === null && !this.#handlerSettled && !this.#stalled;
    this.lease.setRunning(this.#live === 0 ? IDLE : renewed ? WORKING : ABANDONED);
  }

  /**
   * Starts user code (the handler, a step's function) in a microtask of its own, right after a
   * synchronous lease check, and counts it as running until it settles, even once the run gave up
   * on it: while any runs, the lease thread ends the process at the lease deadline (unless
   * stuckHandler is warn) and the lease slot, with its generation, isn't reused. Settles with the
   * value boxed: resolving a promise with the value itself reads its `then` (a getter, a Proxy's
   * trap: user code), so only the first resolution, counted as running, may (re-review R4-2).
   */
  invoke<T>(fn: () => T | PromiseLike<T>, body: boolean): Promise<{ value: T }> {
    return Promise.resolve().then(() => {
      this.check();
      this.#live += 1;
      if (body) this.#bodies += 1;
      this.#publish();
      const leave = (): void => {
        this.#live -= 1;
        if (body) this.#bodies -= 1;
        else this.#handlerSettled = true;
        this.#publish();
        this.#notify();
      };
      let result: Promise<{ value: T }>;
      try {
        result = Promise.resolve(fn()).then((value) => ({ value }));
      } catch (err) {
        leave();
        throw err;
      }
      result.then(leave, leave);
      return result;
    });
  }

  /**
   * Runs user code the SDK invokes synchronously (a result's toJSON, an error's getters while it's
   * recorded or reported), counted as running like invoke (re-review R3-4): if it blocks, the lease
   * thread sees user code run, and ends the process at the lease deadline once it's aborted or
   * abandoned.
   */
  track<T>(fn: () => T): T {
    this.enter();
    try {
      return fn();
    } finally {
      this.leave();
    }
  }

  /**
   * Counts user code that isn't the run's own as running for it until leave(): the application's
   * logger, which blocks every run of the worker while it runs (Worker.asUserCode).
   */
  enter(): void {
    this.#live += 1;
    this.#publish();
  }

  leave(): void {
    this.#live -= 1;
    this.#publish();
    this.#notify();
  }

  /**
   * Runs a durable call (a step, a sleep), counted from the call until it settles (see
   * stepsSettled and quiet). Its promise is observed at once, so a rejection nobody awaits (a step
   * the handler left behind when a sleep suspended the run) can't end the process; a caller who
   * awaits it still gets the rejection.
   */
  durable<T>(kind: CallKind, op: () => Promise<T>): Promise<T> {
    let result: Promise<T>;
    let done = (): void => undefined;
    if (this.#closed) {
      result = Promise.reject(new RipresaError(`task ${this.taskId}: a durable call started after the handler returned; await every durable call inside the handler`));
    } else {
      this.#count(kind, 1);
      // begin, which op calls synchronously, sets call.seq when the call takes its seq.
      const call = { seq: -1, suspends: kind === 'sleep' || kind === 'wait' };
      done = () => {
        this.#count(kind, -1);
        this.#open.delete(call.seq);
        this.#holding.delete(call.seq);
        this.#notify();
      };
      const outer = this.#making;
      this.#making = call;
      try {
        result = op();
      } catch (err) {
        result = Promise.reject(err);
      } finally {
        this.#making = outer;
      }
    }
    result.then(done, done);
    this.#calls.set(result, kind);
    return result;
  }

  #count(kind: CallKind, by: number): void {
    if (kind === 'step' || kind === 'spawn' || kind === 'send') this.#steps += by;
    else if (kind === 'sleep' || kind === 'wait') this.#sleeps += by;
    else this.#races += by;
  }

  /** The kind of durable call of this run that returned the promise `value`; undefined for anything else. */
  callKind(value: unknown): CallKind | undefined {
    return (typeof value === 'object' || typeof value === 'function') && value !== null ? this.#calls.get(value) : undefined;
  }

  /** User code of this run still running (the handler and step functions). */
  get live(): number {
    return this.#live;
  }

  /** Resolves once none of this run's user code runs any more. */
  settled(): Promise<void> {
    return this.#until(() => this.#live === 0);
  }

  /** No user code of this run runs and no durable call is in flight. */
  get isQuiet(): boolean {
    return this.#live === 0 && this.#steps === 0 && this.#sleeps === 0 && this.#races === 0;
  }

  /** Resolves once isQuiet holds. */
  quiet(): Promise<void> {
    return this.#until(() => this.isQuiet);
  }

  /**
   * A step's attempt gave up on its function (a timeout) while the run goes on: the function has
   * until the lease deadline of now to settle, however long the lease is renewed for other work;
   * past it the lease thread ends the process (stuckHandler).
   */
  givenUp(work: Promise<unknown>): void {
    const key = {};
    this.#givenUp.set(key, this.lease.stuckAtUs());
    this.#publishBodies();
    this.#notify(); // a drain left waiting only for given-up functions stops renewing for them
    const done = (): void => {
      this.#givenUp.delete(key);
      this.#publishBodies();
    };
    work.then(done, done);
  }

  #publishBodies(): void {
    let earliest = 0n;
    for (const at of this.#givenUp.values()) if (earliest === 0n || at < earliest) earliest = at;
    this.lease.setBodiesDeadline(earliest);
  }

  /** No step is in flight and no step function runs. */
  get stepsIdle(): boolean {
    return this.#steps === 0 && this.#bodies === 0;
  }

  /** The worker makes the final call: later durable calls fail. */
  close(): void {
    this.#closed = true;
  }

  #until(ready: () => boolean): Promise<void> {
    if (ready()) return Promise.resolve();
    return new Promise((resolve) => this.#waiters.push({ ready, resolve }));
  }

  /** Resolves the waiters that are ready, in the order they started waiting (calls held in begin: seq order). */
  #notify(): void {
    const ready: Array<() => void> = [];
    for (let i = 0; i < this.#waiters.length;) {
      const waiter = this.#waiters[i] as { ready: () => boolean; resolve: () => void };
      if (waiter.ready()) {
        this.#waiters.splice(i, 1);
        ready.push(waiter.resolve);
      } else {
        i += 1;
      }
    }
    for (const resolve of ready) resolve();
  }

  /** Runs a call that ends the lease when it succeeds (see Lease.finishing), one at a time. */
  async final<T>(call: () => Promise<T>): Promise<T> {
    this.#takeFinal();
    const previous = this.lease.finishing();
    try {
      return await call();
    } catch (err) {
      this.lease.restore(previous);
      this.#final = false;
      throw err;
    }
  }

  /**
   * The engine let go of the lease (sleep, quarantine): stop renewing it, then stop the run. Another
   * worker may run the task at once, so user code still running gets SUSPENSION_GRACE_MS to settle.
   */
  ended(flow: ControlFlow): ControlFlow {
    this.lease.mark('done');
    this.lease.startGrace();
    return this.stop(flow);
  }

  /** Loads checkpoint pages, one at a time, until `upto` is covered or there are no more. */
  async load(upto: number): Promise<void> {
    while (this.#more && this.#loadedThrough < upto) {
      this.#loading ??= this.#page().finally(() => {
        this.#loading = undefined;
      });
      await this.#loading;
    }
  }

  async #page(): Promise<void> {
    const page = this.rt.checkpointPage;
    const after = this.#loadedThrough;
    const rows = await this.rt.fetch<{ seq: number; kind: string; name: string; value: unknown }>(CHECKPOINTS, [this.taskId, after, page]);
    for (const row of rows) {
      const seq = Number(row.seq);
      if (!(seq > after)) continue;
      this.#checkpoints.set(seq, { seq, kind: row.kind, name: row.name, value: row.value ?? null });
      this.#loadedThrough = Math.max(this.#loadedThrough, seq);
    }
    if (rows.length < page) this.#more = false;
    this.rt.logger.debug(`task ${this.taskId}: loaded ${rows.length} checkpoints after seq ${after}`);
  }

  /**
   * Takes the next sequence number for a durable call, synchronously at the call, so calls started
   * together (Promise.all) are numbered in program order; returns the checkpoint to replay, if any.
   * A suspending call in flight with a lower seq holds the call here until it's answered: if it
   * suspends the attempt, the call throws without running anything (contract E06 rule 5). Then the
   * step failures the handler survived to make this call are checkpointed: it moved past them, so a
   * replay must see the same failures rather than run the steps again.
   */
  async begin(kind: string, name: string): Promise<{ seq: number; found: Checkpoint | undefined }> {
    this.check();
    this.#checkSpent();
    const seq = this.seq;
    this.seq += 1;
    const call = this.#making;
    if (call !== null && call.seq < 0) {
      call.seq = seq;
      this.#open.add(seq);
      if (call.suspends) this.#holding.add(seq);
    }
    await this.#until(() => this.halt !== null || this.#ending !== null || ![...this.#holding].some((s) => s < seq));
    this.check();
    this.#checkSpent();
    await this.flushFailures();
    if (seq > this.#loadedThrough) await this.load(seq);
    this.check(); // the lease may have gone during the round trips
    const found = this.#checkpoints.get(seq);
    this.#checkpoints.delete(seq); // replayed once: keep only what's still ahead
    if (found !== undefined && (found.kind !== kind || found.name !== name)) {
      await this.diverged(seq, kind, name, { kind: found.kind, name: found.name }, found.value);
    }
    return { seq, found };
  }

  /** Throws once a durable call failed without a record (#spent): no durable call may follow it. */
  #checkSpent(): void {
    if (this.#spent === null) return;
    const { seq, what, err } = this.#spent;
    throw new RipresaError(
      `task ${this.taskId}: ${what} at seq ${seq} failed without a record (${describeThrown(err, 300, this.rt.debugValues)}); this attempt can make no durable call after it`,
      { cause: err },
    );
  }

  /** A step failed for good: kept, by seq, until the handler survives it (see flushFailures). */
  failed(seq: number, name: string, value: string, thrown: unknown): void {
    this.#failures.set(seq, { name, value, thrown });
  }

  /** True once no step failure waits to be checkpointed. */
  get flushed(): boolean {
    return this.#failures.size === 0;
  }

  /**
   * Checkpoints every step failure recorded so far, in seq order, one write at a time: called
   * synchronously by the next durable call, and before the sleep, completion, failure, release or
   * acknowledged cancellation is written, so the handler survived them. A failure that propagates
   * out of the handler (`except`, what it threw) is never checkpointed, so a retry of the task runs
   * the step again. `halted`: the run was cancelled or is stopping, and its lease still holds.
   */
  async flushFailures(options: { except?: unknown; halted?: boolean } = {}): Promise<void> {
    const writes: Array<Promise<void>> = [];
    for (const seq of [...this.#failures.keys()].sort((a, b) => a - b)) {
      const failure = this.#failures.get(seq) as PendingFailure;
      if (Object.hasOwn(options, 'except') && failure.thrown === options.except) continue;
      if (failure.stored === undefined) {
        const write = this.#flushing.catch(() => undefined).then(async () => {
          await this.store(seq, 'step', failure.name, failure.value, options.halted === true);
          this.#failures.delete(seq);
        });
        failure.stored = write;
        write.catch(() => {
          failure.stored = undefined; // the next call tries again
        });
        this.#flushing = write;
      }
      writes.push(failure.stored);
    }
    await Promise.all(writes);
  }

  /**
   * Writes the checkpoint for `seq` (JSON text); returns the value that won (the first write wins).
   * `halted`: also after a cancellation or a stop, while the lease still holds (see flushFailures).
   */
  async store(seq: number, kind: string, name: string, json: string, halted = false): Promise<unknown> {
    // A step that finished still checkpoints while the attempt ends: what it did is recorded.
    if (!halted || !(this.halt instanceof Cancelled || this.halt instanceof WorkerStopping)) this.checkLease();
    else if (this.lease.state() === 'lost' || this.lease.state() === 'deadline' || this.lease.state() === 'done') throw this.halt;
    const rows = await this.rt.fetch<{ status: string; value: unknown }>(PUT_CHECKPOINT, [...fence(this.claimed), seq, kind, name, json]);
    const row = rows[0];
    switch (row?.status) {
      case 'stored':
        // As jsonb stores it (its key order too), as a replay reads it; an envelope is never null.
        // Without it, read the row back: the sent text has another key order (re-review R6).
        return row.value ?? (await this.#readBack(seq));
      case 'exists':
        return row.value ?? null;
      case 'conflict':
        return this.diverged(seq, kind, name, null, row.value);
      case 'quarantined':
        // The checkpoint stored at seq fails its kind's schema: the engine quarantined the task and
        // released the lease. Stop like any quarantine; the other work is aborted (stop).
        this.rt.logger.error(`task ${this.taskId} quarantined by the engine: the checkpoint at seq ${seq} is corrupt`, { taskId: this.taskId, epoch: this.claimed.epoch });
        throw this.ended(new Quarantined(this.taskId, `task ${this.taskId}: the checkpoint at seq ${seq} is corrupt`));
      case 'lease_lost':
        return this.lose('put_checkpoint');
      default:
        throw new RipresaError(`put_checkpoint returned ${String(row?.status)}`);
    }
  }

  /** The value of the checkpoint at `seq`, as jsonb stores it. */
  async #readBack(seq: number): Promise<unknown> {
    const rows = await this.rt.fetch<{ seq: number; value: unknown }>(CHECKPOINTS, [this.taskId, seq - 1, 1]);
    const row = rows[0];
    if (row === undefined || Number(row.seq) !== seq || row.value === null || row.value === undefined) {
      throw new RipresaError(`task ${this.taskId}: put_checkpoint stored seq ${seq} without returning it, and it can't be read back`);
    }
    return row.value;
  }

  /**
   * Durable sleep, once drained (see drain): the engine writes the checkpoint, schedules the task and
   * drops the lease. Returns only when the engine answers `elapsed`: a replayed sleep whose wake time
   * has come is over, and the attempt goes on (its work was never aborted).
   */
  async suspend(seq: number, name: string, wakeAt: string | null, delayMs: number | null): Promise<void> {
    this.check();
    this.#takeFinal();
    const previous = this.lease.finishing();
    let rows: Array<{ status: string; wake_at: Date | null }>;
    try {
      rows = await this.rt.fetch<{ status: string; wake_at: Date | null }>(SLEEP, [...fence(this.claimed), seq, name, wakeAt, delayMs]);
    } catch (err) {
      this.lease.restore(previous);
      this.#final = false;
      throw err;
    }
    const row = rows[0];
    const id = this.taskId;
    switch (row?.status) {
      case 'suspended':
        throw this.ended(new Suspended(id, `task ${id} sleeps until ${row.wake_at?.toISOString() ?? '?'}`));
      case 'elapsed':
        this.lease.restore(previous);
        this.#final = false;
        this.rt.logger.info(`task ${id}: sleep ${JSON.stringify(name)} at seq ${seq} is over (the engine says it woke at ${row.wake_at?.toISOString() ?? '?'})`, { taskId: id });
        return;
      case 'cancelled': {
        const flow = new Cancelled(id, `task ${id}: cancelled instead of sleeping (a cancellation was pending)`);
        acknowledged.add(flow);
        throw this.ended(flow);
      }
      case 'conflict':
        this.lease.restore(previous);
        this.#final = false;
        return this.diverged(seq, 'sleep', name, null);
      case 'quarantined': // the checkpoint at seq is this sleep's but isn't a valid sleep: the engine quarantined the task
        this.rt.logger.error(`task ${id} quarantined by the engine: the sleep checkpoint at seq ${seq} is corrupt`, { taskId: id, epoch: this.claimed.epoch });
        throw this.ended(new Quarantined(id, `task ${id}: the sleep checkpoint at seq ${seq} is corrupt`));
      case 'lease_lost':
        return this.lose('sleep');
      default:
        throw new RipresaError(`sleep returned ${String(row?.status)}`);
    }
  }

  /** A durable call failed after taking `seq`, without a record: no durable call may follow (#spent). */
  spend(seq: number, what: string, err: unknown): void {
    if (this.#spent === null && !isControlFlow(err)) this.#spent = { seq, what, err };
  }

  /**
   * A durable call that keeps the lease (spawn, send): its row once the engine stored the operation
   * or found it stored (`exists`). `conflict` is nondeterminism; `quarantined` (a corrupt checkpoint
   * at seq) and `lease_lost` stop the run. An error leaves seq without a record (spend).
   */
  async op(sql: string, args: unknown[], seq: number, kind: string, name: string): Promise<Record<string, unknown>> {
    this.checkLease();
    let row: Record<string, unknown> | undefined;
    try {
      row = (await this.rt.fetch<Record<string, unknown>>(sql, [...fence(this.claimed), seq, name, ...args]))[0];
    } catch (err) {
      this.spend(seq, `${kind} ${JSON.stringify(name)}`, err);
      throw err;
    }
    switch (row?.status) {
      case 'stored':
      case 'exists':
        return row;
      case 'conflict':
        return this.diverged(seq, kind, name, null);
      case 'quarantined':
        throw this.#corrupt(seq, kind);
      case 'lease_lost':
        return this.lose(kind);
      default:
        throw new RipresaError(`${kind} returned ${String(row?.status)}`);
    }
  }

  /**
   * A wait (receive, wait_tasks), made like a sleep once drained (see drain): `waiting` ends the
   * attempt (Suspended); `resolved` (a message queued, children done, a timeout of 0) and `exists`
   * return the outcome, and the attempt goes on under its lease, as after a sleep's `elapsed`, with
   * the calls held meanwhile. `cancelled`: the engine cancelled the task instead.
   */
  async wait(sql: string, args: unknown[], seq: number, kind: string, name: string): Promise<unknown> {
    this.check();
    this.#takeFinal();
    const previous = this.lease.finishing();
    let row: { status: string; outcome: unknown; deadline_at: unknown } | undefined;
    try {
      row = (await this.rt.fetch<{ status: string; outcome: unknown; deadline_at: unknown }>(sql, [...fence(this.claimed), seq, name, ...args]))[0];
    } catch (err) {
      this.lease.restore(previous);
      this.#final = false;
      this.spend(seq, `${kind} ${JSON.stringify(name)}`, err);
      throw err;
    }
    const id = this.taskId;
    switch (row?.status) {
      case 'resolved':
      case 'exists':
        this.lease.restore(previous);
        this.#final = false;
        return row.outcome ?? null;
      case 'waiting': {
        const until = row.deadline_at instanceof Date ? `, until ${row.deadline_at.toISOString()} at the latest` : '';
        throw this.ended(new Suspended(id, `task ${id} waits (${kind} ${JSON.stringify(name)} at seq ${seq}${until})`));
      }
      case 'cancelled': {
        const flow = new Cancelled(id, `task ${id}: cancelled instead of waiting (a cancellation was pending)`);
        acknowledged.add(flow);
        throw this.ended(flow);
      }
      case 'conflict':
        this.lease.restore(previous);
        this.#final = false;
        return this.diverged(seq, kind, name, null);
      case 'quarantined':
        throw this.#corrupt(seq, kind);
      case 'lease_lost':
        return this.lose(kind);
      default:
        throw new RipresaError(`${kind} returned ${String(row?.status)}`);
    }
  }

  /** continue_as_new, once the attempt's other work has settled: it always ends the run. */
  async continueAsNew(payload: string, options: string): Promise<never> {
    this.checkLease();
    this.#takeFinal();
    const previous = this.lease.finishing();
    let row: { status: string; run_at: unknown } | undefined;
    try {
      row = (await this.rt.fetch<{ status: string; run_at: unknown }>(CONTINUE_AS_NEW, [...fence(this.claimed), payload, options]))[0];
    } catch (err) {
      this.lease.restore(previous);
      this.#final = false;
      this.#resume();
      throw err;
    }
    const id = this.taskId;
    switch (row?.status) {
      case 'continued': {
        const from = row.run_at instanceof Date ? `, its next run from ${row.run_at.toISOString()}` : '';
        throw this.ended(new ContinuedAsNew(id, `task ${id} continued as new${from}`));
      }
      case 'cancelled': {
        const flow = new Cancelled(id, `task ${id}: cancelled instead of continuing as new (a cancellation was pending)`);
        acknowledged.add(flow);
        throw this.ended(flow);
      }
      case 'lease_lost':
        return this.lose('continue_as_new');
      default:
        throw new RipresaError(`continue_as_new returned ${String(row?.status)}`);
    }
  }

  /**
   * The rows the child wait at `seq` recorded, read without the lease in pages of checkpointPage:
   * `count` rows from idx `from` on, each the next idx. Null when the rows don't match that.
   */
  async waitResults(seq: number, from: number, count: number): Promise<WaitRow[] | null> {
    const out: WaitRow[] = [];
    let after = from - 1;
    while (out.length < count) {
      const limit = Math.min(this.rt.checkpointPage, count - out.length);
      const rows = await this.rt.fetch<Record<string, unknown>>(WAIT_RESULTS, [this.taskId, seq, after, limit]);
      this.rt.logger.debug(`task ${this.taskId}: loaded ${rows.length} results of the child wait at seq ${seq} after idx ${after}`);
      if (rows.length === 0) return null;
      for (const row of rows) {
        const idx = Number(row.idx);
        if (idx !== after + 1 || out.length >= count) return null;
        out.push({ idx, taskId: String(row.task_id), state: row.state, result: row.result ?? null, error: row.error ?? null });
        after = idx;
      }
    }
    return out;
  }

  /** The engine quarantined the task: the checkpoint stored at seq fails its kind's schema. */
  #corrupt(seq: number, kind: string): ControlFlow {
    this.rt.logger.error(`task ${this.taskId} quarantined by the engine: the ${kind} checkpoint at seq ${seq} is corrupt`, { taskId: this.taskId, epoch: this.claimed.epoch });
    return this.ended(new Quarantined(this.taskId, `task ${this.taskId}: the ${kind} checkpoint at seq ${seq} is corrupt`));
  }

  lose(where: string): never {
    this.lease.mark('lost');
    this.rt.logger.warn(`task ${this.taskId}: ${where} found the lease lost (epoch ${this.claimed.epoch})`, { taskId: this.taskId });
    throw this.stop(new LeaseLost(this.taskId, `task ${this.taskId}: the lease is lost (${where})`));
  }

  /**
   * Decision C: a handler that returns while recorded checkpoints remain unreplayed diverged from
   * its history, so the task is quarantined instead of completed. Looks one page past the last seq
   * the handler used, so a history longer than the pages loaded so far counts too.
   */
  async checkReplayed(): Promise<void> {
    await this.load(this.seq);
    let left: Checkpoint | undefined;
    for (const c of this.#checkpoints.values()) if (left === undefined || c.seq < left.seq) left = c;
    if (left === undefined) return;
    const message = `replay diverged at seq ${left.seq}: the handler returned, the history has ${left.kind} ${JSON.stringify(left.name)} there and later`;
    const recorded: Record<string, unknown> = { kind: left.kind, name: left.name };
    if (this.rt.debugValues) recorded.value = preview(left.value);
    await this.quarantine({ type: 'nondeterminism', message, seq: left.seq, replayed: { kind: 'return' }, recorded }, new Nondeterminism(this.taskId, message));
  }

  /** A recorded failure this code can't rebuild (its class isn't registered now): nondeterminism. */
  async cannotReplay(seq: number, kind: string, name: string, why: string): Promise<never> {
    return this.mismatch(seq, kind, name, `can't rebuild the failure recorded for ${kind} ${JSON.stringify(name)}: ${why}`);
  }

  /** The history at `seq` doesn't fit what the code does there now: nondeterminism, with `what`. */
  async mismatch(seq: number, kind: string, name: string, what: string): Promise<never> {
    const message = `replay diverged at seq ${seq}: ${what}`;
    return this.quarantine({ type: 'nondeterminism', message, seq, replayed: { kind, name } }, new Nondeterminism(this.taskId, message));
  }

  /**
   * Nondeterminism: quarantine the task with the difference, then unwind. The reason and the log
   * name seq, kind and name only (decision B); `debugValues` adds a preview of the recorded value.
   */
  async diverged(seq: number, kind: string, name: string, recorded: { kind: string; name: string } | null, value?: unknown): Promise<never> {
    const history = recorded === null ? 'another operation there' : `${recorded.kind} ${JSON.stringify(recorded.name)}`;
    const message = truncate(`replay diverged at seq ${seq}: the code ran ${kind} ${JSON.stringify(name)}, the history has ${history}`, 4000);
    const reason: Record<string, unknown> = { type: 'nondeterminism', message, seq, replayed: { kind, name } };
    if (recorded !== null) reason.recorded = { ...recorded };
    if (this.rt.debugValues && value !== undefined) reason.recorded = { ...(recorded ?? {}), value: preview(value) };
    return this.quarantine(reason, new Nondeterminism(this.taskId, message));
  }

  /** A payload or checkpoint this code can't decode: quarantine this task alone. */
  async undecodable(what: string, err: unknown): Promise<never> {
    // The decoder's message may quote the payload: only with debugValues. Reading what a decoder
    // threw runs its getters or a Proxy's traps, user code: tracked (re-review R4-2).
    const message = this.track(() => truncate(`can't decode the ${what}: ${this.rt.debugValues ? describeThrown(err, 2000) : typeOf(err)}`, 4000));
    return this.quarantine({ type: 'undecodable_checkpoint', message }, new Quarantined(this.taskId, message));
  }

  async quarantine(reason: Record<string, unknown>, flow: Quarantined): Promise<never> {
    // A quarantine ends the attempt: step functions still running are aborted and settle first.
    this.checkLease();
    this.#abandon('it is quarantined');
    await this.#until(() => this.halt !== null || this.#bodies === 0);
    this.checkLease();
    this.rt.logger.error(`task ${this.taskId} quarantined: ${String(reason.message)}`, { taskId: this.taskId, epoch: this.claimed.epoch });
    const json = encodeJson('quarantine reason', sanitize(reason), MAX_ERROR_BYTES);
    const rows = await this.final(() => this.rt.fetch<{ status: string }>(QUARANTINE, [...fence(this.claimed), json]));
    if (rows[0]?.status === 'lease_lost') this.lose('quarantine');
    throw this.ended(flow);
  }
}

/**
 * What a durable call is: a step, a spawn or a send (which settle in the attempt, counted as steps),
 * a sleep or a wait (receive, a child wait, continueAsNew: they may suspend the run instead), a race.
 */
export type CallKind = 'step' | 'sleep' | 'race' | 'spawn' | 'send' | 'wait';

/** Control flow whose acknowledgement already happened (sleep returned `cancelled`). */
export const acknowledged = new WeakSet<ControlFlow>();

/**
 * The `type` an error is stored with: the shared snake_case type for the errors the SDK makes
 * (STATUS, SDK round 3: `value_profile`, `step_timeout`), the name for any other error, user
 * subclasses of those included.
 */
export function storedType(err: unknown): string {
  const proto = guard(() => (typeof err === 'object' && err !== null ? (Object.getPrototypeOf(err) as unknown) : undefined), undefined);
  return (proto !== undefined && SDK_TYPES.get(proto as object)) || typeOf(err);
}

/** A checkpoint value small enough for a quarantine reason. */
export function preview(value: unknown, limit = 2000): unknown {
  const text = JSON.stringify(value) ?? 'null';
  return text.length <= limit ? value : `${text.slice(0, limit)}…`;
}

export { cleanText, truncate };

function sanitize(value: Record<string, unknown>): Record<string, unknown> {
  return JSON.parse(JSON.stringify(value, (_k, v: unknown) => (typeof v === 'string' ? cleanText(v) : v))) as Record<string, unknown>;
}

/**
 * The engine's error object for anything thrown: `type`, `message`, and as much of the stack and
 * cause as fits in `limit` bytes, with every string made storable. Never throws, even for an error
 * whose getters or proxy traps throw: each read is guarded and falls back to static text.
 */
export function errorObject(err: unknown, limit = MAX_ERROR_BYTES - 4096): { [key: string]: JsonValue } {
  const type = storedType(err) || 'Error';
  const out: { [key: string]: JsonValue } = { type, message: messageOf(err, 8000) || type };
  const cause = prop(err, 'cause');
  if (cause !== undefined) out.cause = describeThrown(cause, 2000);
  const stack = textProp(err, 'stack');
  if (stack !== undefined) {
    const room = limit - utf8Bytes(JSON.stringify(out)) - 64;
    if (room > 0) out.stack = truncate(cleanText(stack), room);
  }
  return out;
}
