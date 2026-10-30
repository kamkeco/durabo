// The durable API handlers use.
//
// Every durable call takes the next sequence number in program order. On replay it returns the
// checkpointed value without running anything; otherwise it runs, checkpoints, and returns the
// value *as stored* (the JSON round trip), so a first run and a replay see exactly the same thing.
// A step's checkpoint is an envelope, {"ok": value} or {"error": {...}} (see step-errors.ts).

import { AsyncLocalStorage } from 'node:async_hooks';

import { messageJson, type SendResult, type SendTarget, type SpawnByNameOptions, type SpawnOptions, spawnRequest, type TaskHandle, targetJson } from './app.ts';
import { isControlFlow, NonRetryableError, RipresaError, StepTimeoutError, ValueProfileError, WaitCancelledError } from './errors.ts';
import { checkDuration, checkFactor, checkInt, checkText, checkTimestamp, encodeJson, type JsonValue, MAX_BATCH } from './profile.ts';
import type { Run, WaitRow } from './run.ts';
import { RECEIVE, SEND, SPAWN, WAIT_TASKS } from './sql.ts';
import { forLog, guard, messageOf, textProp } from './safe.ts';
import { rebuildFailure, recordFailure, Unrebuildable } from './step-errors.ts';

/** In-process retries of a step: `maxAttempts` in all, with growing delays in between. */
export interface StepRetry {
  /** Attempts, the first included (1–1,000). Default 3. */
  readonly maxAttempts?: number;
  /** The delay before the second attempt, in ms. Default 1,000. */
  readonly delayMs?: number;
  /** Each later delay is multiplied by this (1–10; 1 gives fixed delays). Default 2. */
  readonly factor?: number;
  /** The longest delay, in ms. Default 60,000. */
  readonly maxDelayMs?: number;
  /** 0–1: up to this fraction is taken off each delay at random. Default 0. */
  readonly jitter?: number;
}

export interface StepOptions {
  /** Retry failed attempts in this run. Default: one attempt. NonRetryableError is never retried. */
  readonly retry?: StepRetry;
  /** Fails an attempt that runs longer (StepTimeoutError, retried like any failure); its signal aborts. */
  readonly timeoutMs?: number;
}

/** What a step's function gets. */
export interface StepCall {
  /** Aborted when the attempt times out, the lease is lost, cancellation is requested or the worker stops. */
  readonly signal: AbortSignal;
  /** 1 for the first attempt in this run. */
  readonly attempt: number;
  /** `ctx.idempotencyKey(name)` for this step: stable across retries and replays. */
  readonly idempotencyKey: string;
}

export interface SleepOptions {
  /** The operation's name in the history. Default `sleep`. */
  readonly name?: string;
}

/** A child workflow `ctx.spawn` started: a durable handle, the same on every replay. */
export interface Child<R = unknown> {
  readonly taskId: string;
  /**
   * False when the spawn's idempotency key was already held: `taskId` is that task, which is a child
   * of this task (and can be waited for) only if this task spawned it.
   */
  readonly created: boolean;
  /** Carries the result type; never set. */
  readonly __result?: R;
}

/** An error object as the engine stores it: `type`, `message`, and whatever else the SDK kept. */
export interface StoredError {
  readonly type: string;
  readonly message: string;
  readonly [key: string]: unknown;
}

/** A child's final state, recorded once when the wait resolved: later changes don't show. */
export type ChildOutcome<R = unknown> =
  | { readonly taskId: string; readonly state: 'succeeded'; readonly result: R }
  | { readonly taskId: string; readonly state: 'failed'; readonly error: StoredError }
  | { readonly taskId: string; readonly state: 'cancelled'; readonly error: StoredError | null };

/** A wait's timeout passed first (only with `timeoutMs`). */
export interface TimedOut {
  readonly outcome: 'timeout';
}

/** The message a receive took: the engine's outcome envelope. */
export interface Received<T = unknown> {
  readonly outcome: 'value';
  readonly value: T;
}

type ResultOf<C> = C extends Child<infer R> ? R : unknown;

/** Every child is final: their outcomes in the order given. */
export interface AllDone<T extends readonly Child<unknown>[]> {
  readonly outcome: 'value';
  readonly children: { readonly [K in keyof T]: ChildOutcome<ResultOf<T[K]>> };
}

/** The first child to finish (by its final transition, then its position): its outcome and index. */
export interface FirstDone<R = unknown> {
  readonly outcome: 'value';
  readonly index: number;
  readonly child: ChildOutcome<R>;
}

export interface ReceiveOptions {
  /** The operation's name in the history. Default: the topic. */
  readonly name?: string;
  /** On the database clock, from the call; 0 doesn't wait. Default: none. */
  readonly timeoutMs?: number;
}

export interface WaitOptions {
  /** The operation's name in the history. Default `wait`. */
  readonly name?: string;
  /** On the database clock, from the call; 0 doesn't wait. Default: none. */
  readonly timeoutMs?: number;
  /** Cancel the children that aren't final when the timeout passes. Default true. */
  readonly cancelOnTimeout?: boolean;
}

export interface SendOptions {
  /** The operation's name in the history. Default: the topic. */
  readonly name?: string;
}

export interface ContinueAsNewOptions {
  /** The next run's handler version. Default: this run's. */
  readonly handlerVersion?: number;
  /** When the next run starts, on the database clock. Default 0: at once. */
  readonly delayMs?: number;
}

const currentStep = new AsyncLocalStorage<{ readonly run: Run; readonly seq: number; readonly name: string }>();

/** Step names with this prefix are the SDK's own checkpoints; handlers can't use them. */
const RESERVED = 'ripresa:';
/** The step checkpoint ctx.race writes: `{"ok": index of the winner}`. */
const RACE = 'ripresa:race';

export class Context<P = unknown> {
  readonly #run: Run;
  /** Typed without P, so a `Context<P>` still fits where a `Context` is expected. */
  readonly #encode: ((payload: unknown) => unknown) | undefined;

  /** `encode`: the task's payload codec, for continueAsNew. */
  constructor(run: Run, encode?: (payload: P) => unknown) {
    this.#run = run;
    this.#encode = encode as ((payload: unknown) => unknown) | undefined;
  }

  get taskId(): string {
    return this.#run.claimed.taskId;
  }

  get task(): string {
    return this.#run.claimed.task;
  }

  get queue(): string {
    return this.#run.claimed.queue;
  }

  /** The claim number: 1 for the first attempt, and the fencing token. */
  get epoch(): number {
    return this.#run.claimed.epoch;
  }

  /** Failed attempts and lost leases so far. */
  get failures(): number {
    return this.#run.claimed.failures;
  }

  /** The run: 1, then one more after each `continueAsNew` (which starts a fresh history). */
  get run(): number {
    return this.#run.claimed.run;
  }

  get headers(): Readonly<Record<string, string>> {
    return this.#run.claimed.headers;
  }

  /** When this attempt must be done: the earlier of its run and total deadlines, if any. */
  get deadlineAt(): Date | null {
    return this.#run.claimed.deadlineAt;
  }

  /**
   * Aborted once this attempt must stop: the lease is lost or not renewed in time, cancellation
   * was requested, the run suspended, or the worker is stopping. Pass it to fetch() and friends.
   */
  get signal(): AbortSignal {
    return this.#run.controller.signal;
  }

  /** False once this attempt may no longer act (see `signal`). Checks the local deadline itself. */
  get leaseValid(): boolean {
    return this.#run.flow() === null;
  }

  /**
   * Throws the run's control flow (LeaseLost, Cancelled...) unless this attempt still holds its
   * lease by the local deadline. Call it right before an external side effect: after a pause
   * (SIGSTOP, a long GC, a partition) it fails before the effect, not after.
   */
  ensureLease(): void {
    this.#run.check();
  }

  /**
   * A key for an external call, stable across retries and replays of the same step and distinct
   * between repeated steps of the same name and between runs (contract section 6):
   * `<task id>:<seq>:<step>` in run 1, `<task id>:r<run>:<seq>:<step>` once the task continued as
   * new. Inside the step's function it uses the step's own sequence number; outside, the next one.
   */
  idempotencyKey(step: string): string {
    const current = currentStep.getStore();
    const seq = current !== undefined && current.run === this.#run && current.name === step ? current.seq : this.#run.seq;
    return stepKey(this.#run, seq, step);
  }

  /**
   * Runs `fn` once and checkpoints its result; a replay returns the checkpoint without running
   * `fn`. The value goes through JSON (a Date comes back as text), on the first run too. A step
   * that fails for good throws its error, on replay as well once the handler has moved past it
   * (see step-errors.ts: what a replay can't rebuild is a StepError on both runs).
   */
  step<T>(name: string, fn: (call: StepCall) => T | PromiseLike<T>, options: StepOptions = {}): Promise<T> {
    return this.#run.durable('step', () => this.#step(name, fn, options));
  }

  async #step<T>(name: string, fn: (call: StepCall) => T | PromiseLike<T>, options: StepOptions): Promise<T> {
    notInStep(this.#run, 'ctx.step');
    checkText('step name', name, 255);
    if (name.startsWith(RESERVED)) throw new ValueProfileError('step name', `names starting with ${JSON.stringify(RESERVED)} are reserved for the SDK`);
    const retry = stepRetry(options.retry);
    if (options.timeoutMs !== undefined) checkInt('timeoutMs', options.timeoutMs, 1, 2_147_483_647);
    const run = this.#run;
    const { seq, found } = await run.begin('step', name);
    if (found !== undefined) return unwrap<T>(run, seq, name, found.value);
    const key = stepKey(run, seq, name);
    let attempt = 1;
    let value: T;
    for (;;) {
      run.check();
      try {
        value = (await currentStep.run({ run, seq, name }, () => this.#attempt(fn, { attempt, key, timeoutMs: options.timeoutMs }))).value;
        break;
      } catch (err) {
        // Reading the error, to classify it too, may run user code (a Proxy's traps, getters):
        // tracked (re-reviews R3-4, R4-2). A classification that throws makes it a failure.
        if (run.track(() => guard(() => isControlFlow(err), false))) throw err;
        run.check(); // the lease went while the attempt ran: stop here, don't retry
        if (run.track(() => guard(() => err instanceof NonRetryableError, false)) || attempt >= retry.maxAttempts) throw this.#failed(seq, name, err);
        const delay = retry.delay(attempt);
        const failure = run.track(() => forLog(err, run.rt.debugValues));
        run.rt.logger.warn(
          `task ${this.taskId}: step ${JSON.stringify(name)} failed (attempt ${attempt} of ${retry.maxAttempts}): ${failure.text}; retrying in ${delay} ms`,
          { taskId: this.taskId, step: name, stack: failure.stack },
        );
        await abortable(delay, AbortSignal.any([this.signal, run.workSignal]));
        attempt += 1;
      }
    }
    let json: string;
    run.checkLease(); // a step that finished still checkpoints while the attempt ends
    try {
      // A returned object's toJSON and getters are user code: tracked (re-review R3-4).
      json = run.track(() => encodeJson(`step ${JSON.stringify(name)} result`, { ok: value === undefined ? null : value }));
    } catch (err) {
      // A toJSON or a getter may throw anything: classified and read tracked (re-review R4-2).
      const failure = run.track(() => (guard(() => err instanceof ValueProfileError, false) ? new NonRetryableError(messageOf(err), { cause: err }) : err));
      throw this.#failed(seq, name, failure);
    }
    return unwrap<T>(run, seq, name, await run.store(seq, 'step', name, json));
  }

  /**
   * A step failed for good: recorded by seq, checkpointed only if the handler survives it (see
   * Run.flushFailures). Returns what the handler gets: the error itself, or a StepError when a
   * replay couldn't rebuild it.
   */
  #failed(seq: number, name: string, err: unknown): unknown {
    const failure = this.#run.track(() => recordFailure(err)); // reads the error: tracked (re-review R3-4)
    if (failure.inexact !== undefined) {
      this.#run.rt.logger.warn(
        `task ${this.taskId}: step ${JSON.stringify(name)} (seq ${seq}) failed with ${failure.inexact.type}, which a replay can't rebuild: ` +
          `${failure.inexact.why}; the handler gets a StepError instead, on this run and on replays`,
        { taskId: this.taskId, step: name, seq },
      );
    }
    this.#run.failed(seq, name, failure.json, failure.thrown);
    return failure.thrown;
  }

  /** Runs one attempt of a step's function; settles with its value boxed (see Run.invoke). */
  async #attempt<T>(fn: (call: StepCall) => T | PromiseLike<T>, o: { attempt: number; key: string; timeoutMs: number | undefined }): Promise<{ value: T }> {
    const local = new AbortController();
    // The handler's signal, and the attempt's ending (a sleep, the handler settling: Run.workSignal).
    const stop = AbortSignal.any([this.signal, this.#run.workSignal]);
    const signal = AbortSignal.any([stop, local.signal]);
    const races: Array<Promise<never>> = [];
    let timer: NodeJS.Timeout | undefined;
    if (o.timeoutMs !== undefined) {
      const ms = o.timeoutMs;
      races.push(new Promise<never>((_, reject) => {
        timer = setTimeout(() => {
          const err = new StepTimeoutError(`step attempt timed out after ${ms} ms`);
          this.#run.track(() => local.abort(err)); // the signal's listeners are user code
          reject(err);
        }, ms);
      }));
    }
    // A lost lease, a cancellation or a stop ends the step at once, even if fn ignores its signal;
    // fn is still counted as running until it settles (Run.invoke).
    let onAbort: (() => void) | undefined;
    races.push(new Promise<never>((_, reject) => {
      onAbort = () => reject(stop.reason as unknown);
      if (stop.aborted) onAbort();
      else stop.addEventListener('abort', onAbort, { once: true });
    }));
    let work: Promise<{ value: T }> | undefined;
    let settled = false;
    try {
      work = this.#run.invoke(() => fn({ signal, attempt: o.attempt, idempotencyKey: o.key }), true);
      work.then(() => (settled = true), () => (settled = true)); // before the race's own reaction
      return await Promise.race([work, ...races]);
    } finally {
      clearTimeout(timer);
      if (onAbort !== undefined) stop.removeEventListener('abort', onAbort);
      // Its listeners are user code, tracked: the function and the handler may both have settled by
      // now, and nothing else of the run be running (re-review 5's follow-up).
      this.#run.track(() => local.abort(new Error('the step attempt is over')));
      // Given up on while the run goes on (a timeout): it no longer keeps the lease alive (R4).
      if (work !== undefined && !settled && this.#run.halt === null) this.#run.givenUp(work);
    }
  }

  /**
   * Settles like the first of `calls` to settle, chosen once: the winner's index is checkpointed (a
   * step named `ripresa:race`), and a replay waits for that same call, whichever settles first
   * then. Promise.race and Promise.any over durable calls may pick another winner on a replay, so
   * use this instead (Promise.all and Promise.allSettled don't depend on order and are fine).
   * `calls` are promises from this context's durable calls that settle within the attempt (step,
   * race), made before this call; the losers run on and are checkpointed as usual. A sleep
   * (sleep, sleepUntil) suspends the run instead of settling in it, so it can't race: it is
   * refused at the call, before the race takes a seq. To bound a step's time, give it `timeoutMs`.
   */
  race<T extends readonly unknown[] | []>(calls: T): Promise<Awaited<T[number]>> {
    return this.#run.durable('race', () => this.#race(calls) as Promise<Awaited<T[number]>>);
  }

  async #race(calls: readonly unknown[]): Promise<unknown> {
    notInStep(this.#run, 'ctx.race');
    const run = this.#run;
    if (!Array.isArray(calls) || calls.length === 0) throw new ValueProfileError('ctx.race', 'takes a non-empty array of durable calls');
    calls.forEach((call, i) => {
      const kind = run.callKind(call);
      if (kind === undefined) throw new ValueProfileError(`ctx.race calls[${i}]`, 'must be the promise of a durable call of this context (ctx.step, ctx.race)');
      if (kind === 'sleep' || kind === 'wait') {
        // Only calls that settle within the attempt can race (re-review R3-6): a sleep waits for
        // the steps in flight and then suspends the run, so it would hold or repeat the race.
        throw new ValueProfileError(`ctx.race calls[${i}]`, `is a ${kind}, which suspends the run instead of settling in it: race steps (or races), and bound a step with its timeoutMs option`);
      }
      if (kind !== 'step' && kind !== 'race') throw new ValueProfileError(`ctx.race calls[${i}]`, `is a ${kind}: race steps (or races)`);
      if (calls.indexOf(call) !== i) throw new ValueProfileError(`ctx.race calls[${i}]`, `is calls[${calls.indexOf(call)}] again: pass each durable call once`);
    });
    const list = calls as ReadonlyArray<Promise<unknown>>;
    const { seq, found } = await run.begin('step', RACE);
    let stored = found?.value;
    if (found === undefined) {
      const first = await Promise.race(list.map((call, i) => call.then(() => i, () => i)));
      run.check(); // the run stopped while waiting (a suspension, a lost lease): decide nothing
      stored = await run.store(seq, 'step', RACE, JSON.stringify({ ok: first }));
    }
    const ok = typeof stored === 'object' && stored !== null && Object.hasOwn(stored, 'ok') ? (stored as { ok: unknown }).ok : undefined;
    if (typeof ok !== 'number' || !Number.isInteger(ok) || ok < 0) {
      return run.undecodable(`checkpoint ${seq} (step ${JSON.stringify(RACE)})`, new Error('not {"ok": the index of the winner}'));
    }
    if (ok >= list.length) return run.mismatch(seq, 'step', RACE, `the race recorded call ${ok} as its winner, and the code passes ${list.length} calls`);
    return list[ok];
  }

  /** Suspends the run for `ms`, measured by the database clock; it resumes on any worker. */
  sleep(ms: number, options: SleepOptions = {}): Promise<void> {
    return this.#run.durable('sleep', () => this.#sleep(options.name ?? 'sleep', null, checkDuration('sleep ms', ms)));
  }

  /** Suspends the run until `when`: a Date, or ISO 8601 text with an offset or Z. */
  sleepUntil(when: Date | string, options: SleepOptions = {}): Promise<void> {
    return this.#run.durable('sleep', () => this.#sleep(options.name ?? 'sleep', checkTimestamp('sleepUntil', when), null));
  }

  async #sleep(name: string, wakeAt: string | null, delayMs: number | null): Promise<void> {
    notInStep(this.#run, 'ctx.sleep');
    checkText('sleep name', name, 255);
    const run = this.#run;
    const { seq, found } = await run.begin('sleep', name);
    if (found !== undefined) {
      // Replayed: the sleep is over, unless the task runs again before its wake-up (a resumed task).
      const wake = storedWakeMs(found.value);
      // A record without a valid wake time isn't a sleep that ended: quarantine (re-reviews R5, R3-3).
      if (wake === null) return run.undecodable(`checkpoint ${seq} (sleep ${JSON.stringify(name)})`, new Error('not {"wake_at": an ISO 8601 timestamp with a UTC offset or Z}'));
      if (!(wake > run.claimedAtMs)) return;
    }
    // The sleep may end the attempt, and aborts nothing (contract E06 rule 5): once every durable
    // call made before it has settled and been recorded, and no step function runs, the failures the
    // handler survived are checkpointed and the sleep is written. Calls made after it wait for it.
    await run.drain(seq);
    await run.flushFailures();
    await run.suspend(seq, name, wakeAt, delayMs);
  }

  /**
   * Starts a child workflow: created with its checkpoint in one transaction, so a replay gets the
   * same child and never makes another. `task` is a definition of this app (checked payload type,
   * its codec, queue and version, as `enqueue` takes them) or a task's name (another app's or SDK's;
   * queue default: this task's). A `TaskBoundError` (RP003) when this task already has its queue's
   * bound of children that aren't final.
   */
  spawn<P2, R>(task: TaskHandle<P2, R>, payload: P2, options?: SpawnOptions): Promise<Child<R>>;
  spawn<R = unknown>(task: string, payload: unknown, options?: SpawnByNameOptions): Promise<Child<R>>;
  spawn(task: TaskHandle<unknown, unknown> | string, payload: unknown, options: SpawnByNameOptions = {}): Promise<Child<unknown>> {
    return this.#run.durable('spawn', () => this.#spawn(task, payload, options));
  }

  async #spawn(task: TaskHandle<unknown, unknown> | string, payload: unknown, options: SpawnByNameOptions): Promise<Child<unknown>> {
    notInStep(this.#run, 'ctx.spawn');
    const request = spawnRequest(task, payload, options);
    const name = checkText('spawn name', options.name ?? request.task, 255);
    const run = this.#run;
    const { seq, found } = await run.begin('spawn', name);
    if (found !== undefined) {
      return storedChild(found.value) ?? run.undecodable(`checkpoint ${seq} (spawn ${JSON.stringify(name)})`, new Error('not {"task_id": a task id, "created": a boolean}'));
    }
    const row = await run.op(SPAWN, [request.task, request.payload, request.options], seq, 'spawn', name);
    return { taskId: String(row.child_id), created: row.created === true };
  }

  /**
   * Sends a message as a durable operation: a replay doesn't send it again, and returns what the
   * first run's send did. A `TaskBoundError` (RP003) when the target already holds its queue's bound
   * of unconsumed messages.
   */
  send(target: SendTarget, topic: string, payload: unknown, options: SendOptions = {}): Promise<SendResult> {
    return this.#run.durable('send', () => this.#send(target, topic, payload, options));
  }

  async #send(target: SendTarget, topic: string, payload: unknown, options: SendOptions): Promise<SendResult> {
    notInStep(this.#run, 'ctx.send');
    const to = targetJson(target);
    checkText('topic', topic, 255);
    const body = messageJson(payload);
    const name = checkText('send name', options.name ?? topic, 255);
    const run = this.#run;
    const { seq, found } = await run.begin('send', name);
    const value = found !== undefined ? found.value : (await run.op(SEND, [to, topic, body], seq, 'send', name)).value;
    return storedSend(value) ?? run.undecodable(`checkpoint ${seq} (send ${JSON.stringify(name)})`, new Error('not {"task_id": a task id or null, "delivery": a delivery status}'));
  }

  /**
   * Takes the oldest message on `topic`, waiting for one if none is queued: the run suspends (the
   * worker lets go of the task) until a send, the timeout or a cancellation, then replays to here. A
   * call that can't resolve from its checkpoint is made like a sleep: once the durable calls made
   * before it have settled, nothing aborted; a message already queued, or a timeout of 0, resolves
   * at once and the attempt goes on. Durable calls made after it wait for its answer.
   */
  receive<T = unknown>(topic: string, options?: ReceiveOptions & { readonly timeoutMs?: undefined }): Promise<Received<T>>;
  receive<T = unknown>(topic: string, options: ReceiveOptions & { readonly timeoutMs: number }): Promise<Received<T> | TimedOut>;
  /** Options typed as `ReceiveOptions` (forwarded by a helper): the timeout may be there, so may its outcome. */
  receive<T = unknown>(topic: string, options?: ReceiveOptions): Promise<Received<T> | TimedOut>;
  receive(topic: string, options: ReceiveOptions = {}): Promise<Received | TimedOut> {
    return this.#run.durable('wait', () => this.#receive(topic, options));
  }

  async #receive(topic: string, options: ReceiveOptions): Promise<Received | TimedOut> {
    notInStep(this.#run, 'ctx.receive');
    checkText('topic', topic, 255);
    const timeout = options.timeoutMs === undefined ? null : checkDuration('timeoutMs', options.timeoutMs);
    const name = checkText('receive name', options.name ?? topic, 255);
    const run = this.#run;
    const { seq, found } = await run.begin('receive', name);
    const stored = found !== undefined ? found.value : await this.#waitCall(seq, 'receive', name, RECEIVE, [topic, timeout]);
    return this.#outcome(seq, 'receive', name, stored, timeout);
  }

  /** Waits until every child is final; with `timeoutMs`, until then at the latest. */
  waitAll<const T extends readonly Child<unknown>[]>(children: T, options?: WaitOptions & { readonly timeoutMs?: undefined }): Promise<AllDone<T>>;
  waitAll<const T extends readonly Child<unknown>[]>(children: T, options: WaitOptions & { readonly timeoutMs: number }): Promise<AllDone<T> | TimedOut>;
  /** Options typed as `WaitOptions` (forwarded by a helper): the timeout may be there, so may its outcome. */
  waitAll<const T extends readonly Child<unknown>[]>(children: T, options?: WaitOptions): Promise<AllDone<T> | TimedOut>;
  waitAll(children: readonly Child<unknown>[], options: WaitOptions = {}): Promise<unknown> {
    return this.#run.durable('wait', () => this.#waitChildren('all', children, options));
  }

  /** Waits until the first child is final; with `timeoutMs`, until then at the latest. */
  waitFirst<R>(children: ReadonlyArray<Child<R>>, options?: WaitOptions & { readonly timeoutMs?: undefined }): Promise<FirstDone<R>>;
  waitFirst<R>(children: ReadonlyArray<Child<R>>, options: WaitOptions & { readonly timeoutMs: number }): Promise<FirstDone<R> | TimedOut>;
  /** Options typed as `WaitOptions` (forwarded by a helper): the timeout may be there, so may its outcome. */
  waitFirst<R>(children: ReadonlyArray<Child<R>>, options?: WaitOptions): Promise<FirstDone<R> | TimedOut>;
  waitFirst(children: readonly Child<unknown>[], options: WaitOptions = {}): Promise<unknown> {
    return this.#run.durable('wait', () => this.#waitChildren('first', children, options));
  }

  async #waitChildren(mode: 'all' | 'first', children: readonly Child<unknown>[], options: WaitOptions): Promise<unknown> {
    notInStep(this.#run, mode === 'all' ? 'ctx.waitAll' : 'ctx.waitFirst');
    if (!Array.isArray(children) || children.length < 1 || children.length > MAX_BATCH) throw new ValueProfileError('children', `must hold 1 to ${MAX_BATCH} children`);
    const ids = children.map((child, i) => {
      const id = (child as { taskId?: unknown } | null)?.taskId;
      if (typeof id !== 'string' || !UUID.test(id)) throw new ValueProfileError(`children[${i}]`, 'must be a child from ctx.spawn (a taskId)');
      return id.toLowerCase();
    });
    if (new Set(ids).size !== ids.length) throw new ValueProfileError('children', 'must not name a task twice');
    const timeout = options.timeoutMs === undefined ? null : checkDuration('timeoutMs', options.timeoutMs);
    const cancel = options.cancelOnTimeout ?? true;
    if (typeof cancel !== 'boolean') throw new ValueProfileError('cancelOnTimeout', 'must be a boolean');
    const name = checkText('wait name', options.name ?? 'wait', 255);
    const run = this.#run;
    const { seq, found } = await run.begin('wait', name);
    const stored = found !== undefined
      ? found.value
      : await this.#waitCall(seq, 'wait', name, WAIT_TASKS, [ids, mode, timeout, JSON.stringify({ cancel_on_timeout: cancel })]);
    const outcome = await this.#outcome(seq, 'wait', name, stored, timeout);
    if (outcome.outcome === 'timeout') return outcome;
    const what = childWait(outcome.value);
    const where = `checkpoint ${seq} (wait ${JSON.stringify(name)})`;
    if (what === null) return run.undecodable(where, new Error('not a child wait\'s value: {"mode": "all", "count"} or {"mode": "first", "count": 1, "index"}'));
    if (what.mode !== mode) return run.mismatch(seq, 'wait', name, `the history waited for ${what.mode} of its children, the code waits for ${mode}`);
    if (mode === 'all' ? what.count !== ids.length : what.index >= ids.length) {
      return run.mismatch(seq, 'wait', name, `the history recorded ${mode === 'all' ? `${what.count} children` : `child ${what.index} as the first`}, the code waits for ${ids.length}`);
    }
    const rows = await run.waitResults(seq, what.index, what.count);
    if (rows === null) return run.undecodable(`results of the child wait at seq ${seq}`, new Error(`not ${what.count} rows from position ${what.index} on`));
    const outcomes: Array<ChildOutcome<unknown>> = [];
    for (const row of rows) {
      if (row.taskId.toLowerCase() !== ids[row.idx]) return run.mismatch(seq, 'wait', name, `the history recorded task ${row.taskId} at position ${row.idx}, the code passes ${ids[row.idx] ?? 'none'}`);
      const child = childOutcome(row);
      if (child === null) return run.undecodable(`results of the child wait at seq ${seq}`, new Error(`position ${row.idx} isn't a final state with its result or error`));
      outcomes.push(child);
    }
    return mode === 'all' ? { outcome: 'value', children: outcomes } : { outcome: 'value', index: what.index, child: outcomes[0] };
  }

  /**
   * Ends this run and starts the task again with `payload` and an empty history (the attempt counts
   * as succeeded): the way to bound a long-lived workflow. It keeps its id, mailbox, parent and
   * idempotency key; the old run's open children are cancelled. Like a completion, it aborts the
   * attempt's other work and waits for it to settle first. Never returns: it throws `ContinuedAsNew`.
   */
  continueAsNew(payload: P, options: ContinueAsNewOptions = {}): Promise<never> {
    return this.#run.durable('wait', () => this.#continueAsNew(payload, options));
  }

  async #continueAsNew(payload: P, options: ContinueAsNewOptions): Promise<never> {
    notInStep(this.#run, 'ctx.continueAsNew');
    const json = encodeJson('payload', this.#encode === undefined ? payload : this.#encode(payload));
    const opts: Record<string, JsonValue> = {};
    if (options.handlerVersion !== undefined) opts.handler_version = checkInt('options.handlerVersion', options.handlerVersion, 1, 2_147_483_647);
    if (options.delayMs !== undefined) opts.delay_ms = checkDuration('options.delayMs', options.delayMs);
    const run = this.#run;
    run.check();
    await run.suspending('it continues as new');
    await run.flushFailures();
    return run.continueAsNew(json, JSON.stringify(opts));
  }

  /**
   * A wait with no checkpoint at its seq: it may end the attempt, so it's made like a sleep, once the
   * durable calls before it have settled and been recorded (nothing is aborted: Run.drain), and the
   * survived step failures are recorded.
   */
  async #waitCall(seq: number, kind: string, name: string, sql: string, args: unknown[]): Promise<unknown> {
    const run = this.#run;
    await run.drain(seq);
    await run.flushFailures();
    return run.wait(sql, args, seq, kind, name);
  }

  /**
   * A wait's outcome, from the engine or the history: a value or a timeout; a recorded cancellation
   * (the task was cancelled while it waited, then resumed) throws WaitCancelledError. A timeout the
   * code didn't ask for is nondeterminism; anything else, undecodable.
   */
  async #outcome(seq: number, kind: string, name: string, stored: unknown, timeout: number | null): Promise<{ outcome: 'value'; value: unknown } | TimedOut> {
    const run = this.#run;
    const outcome = waitOutcome(stored);
    if (outcome === null) return run.undecodable(`checkpoint ${seq} (${kind} ${JSON.stringify(name)})`, new Error('not a wait outcome: {"outcome": "value", "value"}, {"outcome": "timeout"} or {"outcome": "cancelled"}'));
    if (outcome.outcome === 'cancelled') {
      throw new WaitCancelledError(seq, `task ${this.taskId}: ${kind} ${JSON.stringify(name)} (seq ${seq}) recorded the outcome cancelled: the task was cancelled while it waited`);
    }
    if (outcome.outcome === 'timeout' && timeout === null) return run.mismatch(seq, kind, name, `the history recorded a timeout, the code waits without one`);
    return outcome;
  }
}

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

/**
 * The idempotency key of the durable call at `seq` (contract section 6): `<task id>:<seq>:<name>`
 * in run 1, `<task id>:r<run>:<seq>:<name>` from run 2, so a task that continued as new never
 * repeats an earlier run's key. The `r` keeps the forms apart whatever the name.
 */
function stepKey(run: Run, seq: number, name: string): string {
  const n = run.claimed.run;
  return n > 1 ? `${run.taskId}:r${n}:${seq}:${name}` : `${run.taskId}:${seq}:${name}`;
}

/** A plain object with exactly these own keys. */
function exactly(value: unknown, keys: readonly string[]): value is Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return false;
  const own = Object.keys(value);
  return own.length === keys.length && keys.every((key) => Object.hasOwn(value, key));
}

function isIndex(value: unknown, min: number, max: number): value is number {
  return typeof value === 'number' && Number.isInteger(value) && value >= min && value <= max;
}

/** A spawn checkpoint, as the engine writes it: `{"task_id", "created"}`. */
function storedChild(value: unknown): Child<unknown> | null {
  if (!exactly(value, ['task_id', 'created']) || typeof value.task_id !== 'string' || !UUID.test(value.task_id) || typeof value.created !== 'boolean') return null;
  return { taskId: value.task_id, created: value.created };
}

const DELIVERIES: ReadonlySet<unknown> = new Set(['delivered', 'queued', 'finished', 'not_found']);

/** A send checkpoint: `{"task_id": uuid or null, "delivery"}`. */
function storedSend(value: unknown): SendResult | null {
  if (!exactly(value, ['task_id', 'delivery']) || !DELIVERIES.has(value.delivery)) return null;
  const id = value.task_id;
  if (id !== null && (typeof id !== 'string' || !UUID.test(id))) return null;
  return { taskId: id, delivery: value.delivery as SendResult['delivery'] };
}

/** A receive or wait outcome: exactly the engine's three forms. */
function waitOutcome(value: unknown): { outcome: 'value'; value: unknown } | { outcome: 'timeout' } | { outcome: 'cancelled' } | null {
  if (exactly(value, ['outcome', 'value']) && value.outcome === 'value') return { outcome: 'value', value: value.value };
  if (exactly(value, ['outcome']) && (value.outcome === 'timeout' || value.outcome === 'cancelled')) return { outcome: value.outcome };
  return null;
}

/** A child wait's value: `{"mode": "all", "count"}` or `{"mode": "first", "count": 1, "index"}`. */
function childWait(value: unknown): { mode: 'all' | 'first'; count: number; index: number } | null {
  if (exactly(value, ['mode', 'count']) && value.mode === 'all' && isIndex(value.count, 1, MAX_BATCH)) return { mode: 'all', count: value.count, index: 0 };
  if (exactly(value, ['mode', 'count', 'index']) && value.mode === 'first' && value.count === 1 && isIndex(value.index, 0, MAX_BATCH - 1)) {
    return { mode: 'first', count: 1, index: value.index };
  }
  return null;
}

/** A recorded child: a final state, with its result (succeeded) or error. */
function childOutcome(row: WaitRow): ChildOutcome<unknown> | null {
  if (!UUID.test(row.taskId)) return null;
  switch (row.state) {
    case 'succeeded':
      return { taskId: row.taskId, state: 'succeeded', result: row.result };
    case 'failed':
      return { taskId: row.taskId, state: 'failed', error: row.error as StoredError };
    case 'cancelled':
      return { taskId: row.taskId, state: 'cancelled', error: (row.error ?? null) as StoredError | null };
    default:
      return null;
  }
}

/**
 * The wake time of a stored sleep, in ms, if its value has the engine's form: `{"wake_at": text}` and
 * nothing else, the text an ISO 8601 timestamp with a UTC offset or Z, a real date and time within
 * the value profile (what ripresa.sleep_wake_at accepts). Anything else, `"0"` included (which
 * Date.parse reads as the year 2000), is null.
 */
function storedWakeMs(value: unknown): number | null {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return null;
  const keys = Object.keys(value);
  if (keys.length !== 1 || keys[0] !== 'wake_at') return null;
  try {
    const ms = Date.parse(checkTimestamp('wake_at', (value as { wake_at: unknown }).wake_at));
    return Number.isNaN(ms) ? null : ms;
  } catch {
    return null;
  }
}

/** Durable calls belong to the handler: inside a step's function they would break the replay. */
function notInStep(run: Run, what: string): void {
  if (currentStep.getStore()?.run === run) {
    throw new RipresaError(`${what} can't be called inside a step's function: a replay returns the step's checkpoint without running it`);
  }
}

/**
 * A step's value from its envelope: returns `ok`, throws a recorded `error`, quarantines a record
 * this code can't rebuild (nondeterminism) and anything else (undecodable).
 */
async function unwrap<T>(run: Run, seq: number, name: string, value: unknown): Promise<T> {
  if (typeof value === 'object' && value !== null && !Array.isArray(value)) {
    if (Object.hasOwn(value, 'ok')) return (value as { ok: T }).ok;
    if (Object.hasOwn(value, 'error')) {
      // A registered class's getters (its prototype's name...) run as it's rebuilt: tracked, with
      // what they throw (re-review R4-2).
      const rebuilt = run.track((): { failure: unknown } | { why: string } => {
        try {
          return { failure: rebuildFailure((value as { error: unknown }).error) };
        } catch (err) {
          return { why: (guard(() => err instanceof Unrebuildable, false) ? textProp(err, 'message') : undefined) ?? 'rebuilding it threw' };
        }
      });
      if ('why' in rebuilt) return run.cannotReplay(seq, 'step', name, rebuilt.why);
      throw rebuilt.failure;
    }
  }
  return run.undecodable(`checkpoint ${seq} (step ${JSON.stringify(name)})`, new Error('not a step envelope: {"ok": value} or {"error": {...}}'));
}

function stepRetry(r: StepRetry | undefined): { maxAttempts: number; delay(attempt: number): number } {
  if (r === undefined) return { maxAttempts: 1, delay: () => 0 };
  const maxAttempts = checkInt('retry.maxAttempts', r.maxAttempts ?? 3, 1, 1000);
  const base = checkDuration('retry.delayMs', r.delayMs ?? 1000);
  const factor = checkFactor('retry.factor', r.factor ?? 2, 1, 10);
  const max = checkDuration('retry.maxDelayMs', r.maxDelayMs ?? 60_000);
  const jitter = checkFactor('retry.jitter', r.jitter ?? 0, 0, 1);
  return {
    maxAttempts,
    delay: (attempt) => {
      const full = Math.min(max, base * factor ** (attempt - 1));
      return Math.max(0, Math.round(full - full * jitter * Math.random()));
    },
  };
}

function abortable(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal.aborted) {
      reject(signal.reason as unknown);
      return;
    }
    const onAbort = (): void => {
      clearTimeout(timer);
      reject(signal.reason as unknown);
    };
    const timer = setTimeout(() => {
      signal.removeEventListener('abort', onAbort);
      resolve();
    }, ms);
    signal.addEventListener('abort', onAbort, { once: true });
  });
}
