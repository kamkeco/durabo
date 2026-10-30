// The durable API handlers use.
//
// Every durable call takes the next sequence number in program order. On replay it returns the
// checkpointed value without running anything; otherwise it runs, checkpoints, and returns the
// value *as stored* (the JSON round trip), so a first run and a replay see exactly the same thing.
// A step's checkpoint is an envelope, {"ok": value} or {"error": {...}} (see step-errors.ts).

import { AsyncLocalStorage } from 'node:async_hooks';

import { isControlFlow, NonRetryableError, RipresaError, StepTimeoutError, ValueProfileError } from './errors.ts';
import { checkDuration, checkFactor, checkInt, checkText, checkTimestamp, encodeJson } from './profile.ts';
import type { Run } from './run.ts';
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

const currentStep = new AsyncLocalStorage<{ readonly run: Run; readonly seq: number; readonly name: string }>();

/** Step names with this prefix are the SDK's own checkpoints; handlers can't use them. */
const RESERVED = 'ripresa:';
/** The step checkpoint ctx.race writes: `{"ok": index of the winner}`. */
const RACE = 'ripresa:race';

export class Context {
  readonly #run: Run;

  constructor(run: Run) {
    this.#run = run;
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
   * between repeated steps of the same name: `<task id>:<seq>:<step>`. Inside the step's function
   * it uses the step's own sequence number; outside, the next one.
   */
  idempotencyKey(step: string): string {
    const current = currentStep.getStore();
    const seq = current !== undefined && current.run === this.#run && current.name === step ? current.seq : this.#run.seq;
    return `${this.taskId}:${seq}:${step}`;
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
    const key = `${this.taskId}:${seq}:${name}`;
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
      if (kind !== 'step' && kind !== 'race') {
        // Only calls that settle within the attempt can race (re-review R3-6): a sleep waits for
        // the steps in flight and then suspends the run, so it would hold or repeat the race.
        throw new ValueProfileError(`ctx.race calls[${i}]`, `is a ${kind}, which suspends the run instead of settling in it: race steps (or races), and bound a step with its timeoutMs option`);
      }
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
    // The sleep ends the attempt (STATUS, SDK round 3): steps still running (not awaited, or given
    // up on after a timeout) are aborted, and once they've settled the failures the handler survived
    // are checkpointed and the sleep is written; a replay runs the aborted steps again.
    await run.suspending(`sleep ${JSON.stringify(name)} (seq ${seq}) suspends it`);
    await run.flushFailures();
    await run.suspend(seq, name, wakeAt, delayMs);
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
