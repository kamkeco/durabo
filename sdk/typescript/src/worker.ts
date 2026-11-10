// The worker: claims tasks, runs handlers, keeps leases (core contract, section 6).
//
// Connections, bounded and fixed: one pool of `poolSize` (default min(concurrency, 4) + 1) on the
// main thread for claims, ticks, checkpoints and transitions, and one in the lease thread.

import { randomUUID } from 'node:crypto';
import { hostname } from 'node:os';

import pg from 'pg';

import type { App, TaskHandle } from './app.ts';
import { clientConfig, isConnectionError, SDK_NAME, SDK_VERSION, workerLimits } from './conn.ts';
import { Context } from './context.ts';
import { isTransient, mapDbError, sqlstate, TRANSIENT_RETRIES, transientDelay } from './dberrors.ts';
import {
  Cancelled, type ControlFlow, isControlFlow, LeaseLost, NonRetryableError, Quarantined, RipresaError, StepError, Suspended, ValueProfileError, WorkerStopping,
} from './errors.ts';
import { Leases } from './lease.ts';
import { exitMarginMs, monoUs, type Reason, type StuckHandler } from './lease-shared.ts';
import { addUserCodeHook, asUserCode, childLogger, describe, type Logger, userLogger } from './log.ts';
import { checkProtocol } from './migrate.ts';
import { checkInt, checkLease, checkName, encodeJson, MAX_BATCH, MAX_ERROR_BYTES } from './profile.ts';
import { acknowledged, errorObject, Run, type Runtime, storedType } from './run.ts';
import { forLog, guard, messageOf, prop, truncate, typeOf } from './safe.ts';
import {
  ACKNOWLEDGE_CANCEL, CLAIM, claimedTask, COMPLETE, FAIL, fence, HEARTBEAT_WORKER, PROTOCOL_RANGE, QUARANTINE, REGISTER_WORKER,
  RELEASE, TICK,
} from './sql.ts';
import { settle, sleep, Wakeup, within } from './util.ts';

export interface WorkerOptions {
  /** The queues to serve. Default: every queue a defined task names. */
  readonly queues?: readonly string[];
  /** Handlers running at once (1–1,000). Free slots are filled with one batch claim. Default 10. */
  readonly concurrency?: number;
  /** How long each claim holds a task (1 s–1 h); renewed every lease / 3. Default 30 s. */
  readonly leaseMs?: number;
  /** The longest idle wait between claims. Default 1,000 ms. */
  readonly pollIntervalMs?: number;
  /** After SIGTERM, how long running handlers get before their leases are released. Default 30 s. */
  readonly shutdownGraceMs?: number;
  /** After an abort, how long a handler gets to settle before the worker stops waiting for it. Default 5 s. */
  readonly abandonAfterMs?: number;
  /** Connections on the main thread. Default min(concurrency, 4) + 1. */
  readonly poolSize?: number;
  readonly workerId?: string;
  /** Stop gracefully on SIGTERM and SIGINT (a second signal skips the grace period). Default true. */
  readonly handleSignals?: boolean;
  /** Checkpoints loaded per page when a run replays. Default 500. */
  readonly checkpointPage?: number;
  /**
   * A handler still running at its local lease deadline after it was aborted (it ignores its
   * AbortSignal, or blocks the event loop) could run alongside the worker that takes the task over.
   * `exit` (the default) ends the process with status 70 from the lease thread first, also when it
   * still runs 1 s after a suspension (the engine let go of the lease); `warn` only
   * logs it, at your risk: external effects then need idempotency keys or fencing tokens.
   */
  readonly stuckHandler?: StuckHandler;
  /**
   * Lets diagnostics carry values: a nondeterminism quarantine records a preview of the checkpoint
   * it met, quarantine reasons quote decoder messages, and logs add a database error's DETAIL, HINT,
   * CONTEXT and query. Off by default, since those may hold payload data. Either way, logs give a
   * handler or step error's type, the first 2,000 bytes of its message and its stack.
   */
  readonly debugValues?: boolean;
  readonly logger?: Logger;
}

interface Slot {
  readonly run: Run;
  done: Promise<void>;
}

export class Worker implements Runtime {
  readonly app: App;
  readonly queues: readonly string[];
  readonly concurrency: number;
  readonly leaseMs: number;
  readonly pollIntervalMs: number;
  readonly shutdownGraceMs: number;
  readonly abandonAfterMs: number;
  readonly poolSize: number;
  readonly workerId: string;
  readonly checkpointPage: number;
  readonly stuckHandler: StuckHandler;
  readonly debugValues: boolean;
  readonly logger: Logger;
  readonly #handleSignals: boolean;
  readonly #caps: Array<{ task: string; version: number }>;
  readonly #running = new Map<string, Slot>();
  readonly #bySlot = new Map<number, Slot>();
  /** Runs over whose code still runs after their abort: the lease thread watches them until it settles. */
  readonly #zombies = new Set<Run>();
  readonly #wake = new Wakeup();
  readonly #force = new Wakeup();
  readonly #tickWake = new Wakeup();
  #pool: pg.Pool | undefined;
  #leases: Leases | undefined;
  #stopping = false;
  #forced = false;
  #started = false;
  #lastTick = 0;

  constructor(app: App, options: WorkerOptions = {}) {
    this.app = app;
    const names = options.queues ?? [...new Set([...app.tasks.values()].map((t) => t.queue))].sort();
    this.queues = (names.length > 0 ? names : ['default']).map((q) => checkName('queue', q));
    this.concurrency = checkInt('concurrency', options.concurrency ?? 10, 1, MAX_BATCH);
    this.leaseMs = checkLease('leaseMs', options.leaseMs ?? 30_000);
    this.pollIntervalMs = Math.max(10, options.pollIntervalMs ?? 1000);
    this.shutdownGraceMs = Math.max(0, options.shutdownGraceMs ?? 30_000);
    this.abandonAfterMs = Math.max(0, options.abandonAfterMs ?? 5_000);
    this.poolSize = checkInt('poolSize', options.poolSize ?? Math.min(this.concurrency, 4) + 1, 1, 100);
    this.workerId = options.workerId ?? randomUUID();
    this.checkpointPage = checkInt('checkpointPage', options.checkpointPage ?? 500, 1, MAX_BATCH);
    this.stuckHandler = options.stuckHandler ?? 'exit';
    if (this.stuckHandler !== 'exit' && this.stuckHandler !== 'warn') throw new ValueProfileError('stuckHandler', 'must be exit or warn');
    this.debugValues = options.debugValues === true;
    this.logger = userLogger(childLogger(options.logger ?? app.logger, 'worker'), asUserCode);
    this.#handleSignals = options.handleSignals ?? true;
    this.#caps = [...app.tasks.values()].map((t) => ({ task: t.name, version: t.version }));
    if (this.#caps.length < 1 || this.#caps.length > MAX_BATCH) {
      throw new ValueProfileError('capabilities', `a worker runs 1 to ${MAX_BATCH} task types, this app has ${this.#caps.length}`);
    }
  }

  /** Requests a graceful stop; a second call skips the grace period. */
  stop(): void {
    if (this.#stopping) {
      if (!this.#forced) {
        this.#forced = true;
        this.logger.warn('second stop request: releasing running tasks now');
        this.#force.wake();
      }
      return;
    }
    this.#stopping = true;
    this.logger.info(`stopping: no more claims; ${this.#running.size} running handlers get ${this.shutdownGraceMs / 1000} s`);
    this.#wake.wake();
  }

  /** Runs until stop(), SIGTERM or SIGINT, then shuts down gracefully. */
  async run(): Promise<void> {
    if (this.#started) throw new Error('a worker runs once');
    this.#started = true;
    const limits = workerLimits(this.leaseMs);
    const pool = new pg.Pool({ ...clientConfig(this.app.url, limits, 'ripresa-worker'), ...this.app.pgConfig, max: this.poolSize });
    pool.on('error', (err) => this.logger.warn(`an idle worker connection failed; it will be replaced: ${describe(err, this.debugValues)}`));
    this.#pool = pool;
    const onSignal = (): void => this.stop();
    let ticker: Promise<void> | undefined;
    const poller = setInterval(() => this.#pollLeases(), 100);
    const unhook = addUserCodeHook((log) => this.#asUserCode(log)); // every logger of the process is user code
    try {
      checkProtocol((await this.fetch<{ min: number; max: number }>(PROTOCOL_RANGE, []))[0]);
      const info = { queues: this.queues, capabilities: this.#caps, sdk: `${SDK_NAME}/${SDK_VERSION}`, host: truncate(hostname() || 'unknown', 255), pid: process.pid };
      await this.fetch(REGISTER_WORKER, [this.workerId, JSON.stringify(info)]);
      this.#leases = new Leases({
        config: { ...clientConfig(this.app.url, limits, 'ripresa-worker-leases'), ...this.app.pgConfig },
        workerId: this.workerId,
        leaseMs: this.leaseMs,
        slots: this.concurrency * 2 + 8,
        logger: this.logger,
        stuckHandler: this.stuckHandler,
        onAbort: (slot, gen, reason) => this.#abort(slot, gen, reason),
        // With every slot waiting for the lease thread's confirmation and no handler left to
        // finish, nothing else wakes a claim loop that saw no free slot (#claimLoop: free <= 0).
        onFreed: () => this.#wake.wake(),
      });
      this.#leases.start();
      if (this.#handleSignals) {
        process.on('SIGTERM', onSignal);
        process.on('SIGINT', onSignal);
      }
      this.logger.info(
        `worker ${this.workerId} started: queues=${this.queues.join(',')} concurrency=${this.concurrency} lease=${this.leaseMs / 1000}s exit-margin=${exitMarginMs(this.leaseMs)}ms connections=${this.poolSize}+1`,
      );
      ticker = this.#tickLoop();
      await this.#claimLoop();
    } finally {
      clearInterval(poller);
      try {
        await this.#shutdown(ticker);
      } finally {
        unhook();
      }
      process.off('SIGTERM', onSignal);
      process.off('SIGINT', onSignal);
    }
  }

  /**
   * Runs one statement on the pool: one engine call, one transaction. Connection failures and
   * statement timeouts are logged and retried, which is safe for every lease-owned call (they are
   * fenced, a repeated checkpoint returns `exists`, and OI-15 returns a finished attempt's recorded
   * response); claims and ticks pass `retries = 0`. A serialization failure or a deadlock aborted
   * the transaction: it is rerun, every call alike (dberrors.ts). Rejected input throws a
   * ValueProfileError.
   */
  async fetch<T extends Record<string, unknown>>(sql: string, params: unknown[], retries = 3): Promise<T[]> {
    const pool = this.#pool;
    if (pool === undefined) throw new Error('the worker is not running');
    let reruns = 0;
    for (let attempt = 0; ; ) {
      try {
        return (await pool.query<T>(sql, params)).rows;
      } catch (err) {
        if (isTransient(err) && reruns < TRANSIENT_RETRIES) {
          reruns += 1;
          const delay = transientDelay(reruns);
          this.logger.warn(`database call aborted (SQLSTATE ${sqlstate(err)}); rerunning it in ${delay} ms, rerun ${reruns} of ${TRANSIENT_RETRIES}`);
          await sleep(delay);
          continue;
        }
        const retryable = isConnectionError(err) || sqlstate(err) === '57014';
        if (!retryable || attempt >= retries) throw mapDbError(err, this.debugValues);
        attempt += 1;
        this.logger.warn(`database call failed (${describe(err, this.debugValues)}); reconnecting, retry ${attempt} of ${retries}`);
        await sleep(200 * attempt);
      }
    }
  }

  // -- claiming ------------------------------------------------------------------------------

  async #claimLoop(): Promise<void> {
    let start = 0;
    let backoff = 0;
    let gaveUp = 0;
    while (!this.#stopping) {
      const free = Math.min(this.concurrency - this.#running.size, this.#leases?.available ?? 0);
      if (free <= 0) {
        await this.#wake.wait(null);
        continue;
      }
      this.#wake.reset();
      let claimed: { count: number; more: boolean; gaveUp: boolean };
      try {
        claimed = await this.#claim(free, start);
        backoff = 0;
      } catch (err) {
        gaveUp = 0; // a failed claim says nothing about heads: the next give-up waits 10 ms again
        backoff = Math.min(Math.max(100, backoff * 2), 5000);
        this.logger.warn(`claim failed: ${describe(err, this.debugValues)}; retrying in ${(backoff / 1000).toFixed(1)} s`);
        await this.#wake.wait(backoff);
        continue;
      }
      start = (start + 1) % this.queues.length;
      // Every slot taken, or the engine says more is ready (a claimed row's `more`, from the hot path;
      // absent before it): claim again at once.
      if (claimed.count >= free || claimed.more) {
        gaveUp = 0;
        continue;
      }
      // A claim gave up at its bound of heads it couldn't take (locked, or held by flow control): there
      // is work it may take soon. Claim again after 10 ms, doubling to 1 s while that repeats, or once
      // a slot frees (STATUS, a claim reports work it couldn't take).
      if (claimed.gaveUp) {
        gaveUp = Math.min(gaveUp === 0 ? 10 : gaveUp * 2, 1000);
        this.logger.debug(`a claim gave up at its bound of heads it couldn't take; claiming again in ${gaveUp} ms`);
        await this.#wake.wait(gaveUp);
        continue;
      }
      gaveUp = 0;
      // Every queue gave fewer than asked, so none has more ready now: tick, then wait for a freed
      // slot, the next due time (on the database clock) or the poll interval.
      await this.#wake.wait(await this.#idleTick());
    }
  }

  /**
   * One claim per queue until the free slots are taken. A row without a task is a claim that took
   * nothing and stopped at its bound of heads it couldn't take: it runs nothing (`gaveUp`).
   */
  async #claim(free: number, start: number): Promise<{ count: number; more: boolean; gaveUp: boolean }> {
    const leases = this.#leases;
    if (leases === undefined) return { count: 0, more: false, gaveUp: false };
    let count = 0;
    let more = false;
    let gaveUp = false;
    for (let i = 0; i < this.queues.length && count < free && !this.#stopping; i += 1) {
      const queue = this.queues[(start + i) % this.queues.length] as string;
      const sentUs = monoUs();
      const rows = await this.fetch<Record<string, unknown>>(CLAIM, [this.workerId, queue, JSON.stringify(this.#caps), free - count, this.leaseMs], 0);
      for (const row of rows) {
        if (row.task_id === null || row.task_id === undefined) {
          gaveUp = true;
          continue;
        }
        count += 1;
        if (row.more === true) more = true;
        const claimed = claimedTask(row);
        const lease = leases.acquire(claimed.taskId, claimed.epoch, claimed.leaseToken, sentUs);
        const expires = row.lease_expires_at instanceof Date ? row.lease_expires_at.getTime() : Number.NaN;
        // The database time the lease was computed from: the claimed row's `now` when the engine
        // reports it (ws/hot-path), otherwise lease_expires_at minus the lease.
        const now = row.now instanceof Date ? row.now.getTime() : Number.NaN;
        const run = new Run(this, claimed, lease, Number.isNaN(now) ? expires - this.leaseMs : now);
        const slot: Slot = { run, done: Promise.resolve() };
        this.#running.set(claimed.taskId, slot);
        this.#bySlot.set(lease.slot, slot);
        slot.done = this.#execute(slot);
      }
    }
    return { count, more, gaveUp };
  }

  async #tick(): Promise<number | null> {
    this.#lastTick = Date.now();
    const rows = await this.fetch<{ due_in_ms: number | null }>(TICK, [this.workerId, 100], 0);
    const dueIn = rows[0]?.due_in_ms;
    return dueIn === null || dueIn === undefined ? null : Number(dueIn);
  }

  async #idleTick(): Promise<number> {
    try {
      const dueIn = await this.#tick();
      const wait = dueIn === null ? this.pollIntervalMs : Math.min(this.pollIntervalMs, Math.max(10, dueIn));
      this.logger.debug(`idle: next item due in ${dueIn === null ? 'never' : `${Math.round(dueIn)} ms`} (database clock); waiting ${Math.round(wait)} ms`);
      return wait;
    } catch (err) {
      this.logger.warn(`tick failed: ${describe(err, this.debugValues)}`);
      return this.pollIntervalMs;
    }
  }

  /** At least one tick a second even when every slot is busy, and a heartbeat every 5 s. */
  async #tickLoop(): Promise<void> {
    let beat = 0;
    while (!this.#stopping) {
      await this.#tickWake.wait(Math.max(50, this.#lastTick + 1000 - Date.now()));
      if (this.#stopping) break;
      try {
        if (Date.now() - this.#lastTick >= 950) await this.#tick();
        if (Date.now() - beat >= 5000) {
          beat = Date.now();
          await this.fetch(HEARTBEAT_WORKER, [this.workerId, false], 0);
        }
      } catch (err) {
        this.#lastTick = Date.now();
        this.logger.warn(`tick or heartbeat failed: ${describe(err, this.debugValues)}`);
      }
    }
  }

  // -- running a handler ---------------------------------------------------------------------

  async #execute(slot: Slot): Promise<void> {
    await Promise.resolve(); // let #claim register the slot first
    const { run } = slot;
    const { claimed } = run;
    const handle = this.app.tasks.get(claimed.task) as TaskHandle<unknown, unknown> | undefined;
    try {
      if (this.#late(run, 'the claim reply was processed')) return;
      if (handle === undefined) {
        await run.quarantine({ type: 'unknown_task', message: `worker ${this.workerId} has no handler for task ${claimed.task}` }, new Quarantined(run.taskId, 'unknown task'));
        return;
      }
      await run.load(0);
      let payload: unknown;
      try {
        // The codec is user code: counted as running, so the lease rules see it (re-review R9).
        payload = (await run.invoke(() => handle.decode(claimed.payload), true)).value;
      } catch (err) {
        // What the decoder threw isn't classified by reading it: its getters or a Proxy's traps would
        // run untracked (re-review R4-2). The run's own flow stops the run, anything else
        // quarantines the task, and undecodable reads the error tracked.
        const flow = run.flow();
        if (flow !== null) throw flow;
        await run.undecodable('payload', err);
      }
      run.check();
      if (this.#late(run, 'the checkpoint prefetch finished')) return; // never start user code late
      this.logger.debug(`task ${run.taskId} (${claimed.task}) started, epoch ${claimed.epoch}`);
      const codec = handle.options.codec;
      const ctx = new Context<unknown>(run, codec === undefined ? undefined : (value) => codec.encode(value));
      const work = run.invoke(() => handle.handler(ctx, payload), false);
      const outcome = await settle(work, run.controller.signal, this.abandonAfterMs);
      // The result is encoded at once: a returned object's toJSON and getters are user code, tracked
      // (re-review R3-4).
      let encoded: { json: string } | { refused: unknown } | undefined;
      if (outcome.ok && run.flow() === null) {
        try {
          encoded = { json: run.track(() => encodeJson('result', (outcome.value as { value: unknown }).value)) };
        } catch (err) {
          encoded = { refused: err };
        }
      }
      // The outcome aborts the attempt's other tracked work (steps the handler didn't wait for) and
      // stops renewing the lease for it; nothing is written until it has settled (STATUS, SDK round
      // 3). If it's still running at the lease deadline, the lease thread ends the process.
      const stillRuns = outcome.abandoned || (await this.#endOthers(run, outcome.ok ? 'its handler returned' : 'its handler threw'));
      if (outcome.abandoned) {
        this.logger.error(
          `task ${run.taskId}: the handler ignored its AbortSignal for ${this.abandonAfterMs} ms; ` +
            (this.stuckHandler === 'exit' ? 'the process will exit (status 70) if it still runs at its lease deadline' : 'it runs on, fenced, with stuckHandler: warn'),
          { taskId: run.taskId, epoch: claimed.epoch },
        );
      }
      run.close();
      const flow = run.flow();
      if (flow !== null) {
        await this.#after(run, flow, stillRuns);
      } else if (!outcome.ok) {
        await this.#fail(run, outcome.error, true);
      } else if (encoded === undefined || 'refused' in encoded) {
        await this.#fail(run, encoded === undefined ? new RipresaError('the result was not encoded') : encoded.refused);
      } else {
        const result = encoded.json;
        await run.checkReplayed(); // returning before the end of its history is nondeterminism
        await run.flushFailures(); // step failures the handler survived are part of its history
        let status: string | null;
        try {
          status = await this.#finish(run, COMPLETE, [result], true);
        } catch (err) {
          // The engine refused the result (22023...): the task fails, not retried (re-review R8).
          await this.#fail(run, err);
          return;
        }
        if (status === 'ok') this.logger.info(`task ${run.taskId} (${claimed.task}) succeeded, epoch ${claimed.epoch}`);
      }
    } catch (err) {
      if (isControlFlow(err)) {
        await this.#after(run, run.halt ?? err);
      } else {
        const e = forLog(err, this.debugValues);
        this.logger.error(`task ${run.taskId}: ${e.text}; its lease will expire`, { taskId: run.taskId, stack: e.stack });
      }
    } finally {
      this.#leases?.release(run.lease);
      this.#running.delete(claimed.taskId);
      this.#bySlot.delete(run.lease.slot);
      if (run.live > 0) {
        this.#zombies.add(run);
        void run.settled().then(() => this.#zombies.delete(run));
      }
      this.#wake.wake();
    }
  }

  /**
   * The handler settled: aborts the attempt's other work and waits until it has settled (see
   * Run.endOthers), or, once it ignored its abort for abandonAfterMs, until the run halts (the lease
   * deadline at the latest). True if user code still runs then: no outcome may be written beside it.
   */
  async #endOthers(run: Run, why: string): Promise<boolean> {
    const quiet = run.endOthers(why);
    if ((await settle(quiet, run.workSignal, this.abandonAfterMs)).abandoned) {
      this.logger.error(
        `task ${run.taskId}: a step's function ignored its AbortSignal for ${this.abandonAfterMs} ms after ${why}; nothing is written while it runs, and ` +
          (this.stuckHandler === 'exit' ? 'the process will exit (status 70) if it still runs at its lease deadline' : 'it runs on, fenced, with stuckHandler: warn'),
        { taskId: run.taskId, epoch: run.claimed.epoch },
      );
      if (run.halt === null) await Promise.race([quiet, run.halted()]);
    }
    return run.live > 0;
  }

  /**
   * True when less than half the lease is left before user code would start (a late claim reply, a
   * slow prefetch, a blocked event loop): the task is dropped without running anything, its lease
   * runs out and the reaper retries it.
   */
  #late(run: Run, what: string): boolean {
    const since = run.lease.sinceRenewedMs();
    const flow = run.flow();
    if (since <= this.leaseMs / 2 && flow === null) return false;
    this.logger.warn(
      `task ${run.taskId}: ${what} ${Math.round(since)} ms after the claim was sent, with less than half the lease left` +
        `${flow === null ? '' : ` (${flow.message})`}; dropping it without running it (the reaper retries it)`,
      { taskId: run.taskId, epoch: run.claimed.epoch },
    );
    run.lease.mark('done');
    return true;
  }

  /**
   * Before a cancellation is acknowledged or the task released, the step failures the handler
   * survived are checkpointed, so a resumed run replays them. False if they couldn't be: the lease
   * went, or the writes failed. The task isn't handed back without its history then (re-review
   * R3-2): its lease runs out instead.
   */
  async #flushHalted(run: Run): Promise<boolean> {
    try {
      await run.flushFailures({ halted: true });
      return true;
    } catch (err) {
      if (isControlFlow(err)) {
        this.logger.warn(`task ${run.taskId}: the lease went before its step failures were checkpointed (${err.message})`, { taskId: run.taskId });
        return false;
      }
      this.logger.error(`task ${run.taskId}: checkpointing its step failures failed (${describe(err, this.debugValues)}); not handing it back without them: its lease will run out`, { taskId: run.taskId });
      return false;
    }
  }

  async #after(run: Run, flow: ControlFlow, abandoned = false): Promise<void> {
    const id = run.taskId;
    if (flow instanceof Suspended) {
      this.logger.debug(`task ${id} suspended: ${flow.message}`);
    } else if (flow instanceof Cancelled && abandoned && !acknowledged.has(flow)) {
      // Acknowledged, it could be resumed and run elsewhere while this code still runs.
      this.logger.error(`task ${id}: cancellation not acknowledged, its code still runs; its lease will run out`, { taskId: id });
    } else if (flow instanceof Cancelled) {
      if (acknowledged.has(flow)) {
        this.logger.info(`task ${id} cancelled`);
      } else if ((await this.#flushHalted(run)) && (await this.#finish(run, ACKNOWLEDGE_CANCEL, [])) === 'cancelled') {
        this.logger.info(`task ${id} cancelled`);
      }
    } else if (flow instanceof WorkerStopping && abandoned) {
      // Released, it could start elsewhere while this handler still runs: let the lease run out.
      this.logger.error(`task ${id}: not released, its handler still runs; its lease will run out`, { taskId: id });
    } else if (flow instanceof WorkerStopping) {
      if (!(await this.#flushHalted(run))) return;
      const status = await this.#finish(run, RELEASE, []);
      if (status === 'ok') this.logger.info(`task ${id} released for another worker (shutdown)`);
      else if (status === 'cancelled') this.logger.info(`task ${id} cancelled while shutting down (a cancellation was pending)`);
    } else if (flow instanceof LeaseLost) {
      this.logger.warn(`task ${id}: attempt ${run.claimed.epoch} abandoned after losing its lease: ${flow.message}`, { taskId: id });
    }
  }

  /**
   * Reports a failure. The step failures the handler survived are checkpointed first, whatever made
   * the attempt fail (re-review R3-2); with `thrown`, `error` is what the handler threw, and a step
   * failure that propagated out of it isn't checkpointed, so a retry runs that step again. If they
   * can't be checkpointed nothing is reported: this throws, and the lease runs out.
   */
  async #fail(run: Run, error: unknown, thrown = false): Promise<void> {
    // Reading the error runs user code (getters, a Proxy's traps): tracked, like the handler, and
    // done before anything is written (re-review R3-4). The log gets its type, bounded message and
    // stack (forLog), never values beyond those.
    const read = run.track(() => {
      let full: { json: string } | { refused: unknown };
      try {
        full = { json: encodeJson('error', errorObject(error), MAX_ERROR_BYTES) };
      } catch (err) {
        full = { refused: err };
      }
      return {
        retryable: !guard(
          () => error instanceof NonRetryableError || error instanceof ValueProfileError || (error instanceof StepError && error.retryable === false),
          false,
        ),
        full,
        minimal: minimalError(error),
        e: forLog(error, this.debugValues),
      };
    });
    await run.flushFailures(thrown ? { except: error } : {});
    const { retryable, e } = read;
    const id = run.taskId;
    const attempt = run.claimed.epoch;
    const report = (json: string): Promise<Array<{ status: string; retry_at: Date | null }>> =>
      run.final(() => this.fetch<{ status: string; retry_at: Date | null }>(FAIL, [...fence(run.claimed), json, retryable]));
    let row: { status: string; retry_at: Date | null } | undefined;
    try {
      try {
        if ('refused' in read.full) throw read.full.refused;
        row = (await report(read.full.json))[0];
      } catch (err) {
        // An error report must never fail: if the engine rejects it, report the bare minimum.
        if (!(err instanceof ValueProfileError) && prop(err, 'code') !== '22023') throw err;
        this.logger.warn(`task ${id}: the error report was rejected (${describe(err, this.debugValues)}); reporting a minimal one`);
        row = (await report(read.minimal))[0];
      }
    } catch (dbErr) {
      this.logger.error(`task ${id} failed (${e.text}) and reporting it failed too: ${forLog(dbErr, this.debugValues).text}; its lease will expire`, { taskId: id, stack: e.stack });
      return;
    }
    const fields = { taskId: id, stack: e.stack };
    const status = row?.status;
    if (status === 'retry_scheduled') {
      this.logger.warn(`task ${id} failed on attempt ${attempt} (${e.text}); retry at ${row?.retry_at?.toISOString() ?? '?'}`, fields);
    } else if (status === 'failed') {
      this.logger.error(`task ${id} failed for good on attempt ${attempt}: ${e.text}`, fields);
    } else if (status === 'cancelled') {
      this.logger.info(`task ${id} failed on attempt ${attempt} (${e.text}) and was cancelled (a cancellation was pending)`, fields);
    } else {
      this.logger.warn(`task ${id} failed on attempt ${attempt} (${e.text}) but the lease was already lost (${String(status)})`, fields);
    }
  }

  /**
   * A final lease-owned call; returns its status, or null when it couldn't be made. With `refusals`,
   * a ValueProfileError (the engine refused an argument) is thrown instead.
   */
  async #finish(run: Run, sql: string, extra: unknown[], refusals = false): Promise<string | null> {
    let status: string | undefined;
    try {
      status = (await run.final(() => this.fetch<{ status: string }>(sql, [...fence(run.claimed), ...extra])))[0]?.status;
    } catch (err) {
      if (refusals && err instanceof ValueProfileError) throw err;
      this.logger.error(`task ${run.taskId}: could not report its outcome: ${describe(err, this.debugValues)}; the lease will expire`);
      return null;
    }
    if (status === 'lease_lost') {
      this.logger.warn(`task ${run.taskId}: the lease was lost before the outcome was recorded (epoch ${run.claimed.epoch})`, { taskId: run.taskId });
    }
    return status ?? null;
  }

  /**
   * Runs a call of the application's logger, from this worker or from anything else in the process
   * (log.ts asUserCode: an App's producer pool, migrate, another worker), as user code (STATUS, user
   * callbacks are user code). It holds up every run while it runs, so it counts as running for each
   * attempt whose lease this worker still holds by its local deadline, like a step function: one
   * still running at that deadline ends the process (70), and none of those attempts' outcomes is
   * written meanwhile. A record made once an attempt's lease is lost, let go or past that deadline
   * only reports the past: it isn't counted for that attempt.
   */
  #asUserCode(log: () => void): void {
    const runs: Run[] = [];
    for (const slot of this.#running.values()) if (slot.run.lease.held()) runs.push(slot.run);
    for (const run of runs) run.enter();
    try {
      log();
    } finally {
      for (const run of runs) run.leave();
    }
  }

  // -- aborting and stopping -----------------------------------------------------------------

  #abort(slot: number, gen: number, _reason: Reason): void {
    const found = this.#bySlot.get(slot);
    if (found !== undefined && found.run.lease.gen === gen) found.run.flow();
  }

  /** The main thread's own look at every lease, in case a message from the lease thread is late. */
  #pollLeases(): void {
    for (const slot of this.#running.values()) slot.run.flow();
  }

  async #shutdown(ticker: Promise<void> | undefined): Promise<void> {
    this.#stopping = true;
    this.#wake.wake();
    const running = [...this.#running.values()];
    if (running.length > 0 && !this.#forced) {
      await within(Promise.race([Promise.allSettled(running.map((s) => s.done)), this.#force.wait(null)]), this.shutdownGraceMs);
    }
    const leftover = [...this.#running.values()];
    for (const slot of leftover) {
      slot.run.lease.mark('stopping');
      slot.run.flow();
    }
    if (leftover.length > 0) await within(Promise.allSettled(leftover.map((s) => s.done)), this.abandonAfterMs + 5_000);
    await this.#awaitStragglers();
    this.#tickWake.wake();
    await ticker;
    try {
      await this.fetch(HEARTBEAT_WORKER, [this.workerId, true], 0);
    } catch (err) {
      this.logger.debug(`final heartbeat failed: ${describe(err, this.debugValues)}`);
    }
    await this.#leases?.stop();
    await this.#pool?.end().catch(() => undefined);
    this.logger.info(`worker ${this.workerId} stopped`);
  }

  /**
   * Code that ignored its abort (its task not released, decision E) keeps the lease thread
   * running: it ends the process (status 70) at that lease's deadline unless the code settles first, so run()
   * never returns while unprotected user code runs. With stuckHandler: warn, the wait ends at the
   * lease deadline, with an error.
   */
  async #awaitStragglers(): Promise<void> {
    const live = new Set<Run>(this.#zombies);
    for (const slot of this.#running.values()) if (slot.run.live > 0) live.add(slot.run);
    if (live.size === 0) return;
    const tasks = [...live].map((r) => r.taskId).join(', ');
    const settled = Promise.all([...live].map((r) => r.settled()));
    if (this.stuckHandler === 'exit') {
      this.logger.error(`stopping: code of task ${tasks} still runs after its abort; the process will exit (status 70) at its lease deadline unless it stops`);
      await settled;
      return;
    }
    this.logger.error(`stopping: code of task ${tasks} still runs after its abort; waiting until its lease deadline (stuckHandler: warn)`);
    await within(settled, this.leaseMs);
    if ([...live].some((r) => r.live > 0)) this.logger.error(`stopped while code of task ${tasks} still runs, unfenced (stuckHandler: warn)`);
  }
}

/** The smallest error report the engine accepts: storable type and message only, read safely. */
function minimalError(error: unknown): string {
  return guard(
    () => JSON.stringify({ type: truncate(storedType(error), 100) || 'Error', message: messageOf(error, 1000) || 'no message', truncated: true }),
    '{"type":"Error","message":"the error could not be read","truncated":true}',
  );
}
