// Kill points and handler_done for the TypeScript SDK's conformance runner (conformance.ts), seen
// from outside the SDK. The protocol wants them from an observer the SDK offers for testing
// (conformance/runner-protocol.md, "The SDK testing observer"), which the TypeScript SDK doesn't have
// yet. Until it does, this stands in for it at the one place every engine call passes: the query
// method of the SDK's own node-postgres Client, in this process. It sees each ripresa_v1 call the
// SDK makes on its main thread (not the lease thread's renewals, which no kill point needs) with its
// arguments and its answer, and can hold a call before it is sent (before_*) or its answer before
// the SDK reads it (after_*):
//
// - after_claim: each task a claim returned, before the first call of its attempt or its handler's
//   start, whichever comes first (afterClaim), so renewals and the claim's other tasks go on;
// - after_checkpoint: a step's put_checkpoint answered stored or exists;
// - before_sleep and after_sleep (suspended), before_complete and after_complete (ok), before_fail
//   and after_fail: around those calls, except a replayed sleep's repeat (its seq was in the
//   history the attempt loaded);
// - handler_done: once an answer ended the attempt (a terminal status or lease_lost), or once the
//   SDK logged that it gave the attempt up without a call (conformance.ts's logger: done()).
//
// Unlike the observer, a hold here doesn't end when the lease is lost: the held call goes out when
// the suite continues it, and the engine's fence answers it.

import { createRequire } from 'node:module';

import type pgTypes from 'pg';

import type { HandlerOutcome, KillPoint, Protocol } from '../../tests/conformance/runners/protocol.ts';

/**
 * The SDK's own node-postgres, resolved from the SDK's directory as its `import pg from 'pg'` is:
 * the copy whose Client the SDK's connections are made of (e2e has a copy of its own).
 */
export const pg = createRequire(new URL('../../../sdk/typescript/src/index.ts', import.meta.url))('pg') as typeof pgTypes;

/** What the runner knows about the attempt a claim handed it: the observer's and the handler's shared state. */
export interface AttemptState {
  readonly taskId: string;
  readonly epoch: number;
  readonly run: number;
  readonly parentId: string | null;
  /** The seqs of the history the attempt loaded: a sleep at one of them is a replay. */
  readonly loaded: Set<number>;
  /** Each durable call's instruction, by its name: `op`, and the step's name in a group. */
  readonly ops: Map<string, { op: number; name?: string }>;
  /** The complete instruction (or the list's length) once the handler returns. */
  completeOp?: number;
  /** The instruction whose error the handler raises, when there is one. */
  failOp?: number;
  /** The after_claim hold, once the attempt reached it. */
  claimed?: Promise<void>;
  done: boolean;
}

/** The engine calls the observer looks at; every other statement passes untouched. */
const WATCHED = new Set([
  'register_worker', 'claim', 'checkpoints', 'put_checkpoint', 'sleep', 'complete', 'fail', 'quarantine', 'release', 'acknowledge_cancel',
  'receive', 'wait_tasks', 'wait_results', 'continue_as_new', 'spawn', 'send',
]);
const CALL = /ripresa_v1\s*\.\s*"?([a-z_]+)"?\s*\(/;

type Row = Record<string, unknown>;

export class Observer {
  readonly attempts = new Map<string, AttemptState>();
  readonly #protocol: Protocol;
  #registered: () => void = () => {};
  /** Resolves once the worker has registered: it is about to claim. */
  readonly registered = new Promise<void>((resolve) => {
    this.#registered = resolve;
  });

  constructor(protocol: Protocol) {
    this.#protocol = protocol;
    const observer = this;
    const proto = pg.Client.prototype as unknown as { query: (this: pgTypes.Client, ...args: unknown[]) => unknown };
    const original = proto.query;
    proto.query = function (this: pgTypes.Client, config: unknown, values?: unknown, callback?: unknown): unknown {
      const text = typeof config === 'string' ? config : (config as { text?: unknown } | null)?.text;
      const fn = typeof text === 'string' ? CALL.exec(text)?.[1] : undefined;
      const submittable = config !== null && typeof config === 'object' && typeof (config as { submit?: unknown }).submit === 'function';
      if (fn === undefined || !WATCHED.has(fn) || submittable) return original.call(this, config, values, callback);
      const cb = typeof values === 'function' ? values : callback;
      const params = (typeof values === 'function' || values === undefined ? (config as { values?: unknown } | null)?.values : values) as unknown[] | undefined;
      const run = async (): Promise<unknown> => {
        await observer.#before(fn, params ?? []);
        const result = (await (typeof values === 'function' || values === undefined ? original.call(this, config) : original.call(this, config, values))) as pgTypes.QueryResult<Row>;
        await observer.#after(fn, params ?? [], result.rows ?? []);
        return result;
      };
      if (typeof cb === 'function') {
        run().then((r) => (cb as (e: unknown, r?: unknown) => void)(null, r), (e: unknown) => (cb as (e: unknown) => void)(e));
        return undefined;
      }
      return run();
    };
  }

  /** The attempt a lease-owned call belongs to, if it is the one the runner knows for its task. */
  #attempt(fn: string, params: readonly unknown[]): AttemptState | undefined {
    const state = this.attempts.get(String(params[0]));
    // A history read names its task only (task, after_seq, limit): the attempt the runner knows for it.
    if (fn === 'checkpoints') return state;
    return state !== undefined && state.epoch === Number(params[1]) ? state : undefined;
  }

  /**
   * after_claim, held once per attempt before the first thing the attempt does after its claim: its
   * first call, or its handler's start (conformance-handlers.ts). Holding the claim's answer instead
   * would hold every task it returned and their renewals, which the observer never does.
   */
  afterClaim(state: AttemptState): Promise<void> {
    state.claimed ??= this.#hold('after_claim', state);
    return state.claimed;
  }

  #hold(point: KillPoint, state: AttemptState, op?: number, name?: string): Promise<void> {
    return this.#protocol.killPoint(point, { task_id: state.taskId, attempt: state.epoch, ...(op === undefined ? {} : { op }), ...(name === undefined ? {} : { name }) });
  }

  async #before(fn: string, params: readonly unknown[]): Promise<void> {
    const state = this.#attempt(fn, params);
    if (state === undefined || state.done) return;
    await this.afterClaim(state);
    if (fn === 'complete') await this.#hold('before_complete', state, state.completeOp);
    else if (fn === 'fail') await this.#hold('before_fail', state, state.failOp);
    else if (fn === 'sleep' && !state.loaded.has(Number(params[3]))) {
      const name = String(params[4]);
      await this.#hold('before_sleep', state, state.ops.get(name)?.op, name);
    }
  }

  async #after(fn: string, params: readonly unknown[], rows: readonly Row[]): Promise<void> {
    if (fn === 'register_worker') {
      this.#registered();
      return;
    }
    if (fn === 'claim') {
      const claimed = rows.filter((r) => typeof r.task_id === 'string');
      for (const r of claimed) {
        const parent = r.parent_id;
        this.attempts.set(String(r.task_id), {
          taskId: String(r.task_id), epoch: Number(r.epoch), run: Number(r.run ?? 1), parentId: typeof parent === 'string' ? parent : null,
          loaded: new Set(), ops: new Map(), done: false,
        });
      }
      return;
    }
    if (fn === 'checkpoints') {
      const state = this.attempts.get(String(params[0]));
      for (const r of rows) state?.loaded.add(Number(r.seq));
      return;
    }
    const state = this.#attempt(fn, params);
    if (state === undefined || state.done) return;
    const status = String(rows[0]?.status ?? '');
    if (status === 'lease_lost') return this.done(state, 'lease_lost');
    switch (fn) {
      case 'put_checkpoint': {
        if (String(params[4]) !== 'step' || (status !== 'stored' && status !== 'exists')) return;
        const name = String(params[5]);
        const at = state.ops.get(name);
        await this.#hold('after_checkpoint', state, at?.op, name);
        return;
      }
      case 'sleep':
        if (status === 'suspended') {
          const name = String(params[4]);
          if (!state.loaded.has(Number(params[3]))) await this.#hold('after_sleep', state, state.ops.get(name)?.op, name);
          return this.done(state, 'suspended');
        }
        if (status === 'cancelled' || status === 'quarantined') return this.done(state, status);
        return;
      case 'complete':
        if (status !== 'ok') return;
        await this.#hold('after_complete', state, state.completeOp);
        return this.done(state, 'completed');
      case 'fail':
        await this.#hold('after_fail', state, state.failOp);
        return this.done(state, status === 'cancelled' ? 'cancelled' : 'failed');
      case 'quarantine':
        return this.done(state, 'quarantined');
      case 'release':
        return this.done(state, status === 'ok' ? 'released' : 'cancelled');
      case 'acknowledge_cancel':
        return this.done(state, 'cancelled');
      case 'receive': case 'wait_tasks':
        if (status === 'waiting') return this.done(state, 'suspended');
        if (status === 'cancelled' || status === 'quarantined') return this.done(state, status);
        return;
      case 'continue_as_new':
        return this.done(state, status === 'continued' ? 'continued' : 'cancelled');
      case 'spawn': case 'send':
        if (status === 'quarantined') return this.done(state, 'quarantined');
        return;
      default:
        return;
    }
  }

  /**
   * The attempt is over: report handler_done once, on the next turn of the event loop, after the SDK
   * has read the answer that ended it (it sends nothing more for the attempt after such an answer).
   */
  done(state: AttemptState, outcome: HandlerOutcome): void {
    if (state.done) return;
    state.done = true;
    setImmediate(() => this.#protocol.emit({ event: 'handler_done', task_id: state.taskId, attempt: state.epoch, outcome }));
  }
}
