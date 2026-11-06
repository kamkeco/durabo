// The scenario's instructions (conformance/scenario-format.md, "Handlers") mapped onto the TypeScript
// SDK's public API, for the conformance runner (conformance.ts). Each instruction is what a user's
// handler would write: ctx.step with the instruction's body as the step's function, ctx.sleep,
// ctx.spawn, ctx.send, ctx.receive, ctx.waitAll and ctx.waitFirst, ctx.continueAsNew, a thrown error,
// a returned result. Values arrive in the scenario's tagged encoding and are turned into what a
// TypeScript user would hand the SDK (native()).

import {
  type Context, type Handler, isControlFlow, NonRetryableError, registerError, type SendTarget, type SpawnByNameOptions, StepError, StepTimeoutError,
  TaskBoundError, ValueProfileError,
} from '../../../sdk/typescript/src/index.ts';
import { type Instruction, timestampText } from '../../tests/conformance/runners/protocol.ts';
import type { AttemptState } from './conformance-observer.ts';

export interface Runtime {
  emit(event: Record<string, unknown>): void;
  /** A kill point the handler's own code reports, held until the suite continues it, whatever the SDK says meanwhile. */
  hold(point: 'keep_going', state: AttemptState, op: number): Promise<void>;
  /** The handler of a task started, with the payload it got. */
  started(taskId: string, payload: unknown): void;
  killPoint(point: 'before_step' | 'after_effect', state: AttemptState, op: number, name: string): Promise<void>;
  attempt(taskId: string): AttemptState | undefined;
  /** The attempt's after_claim hold, if no call of the attempt reached it first. */
  afterClaim(state: AttemptState): Promise<void>;
}

const MAX_SAFE = BigInt(Number.MAX_SAFE_INTEGER);

/**
 * A value of the tagged encoding as a TypeScript user's value: {"$int"} a number, or a BigInt beyond
 * ±(2^53 − 1), which the SDK refuses; {"$float"} a number (NaN and the infinities too, which it
 * refuses); {"$timestamp"} the ripresa.iso() text the SDKs keep timestamps in values as (STATUS);
 * {"$absent"} an undefined member; {"$object"} its object, keys taken literally.
 */
export function native(value: unknown): unknown {
  if (value === null || typeof value !== 'object') return value;
  if (Array.isArray(value)) return value.map(native);
  const o = value as Record<string, unknown>;
  const keys = Object.keys(o);
  if (keys.length === 1 && keys[0]!.startsWith('$')) {
    const inner = o[keys[0]!];
    switch (keys[0]) {
      case '$int': {
        const n = BigInt(String(inner));
        return n <= MAX_SAFE && n >= -MAX_SAFE ? Number(n) : n;
      }
      case '$float':
        return Number(inner);
      case '$timestamp':
        return timestampText(inner, 'value');
      case '$absent':
        return undefined;
      case '$object':
        return Object.fromEntries(Object.entries(inner as Record<string, unknown>));
      default:
        break;
    }
  }
  return Object.fromEntries(keys.map((k) => [k, native(o[k])]));
}

const camel = (key: string): string => key.replace(/_([a-z])/g, (_, c: string) => c.toUpperCase());

/**
 * The contract's enqueue options (and a spawn's `queue`) as the SDK's EnqueueOptions: camelCase names,
 * retry and deadlines members too; header names untouched. A null member is absent (the contract's
 * reading, and the only way TypeScript says it).
 */
export function enqueueOptions(options: unknown): Record<string, unknown> {
  const out: Record<string, unknown> = {};
  const o = native(options ?? {}) as Record<string, unknown>;
  for (const [k, v] of Object.entries(o)) {
    if (v === null || v === undefined) continue;
    if ((k === 'retry' || k === 'deadlines') && typeof v === 'object' && !Array.isArray(v)) {
      out[camel(k)] = Object.fromEntries(Object.entries(v as Record<string, unknown>).filter(([, x]) => x !== null && x !== undefined).map(([x, y]) => [camel(x), y]));
    } else out[camel(k)] = v;
  }
  return out;
}

/**
 * The scenario's error types as error classes, each serializing as its name; one retryable, one not.
 * Registered with registerError, so a replay rebuilds them, unless the scenario raises the type from
 * a class the SDK can't rebuild (`"rebuildable": false`): those stay unregistered.
 */
const errorClasses = new Map<string, new (message: string) => Error>();

function errorClass(type: string, retryable: boolean, rebuildable = true): new (message: string) => Error {
  const key = `${type}${retryable ? '' : ' (not retryable)'}${rebuildable ? '' : ' (unregistered)'}`;
  let cls = errorClasses.get(key);
  if (cls === undefined) {
    const named = retryable
      ? class extends Error {
        constructor(message: string) {
          super(message);
          this.name = type;
        }
      }
      : class extends NonRetryableError {
        constructor(message: string) {
          super(message);
          this.name = type;
        }
      };
    if (rebuildable) registerError(named, key); // so a recorded failure replays as itself
    cls = named;
    errorClasses.set(key, cls);
  }
  return cls;
}

/** Registers every error type the handlers raise, before any replay needs to rebuild one. */
export function registerErrors(handlers: Record<string, Instruction[]>): void {
  const raised = (ins: Instruction): Array<{ error: unknown; retryable: unknown; rebuildable?: unknown }> => {
    const members = Array.isArray(ins.steps) ? (ins.steps as Instruction[]) : [ins];
    return members.flatMap((m) => {
      const raises = m.raises as { error?: unknown; retryable?: unknown; rebuildable?: unknown } | undefined;
      if (raises?.error !== undefined) return [{ error: raises.error, retryable: raises.retryable, rebuildable: raises.rebuildable }];
      return m.op === 'fail' && m.error !== undefined ? [{ error: m.error, retryable: m.retryable }] : [];
    });
  };
  for (const list of Object.values(handlers)) {
    for (const { error, retryable, rebuildable } of list.flatMap(raised)) errorClass(String((error as { type?: unknown }).type), retryable !== false, rebuildable !== false);
  }
}

function thrown(error: unknown, retryable: boolean, rebuildable = true): Error {
  const e = error as { type: string; message: string };
  return new (errorClass(e.type, retryable, rebuildable))(e.message);
}

/** Whether a `step` instruction catches its failure: `"caught": true`, or what the handler receives. */
function catches(ins: Instruction): boolean {
  return ins.caught === true || (ins.caught !== null && typeof ins.caught === 'object');
}

/**
 * What a caught step failure reached the handler as (runner-protocol.md, `caught`; review B4), in the
 * scenario's language-neutral terms: the SDK's shared type for its own errors, StepError with the
 * original's type for a failure it couldn't rebuild, the class's name otherwise; whether the SDK
 * retries the task for it. Observed only: the handler goes on whatever it got.
 */
function received(error: unknown): Record<string, unknown> {
  const e = error as { name?: unknown; message?: unknown; retryable?: unknown };
  const retryable = !(error instanceof NonRetryableError || error instanceof ValueProfileError || e.retryable === false);
  const message = typeof e.message === 'string' ? e.message : String(error);
  if (error instanceof StepError) return { type: 'StepError', original_type: error.type, message, retryable };
  const shared = error instanceof StepTimeoutError ? 'step_timeout' : error instanceof ValueProfileError ? 'value_profile'
    : error instanceof TaskBoundError ? 'task_bound' : e.name === 'WaitCancelledError' ? 'wait_cancelled' : undefined;
  return { type: shared ?? (typeof e.name === 'string' ? e.name : typeof error), message, retryable };
}

/** A stored error as the scenario's value shows it: its type and message only (STATUS, conformance compares those). */
function errorShape(error: unknown): unknown {
  if (error === null || typeof error !== 'object') return error ?? null;
  const e = error as { type?: unknown; message?: unknown };
  return { ...(e.type === undefined ? {} : { type: e.type }), ...(e.message === undefined ? {} : { message: e.message }) };
}

function childShape(child: { state: string; result?: unknown; error?: unknown }): unknown {
  return child.state === 'succeeded' ? { state: 'succeeded', result: child.result ?? null } : { state: child.state, error: errorShape(child.error) };
}

/** A wait's value in the scenario's shape: {"outcome": "value", "children" | "index" and "child"}, or the timeout. */
function waitShape(outcome: { outcome: string; children?: unknown[]; index?: number; child?: unknown }): unknown {
  if (outcome.outcome !== 'value') return { outcome: outcome.outcome };
  if (outcome.children !== undefined) return { outcome: 'value', children: outcome.children.map((c) => childShape(c as { state: string })) };
  return { outcome: 'value', index: outcome.index, child: childShape(outcome.child as { state: string }) };
}

function applies(ins: Instruction, ctx: Context<unknown>): boolean {
  if (Array.isArray(ins.on_attempts) && !ins.on_attempts.includes(ctx.epoch)) return false;
  return !(Array.isArray(ins.on_runs) && !ins.on_runs.includes(ctx.run));
}

/** Waits until the signal aborts, then throws its reason: a body or a handler that never ends by itself. */
function untilAborted(signal: AbortSignal): Promise<never> {
  return new Promise((_, reject) => {
    if (signal.aborted) reject(signal.reason as Error);
    else signal.addEventListener('abort', () => reject(signal.reason as Error), { once: true });
  });
}

/**
 * A keep_going handler's late durable calls, in order, each caught and ignored, control flow
 * included. Its step's body reports its effect and returns at once, never looking at a signal.
 */
async function keepGoing(ctx: Context<unknown>, ins: Instruction, op: number, rt: Runtime, children: Map<string, string>): Promise<void> {
  const name = String(ins.name ?? 'late');
  const child = ins.child === undefined ? undefined : children.get(String(ins.child));
  const calls: Record<string, () => Promise<unknown>> = {
    step: () => ctx.step(name, async () => {
      rt.emit({ event: 'effect', task_id: ctx.taskId, attempt: ctx.epoch, op, name });
      return 'late';
    }),
    sleep: () => ctx.sleep(1_000, { name }),
    spawn: () => ctx.spawn(ctx.task, null, { name } as SpawnByNameOptions),
    send: () => ctx.send({ taskId: child ?? ctx.taskId }, name, null, { name }),
    receive: () => ctx.receive(name, { name, timeoutMs: 1_000 }),
    wait: () => ctx.waitAll([{ taskId: child ?? ctx.taskId, created: true }], { name }),
    continue_as_new: () => ctx.continueAsNew(null, {}),
  };
  for (const kind of (ins.then as string[] | undefined) ?? ['step', 'sleep']) {
    const call = calls[kind];
    if (call === undefined) throw new Error(`the TypeScript runner has no late ${kind}`);
    try {
      await call();
    } catch {
      // ignored, whatever it is: the handler keeps going
    }
  }
}

/** The handler of one task name: its instruction list run against the SDK's Context. */
export function handlerFor(instructions: readonly Instruction[], rt: Runtime): Handler<unknown, unknown> {
  return async (ctx, payload) => {
    const state = rt.attempt(ctx.taskId);
    if (state === undefined || state.epoch !== ctx.epoch) throw new Error(`the runner has no claim of ${ctx.taskId} at epoch ${ctx.epoch}`);
    await rt.afterClaim(state);
    if (ctx.signal.aborted) throw ctx.signal.reason as Error;
    rt.started(ctx.taskId, payload);
    const values: Array<[string, unknown]> = []; // each durable call's value by name, for "echo": "steps"
    const children = new Map<string, string>(); // each spawn's child id, by the spawn's name
    const attempt = ctx.epoch;
    // A step's function: the stand-in for user code, reporting its kill points and its effect.
    const body = (ins: Instruction, op: number, started?: () => void) => async (call: { signal: AbortSignal }): Promise<unknown> => {
      const name = String(ins.name);
      await rt.killPoint('before_step', state, op, name);
      if (call.signal.aborted) throw call.signal.reason as Error;
      rt.emit({ event: 'effect', task_id: ctx.taskId, attempt, op, name });
      started?.(); // an escaped step's handler goes on now (round 10, item 4)
      // Round 10, item 4: a body that never returns and ignores its abort (contract section 6, item 8):
      // the SDK ends the process (status 70) at the local lease deadline.
      if (ins.stuck === true || (Array.isArray(ins.stuck) && ins.stuck.includes(attempt))) await new Promise<never>(() => {});
      if (ins.hangs === true || (Array.isArray(ins.hangs) && ins.hangs.includes(attempt))) {
        // An escaped body reports after_effect once aborted and settles only when the suite continues
        // it: a script holds it there, to see that nothing ends the attempt meanwhile (round 10, item 4).
        await untilAborted(call.signal).catch(async (error: unknown) => {
          if (started !== undefined) await rt.killPoint('after_effect', state, op, name);
          throw error as Error;
        });
      }
      const raises = ins.raises as { error: unknown; retryable?: boolean; on_attempts?: number[]; rebuildable?: boolean } | undefined;
      const fails = raises !== undefined && (raises.on_attempts === undefined || raises.on_attempts.includes(attempt));
      await rt.killPoint('after_effect', state, op, name);
      if (call.signal.aborted) throw call.signal.reason as Error;
      if (fails) throw thrown(raises.error, raises.retryable !== false, raises.rebuildable !== false);
      if (ins.key === true) {
        // The SDK's idempotency key for this step (contract section 6, item 20), its task id written {task}.
        const key = ctx.idempotencyKey(name);
        return key.startsWith(`${ctx.taskId}:`) ? `{task}${key.slice(ctx.taskId.length)}` : key;
      }
      return native(ins.returns ?? null);
    };
    const stepOptions = (ins: Instruction): { timeoutMs?: number } => (ins.timeout_ms === undefined ? {} : { timeoutMs: native(ins.timeout_ms) as number });
    for (const [op, ins] of instructions.entries()) {
      if (!applies(ins, ctx)) continue;
      const rejected = ins.rejected !== undefined;
      try {
        switch (ins.op) {
          case 'step': {
            const name = String(ins.name);
            state.ops.set(name, { op });
            if (ins.awaited === false) {
              // Round 10, item 4, escaped work: started and never awaited; the handler goes on once the
              // body has started, and the SDK aborts it when the handler settles.
              let started!: () => void;
              const begun = new Promise<void>((resolve) => (started = resolve));
              const escaped = ctx.step(name, body(ins, op, started), stepOptions(ins));
              escaped.catch(() => {}); // aborted when the handler settles: nobody awaits it
              await Promise.race([begun, escaped.then(() => {}, () => {})]);
              break;
            }
            try {
              values.push([name, await ctx.step(name, body(ins, op), stepOptions(ins))]);
            } catch (error) {
              if (isControlFlow(error) || !catches(ins)) throw error;
                rt.emit({ event: 'caught', task_id: ctx.taskId, attempt, op, name, error: received(error) });
            }
            break;
          }
          case 'group': {
            // Steps called at once (Promise.all's way), each taking its seq at the call, in list order.
            const members = ins.steps as Instruction[];
            for (const m of members) state.ops.set(String(m.name), { op, name: String(m.name) });
            const settled = await Promise.allSettled(members.map((m) => ctx.step(String(m.name), body(m, op), stepOptions(m))));
            const failures = settled.flatMap((r) => (r.status === 'rejected' ? [r.reason as unknown] : []));
            if (failures.length > 0) throw failures.find((e) => isControlFlow(e)) ?? failures[0];
            members.forEach((m, k) => values.push([String(m.name), (settled[k] as PromiseFulfilledResult<unknown>).value]));
            break;
          }
          case 'sleep': {
            const name = String(ins.name);
            state.ops.set(name, { op });
            try {
              if (ins.until !== undefined) await ctx.sleepUntil(String(ins.until), { name });
              else await ctx.sleep(native(ins.delay_ms) as number, { name });
            } catch (error) {
              if (!rejected || isControlFlow(error) || !(error instanceof ValueProfileError)) throw error;
              rt.emit({ event: 'op_rejected', task_id: ctx.taskId, attempt, op, error: 'value_profile', message: error.message });
              break;
            }
            if (rejected) rt.emit({ event: 'op_accepted', task_id: ctx.taskId, attempt, op });
            break;
          }
          case 'complete':
            state.completeOp = op;
            if (ins.echo === 'payload') return payload;
            if (ins.echo === 'steps') return Object.fromEntries(values);
            return native(ins.result);
          case 'fail':
            throw thrown(ins.error, ins.retryable !== false);
          case 'block':
            await untilAborted(ctx.signal);
            break;
          case 'keep_going':
            // Review B3: an adversarial handler. It ignores the abort signal and every error, holds
            // until the suite lets it go (more than 1 s after the SDK was told its lease is lost),
            // then makes each durable call of `then`, and returns or raises. The runner checks
            // nothing on the SDK's behalf here: whatever the SDK lets through reaches the wire.
            await rt.hold('keep_going', state, op);
            await keepGoing(ctx, ins, op, rt, children);
            if (ins.ends === 'fail') throw thrown(ins.error, true);
            return native(ins.result ?? null);
          case 'spawn': {
            const name = String(ins.name ?? ins.task);
            state.ops.set(name, { op });
            const options = { ...enqueueOptions(ins.options), ...(ins.name === undefined ? {} : { name }) } as SpawnByNameOptions;
            try {
              const child = await ctx.spawn(String(ins.task), native(ins.payload ?? null), options);
              children.set(name, child.taskId);
              values.push([name, { task_id: child.taskId, created: child.created }]);
            } catch (error) {
              if (!rejected || isControlFlow(error) || !(error instanceof TaskBoundError)) throw error;
              rt.emit({ event: 'op_rejected', task_id: ctx.taskId, attempt, op, error: 'task_bound', bound: error.bound, message: error.message });
              break;
            }
            if (rejected) rt.emit({ event: 'op_accepted', task_id: ctx.taskId, attempt, op });
            break;
          }
          case 'send': {
            const name = String(ins.name ?? ins.topic);
            state.ops.set(name, { op });
            const to = ins.to as unknown;
            const target: SendTarget = to === 'parent' ? { taskId: String(state.parentId) }
              : typeof to === 'object' && to !== null && 'child' in to ? { taskId: String(children.get(String((to as { child: unknown }).child))) }
              : { queue: String((to as { queue: unknown }).queue), idempotencyKey: String((to as { idempotency_key: unknown }).idempotency_key) };
            try {
              const sent = await ctx.send(target, String(ins.topic), native(ins.payload ?? null), ins.name === undefined ? {} : { name });
              values.push([name, { task_id: sent.taskId, delivery: sent.delivery }]);
            } catch (error) {
              if (!rejected || isControlFlow(error) || !(error instanceof TaskBoundError)) throw error;
              rt.emit({ event: 'op_rejected', task_id: ctx.taskId, attempt, op, error: 'task_bound', bound: error.bound, message: error.message });
              break;
            }
            if (rejected) rt.emit({ event: 'op_accepted', task_id: ctx.taskId, attempt, op });
            break;
          }
          case 'receive': {
            const name = String(ins.name ?? ins.topic);
            state.ops.set(name, { op });
            const got = await ctx.receive(String(ins.topic), {
              ...(ins.name === undefined ? {} : { name }), ...(ins.timeout_ms === undefined ? {} : { timeoutMs: native(ins.timeout_ms) as number }),
            });
            values.push([name, got.outcome === 'value' ? { outcome: 'value', value: got.value } : { outcome: got.outcome }]);
            break;
          }
          case 'wait': {
            const name = String(ins.name ?? 'wait');
            state.ops.set(name, { op });
            const handles = (ins.children as unknown[]).map((c) => ({ taskId: String(children.get(String(c))), created: true }));
            const options = {
              ...(ins.name === undefined ? {} : { name }), ...(ins.timeout_ms === undefined ? {} : { timeoutMs: native(ins.timeout_ms) as number }),
              ...(ins.cancel_on_timeout === undefined ? {} : { cancelOnTimeout: ins.cancel_on_timeout as boolean }),
            };
            const outcome = ins.mode === 'first' ? await ctx.waitFirst(handles, options) : await ctx.waitAll(handles, options);
            values.push([name, waitShape(outcome as { outcome: string })]);
            break;
          }
          case 'continue_as_new':
            await ctx.continueAsNew(native(ins.payload ?? null), ins.delay_ms === undefined ? {} : { delayMs: native(ins.delay_ms) as number });
            break;
          default:
            throw new Error(`the TypeScript runner has no ${ins.op}`);
        }
      } catch (error) {
        // The instruction whose error the handler raises: before_fail and after_fail name it.
        if (!isControlFlow(error)) state.failOp = op;
        throw error;
      }
    }
    state.completeOp = instructions.length;
    return null;
  };
}
