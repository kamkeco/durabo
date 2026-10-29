// What the worker's main thread and its lease thread share: the state of every lease slot in a
// SharedArrayBuffer, and the messages they exchange.
//
// Each slot has one Int32 word, `(generation << 3) | state`, changed only with compare-and-swap so
// neither thread can overwrite a newer state or another generation's, and one BigInt64 holding
// when the lease was last renewed: the monotonic time (process.hrtime, the same clock in every
// thread) at which the claim or the last successful renew was *sent*, so the local deadline errs
// early. The main thread reads both synchronously before every durable call, which works even
// while messages from the lease thread wait behind a handler that blocked the event loop.

export const FREE = 0;
export const ACTIVE = 1;
export const CANCEL_REQUESTED = 2;
export const LOST = 3;
export const DEADLINE = 4;
export const STOPPING = 5;
export const DONE = 6;
/** The run is making its final call (complete, fail, sleep...): still renewed, a `lost` is expected. */
export const FINISHING = 7;
export type SlotState = 0 | 1 | 2 | 3 | 4 | 5 | 6 | 7;

/** Why a lease can no longer be used. */
export type Reason = 'cancel_requested' | 'lost' | 'deadline' | 'stopping' | 'done';

export const REASON_OF: Readonly<Record<number, Reason | null>> = {
  [FREE]: 'done',
  [ACTIVE]: null,
  [CANCEL_REQUESTED]: 'cancel_requested',
  [LOST]: 'lost',
  [DEADLINE]: 'deadline',
  [STOPPING]: 'stopping',
  [DONE]: 'done',
  [FINISHING]: null,
};

/** States from which each state may be entered. Lost and deadline are final until done. */
export const ENTERED_FROM: Readonly<Record<number, readonly number[]>> = {
  [CANCEL_REQUESTED]: [ACTIVE],
  [LOST]: [ACTIVE, CANCEL_REQUESTED],
  [DEADLINE]: [ACTIVE, CANCEL_REQUESTED],
  [STOPPING]: [ACTIVE, CANCEL_REQUESTED],
  [FINISHING]: [ACTIVE, CANCEL_REQUESTED, STOPPING],
  [DONE]: [ACTIVE, CANCEL_REQUESTED, LOST, DEADLINE, STOPPING, FINISHING],
};

/** States whose lease is still renewed. */
export function renewable(state: number): boolean {
  return state === ACTIVE || state === CANCEL_REQUESTED || state === STOPPING || state === FINISHING;
}

/** States the local deadline applies to. */
export function watched(state: number): boolean {
  return state === ACTIVE || state === CANCEL_REQUESTED;
}

export function word(gen: number, state: number): number {
  return ((gen & 0x0fffffff) << 3) | state;
}

export function genOf(w: number): number {
  return (w >>> 3) & 0x0fffffff;
}

export function stateOf(w: number): number {
  return w & 7;
}

/** Monotonic milliseconds, the same clock in every thread of the process. */
export function monoMs(): number {
  return Number(process.hrtime.bigint() / 1000n) / 1000;
}

/** No user code of the slot's run runs. */
export const IDLE = 0;
/** User code runs that the lease is renewed for: the handler, not aborted, and its step functions. */
export const WORKING = 1;
/** Only aborted user code runs, or step functions a settled handler left behind: never renewed for. */
export const ABANDONED = 2;

export interface SharedLeases {
  readonly words: Int32Array;
  /** IDLE, WORKING or ABANDONED: user code runs until its promise settles, even once given up on. */
  readonly running: Int32Array;
  readonly renewed: BigInt64Array;
  /** Monotonic microseconds by which user code must have settled once the engine let go of the lease (a suspension); 0 if none. */
  readonly grace: BigInt64Array;
  /** Monotonic microseconds by which step functions given up on (a timeout) must have settled; 0 if none runs. */
  readonly bodies: BigInt64Array;
}

export function sharedLeases(buffer: SharedArrayBuffer, slots: number): SharedLeases {
  return {
    words: new Int32Array(buffer, 0, slots),
    running: new Int32Array(buffer, slots * 4, slots),
    renewed: new BigInt64Array(buffer, slots * 8, slots),
    grace: new BigInt64Array(buffer, slots * 16, slots),
    bodies: new BigInt64Array(buffer, slots * 24, slots),
  };
}

export function sharedBytes(slots: number): number {
  return slots * 32;
}

/**
 * The exit margin: what the exit may spend before the lease deadline, clamp(5% of the lease, 100 ms,
 * 1 s) (STATUS, SDK round 3).
 */
export function exitMarginMs(leaseMs: number): number {
  return Math.min(1000, Math.max(100, leaseMs * 0.05));
}

/** How long after the last renewal was sent user code may still run: the lease, less the exit margin. */
export function stuckAfterUs(leaseMs: number): bigint {
  return BigInt(Math.floor((leaseMs - exitMarginMs(leaseMs)) * 1000));
}

/**
 * Exit statuses, shared with the Python SDK: user code still runs at its local lease deadline, or
 * past the grace after a suspension (stuckHandler 'exit'); the lease thread failed.
 */
export const EXIT_STUCK_HANDLER = 70;
export const EXIT_LEASE_THREAD_FAILED = 71;
/** How long user code may run on after the engine let go of its lease (a suspension). */
export const SUSPENSION_GRACE_MS = 1000;

/** What the lease thread does when a handler still runs at its local lease deadline. */
export type StuckHandler = 'exit' | 'warn';

/** Moves `slot` of generation `gen` to `to`, if its current state allows it. True if it moved. */
export function transition(words: Int32Array, slot: number, gen: number, to: number): boolean {
  const from = ENTERED_FROM[to] ?? [];
  for (;;) {
    const current = Atomics.load(words, slot);
    if (genOf(current) !== (gen & 0x0fffffff) || !from.includes(stateOf(current))) return false;
    if (Atomics.compareExchange(words, slot, current, word(gen, to)) === current) return true;
  }
}

/** Records a renewal sent at `sentAt` (monotonic microseconds), never moving the time back. */
export function markRenewed(renewed: BigInt64Array, slot: number, sentAtUs: bigint): void {
  for (;;) {
    const current = Atomics.load(renewed, slot);
    if (current >= sentAtUs) return;
    if (Atomics.compareExchange(renewed, slot, current, sentAtUs) === current) return;
  }
}

export function monoUs(): bigint {
  return process.hrtime.bigint() / 1000n;
}

export interface KeeperInit {
  readonly config: Record<string, unknown>;
  readonly workerId: string;
  readonly leaseMs: number;
  readonly slots: number;
  readonly buffer: SharedArrayBuffer;
  readonly stuckHandler: StuckHandler;
  /** The main thread's inspector listens (--inspect): a debugger may hold it, so the exit uses SIGKILL. */
  readonly inspectorOpen: boolean;
}

export type ToKeeper =
  | { readonly t: 'add'; readonly slot: number; readonly gen: number; readonly taskId: string; readonly epoch: number; readonly token: string }
  | { readonly t: 'remove'; readonly slot: number; readonly gen: number }
  | { readonly t: 'stop' };

export type FromKeeper =
  | { readonly t: 'abort'; readonly slot: number; readonly gen: number; readonly reason: Reason }
  | { readonly t: 'removed'; readonly slot: number; readonly gen: number }
  | { readonly t: 'log'; readonly level: 'debug' | 'info' | 'warn' | 'error'; readonly message: string; readonly fields?: Record<string, unknown> }
  | { readonly t: 'exit'; readonly code: number }
  | { readonly t: 'stopped' };
