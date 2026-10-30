// The errors Ripresa throws, and the control-flow signals a handler must let through.
//
// JavaScript can't make an error uncatchable, so control flow is enforced differently from the
// Python SDK (where it derives from BaseException): once a run has been suspended, cancelled,
// quarantined, has lost its lease or is being stopped, every further durable call throws the
// same signal again without running anything, and whatever the handler returns or throws after
// that is ignored. Catching a signal therefore can't run a later step early or turn a suspension
// into a failure; rethrow it anyway (`rethrowControlFlow(err)`), so the handler stops at once.

const CONTROL_FLOW = Symbol.for('ripresa.controlFlow');

/** The base class of every error Ripresa raises itself. */
export class RipresaError extends Error {
  override name = 'RipresaError';
}

/**
 * A value or an argument outside the engine's value profile: caught client-side before any round
 * trip, or rejected by the engine or PostgreSQL (`sqlstate` 22023, 22P02, 22P05, 22021, 22003,
 * 22007 or 22008).
 */
export class ValueProfileError extends RipresaError {
  override name = 'ValueProfileError';
  /** The field, with the path to the bad value: `payload.items[3].price`. */
  readonly field: string;
  readonly problem: string;
  /** The SQLSTATE, when the database rejected the value; absent for client-side checks. */
  declare readonly sqlstate?: string;

  constructor(field: string, problem: string, sqlstate?: string) {
    super(`${field}: ${problem}`);
    this.field = field;
    this.problem = problem;
    if (sqlstate !== undefined) Object.defineProperty(this, 'sqlstate', { value: sqlstate, enumerable: true, writable: false, configurable: true });
  }
}

/** The database speaks a protocol this SDK doesn't, or has no usable engine. */
export class ProtocolMismatchError extends RipresaError {
  override name = 'ProtocolMismatchError';
}

/** `result()` found the task failed for good. `error` is the error object the engine stored. */
export class TaskFailedError extends RipresaError {
  override name = 'TaskFailedError';
  readonly taskId: string;
  readonly error: unknown;

  constructor(taskId: string, error: unknown) {
    const message = typeof error === 'object' && error !== null && 'message' in error ? String(error.message) : 'no error recorded';
    super(`task ${taskId} failed: ${message}`);
    this.taskId = taskId;
    this.error = error;
  }
}

/** `result()` found the task cancelled. */
export class TaskCancelledError extends RipresaError {
  override name = 'TaskCancelledError';
  readonly taskId: string;

  constructor(taskId: string) {
    super(`task ${taskId} was cancelled`);
    this.taskId = taskId;
  }
}

/** `result()` gave up waiting; the task goes on. `state` is the last state seen. */
export class ResultTimeoutError extends RipresaError {
  override name = 'ResultTimeoutError';
  readonly taskId: string;
  readonly state: string | null;

  constructor(taskId: string, state: string | null, timeoutMs: number) {
    super(`task ${taskId} isn't finished after ${timeoutMs} ms (state ${state ?? 'unknown'})`);
    this.taskId = taskId;
    this.state = state;
  }
}

/**
 * A step failure a replay couldn't rebuild as it was (a class not registered with registerError, a
 * thrown symbol or plain object, a property JSON can't carry exactly...): the handler gets this in
 * its place on the first run and on every replay, so both take the same branch.
 */
export class StepError extends RipresaError {
  override name = 'StepError';
  /** The original's type: an error's name, an object's class, or `typeof` (`symbol`, `function`). */
  readonly type: string;
  /** False when the original was a NonRetryableError or a ValueProfileError: the task isn't retried for it. */
  declare readonly retryable?: boolean;

  constructor(type: string, message: string, retryable = true) {
    super(message);
    this.type = type;
    if (!retryable) Object.defineProperty(this, 'retryable', { value: false, enumerable: true });
  }
}

/** A step attempt that ran longer than its `timeoutMs`. Retried like any other step failure. */
export class StepTimeoutError extends RipresaError {
  override name = 'StepTimeoutError';
}

/**
 * Throw it (or a subclass) to fail without retrying: from a step, no further step attempt runs;
 * from a handler, the task fails for good instead of being retried.
 */
export class NonRetryableError extends Error {
  override name = 'NonRetryableError';
}

/**
 * SQLSTATE RP003: a `send` would queue more unconsumed messages than the target's queue allows
 * (`max_task_messages`), or a `spawn` would give the caller more children that aren't final than
 * its queue allows (`max_task_children`); both 10,000 by default. Raised by `app.send`, `ctx.send`
 * and `ctx.spawn`. In a handler it ends what the attempt can do (see README, Waits and children).
 */
export class TaskBoundError extends RipresaError {
  override name = 'TaskBoundError';
  readonly sqlstate = 'RP003';
  /**
   * Which bound, from the error's CONSTRAINT field (never its message): unconsumed `messages` of the
   * target (`max_task_messages`), or `children` of the caller (`max_task_children`); null when the
   * engine named neither.
   */
  readonly bound: 'messages' | 'children' | null;

  /** `constraint`: the engine error's CONSTRAINT field, the queue setting that bounds. */
  constructor(message: string, constraint?: string) {
    super(message);
    this.bound = constraint === 'max_task_messages' ? 'messages' : constraint === 'max_task_children' ? 'children' : null;
  }
}

/**
 * A replay met a wait (`ctx.receive`, `ctx.waitAll`, `ctx.waitFirst`) that recorded the outcome
 * `cancelled`: the task was cancelled while it waited, and an administrator resumed it since. The
 * outcome can't change on a later attempt, so the task fails at once unless the handler catches it.
 */
export class WaitCancelledError extends NonRetryableError {
  override name = 'WaitCancelledError';
  /** The wait's sequence number. */
  readonly seq: number;

  constructor(seq: number, message: string) {
    super(message);
    this.seq = seq;
  }
}

/**
 * Why a run stopped before its handler finished. Never fail a task with one: rethrow it.
 * `isControlFlow(err)` tells them apart from errors.
 */
export abstract class ControlFlow extends Error {
  readonly [CONTROL_FLOW] = true;
  /** The task whose run stopped. */
  readonly taskId: string;

  constructor(taskId: string, message: string) {
    super(message);
    this.taskId = taskId;
  }
}

/** The run suspended (a durable sleep, a wait): the worker gave the task back, nothing more runs now. */
export class Suspended extends ControlFlow {
  override name = 'Suspended';
}

/**
 * `ctx.continueAsNew` ended the run: the task starts again with the new payload and an empty
 * history (the attempt is recorded as succeeded). A kind of suspension: nothing more runs now.
 */
export class ContinuedAsNew extends Suspended {
  override name = 'ContinuedAsNew';
}

/** Cancellation was requested: the run stops and the task is cancelled. */
export class Cancelled extends ControlFlow {
  override name = 'Cancelled';
}

/** This attempt no longer holds its lease (lost, or past the local deadline): another may run. */
export class LeaseLost extends ControlFlow {
  override name = 'LeaseLost';
}

/** The worker is shutting down: the task is released for another worker, no attempt used. */
export class WorkerStopping extends ControlFlow {
  override name = 'WorkerStopping';
}

/** The task was quarantined (undecodable payload or checkpoint): an operator must look at it. */
export class Quarantined extends ControlFlow {
  override name = 'Quarantined';
}

/** The replay met a different durable operation than the history at the same position. */
export class Nondeterminism extends Quarantined {
  override name = 'Nondeterminism';
}

/**
 * The attempt is ending (its handler settled, it continues as new, it's quarantined): the work it
 * started that still runs is aborted with this, and its durable calls fail with it (STATUS, SDK
 * round 3). A sleep or a wait aborts nothing: it waits for the work started before it.
 */
export class Abandoned extends ControlFlow {
  override name = 'Abandoned';
}

/** The shared snake_case types the errors the SDK makes are stored with (STATUS, SDK round 3). */
export const SDK_TYPES: ReadonlyMap<object, string> = new Map<object, string>([
  [ValueProfileError.prototype, 'value_profile'],
  [StepTimeoutError.prototype, 'step_timeout'],
  [TaskBoundError.prototype, 'task_bound'],
  [WaitCancelledError.prototype, 'wait_cancelled'],
]);

/** True for the signals a handler must let through: suspension, cancellation, a lost lease... */
export function isControlFlow(err: unknown): err is ControlFlow {
  return typeof err === 'object' && err !== null && (err as { [CONTROL_FLOW]?: unknown })[CONTROL_FLOW] === true;
}

/** For catch blocks: rethrows control flow, returns otherwise. `catch (e) { rethrowControlFlow(e); ... }` */
export function rethrowControlFlow(err: unknown): void {
  if (isControlFlow(err)) throw err;
}
