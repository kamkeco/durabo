// Schedules (core contract, section "Schedules (E10)"): recurring tasks from cron expressions or
// intervals, declared by the application from whichever process starts it, and fired by `tick`.
// The engine computes every fire time with PostgreSQL's time-zone data; the SDK never does.

import type { Deadlines, TaskHandle } from './app.ts';
import { deadlinesJson } from './app.ts';
import { ValueProfileError } from './errors.ts';
import { checkDuration, checkHeaders, checkInt, checkName, checkText, checkTimestamp, encodeJson, type JsonValue, retryPolicyJson, type RetryPolicy } from './profile.ts';

/** When it fires: a cron expression in `timeZone`, or every `everyMs` from `anchor` (elapsed time). */
export type ScheduleTiming =
  | { readonly cron: string; readonly everyMs?: undefined; readonly anchor?: undefined }
  | { readonly everyMs: number; readonly anchor?: Date | string; readonly cron?: undefined };

export interface SchedulePolicies {
  /** An IANA zone name. Default `UTC`. */
  readonly timeZone?: string;
  /** Occurrences handled more than `graceMs` late: none, the latest (default) or up to `catchUpMax`. */
  readonly missed?: 'skip' | 'latest' | 'catch_up';
  /** With `missed: 'catch_up'`: 1–1,000, default 10. */
  readonly catchUpMax?: number;
  /** Default 60,000. */
  readonly graceMs?: number;
  /** While the latest occurrence is unfinished: create the next anyway (default), skip it, or keep one waiting. */
  readonly overlap?: 'allow' | 'skip' | 'queue_one';
}

/** Each occurrence's enqueue options. */
export interface OccurrenceOptions {
  readonly priority?: number;
  readonly maxAttempts?: number;
  readonly retry?: RetryPolicy;
  /** Default: the task definition's version, or the engine's (1) for a task's name. */
  readonly handlerVersion?: number;
  readonly headers?: Readonly<Record<string, string>>;
  readonly deadlines?: Deadlines;
}

/** A schedule's definition: its timing and policies, and the task each occurrence is. */
export type ScheduleDefinition<P = unknown> = ScheduleTiming & SchedulePolicies & {
  /** A definition of this app (its queue, version and codec apply, as for enqueue) or a task's name. */
  readonly task: TaskHandle<P, any> | string;
  /** Default: the definition's queue; required with a task's name. */
  readonly queue?: string;
  /** Default null. */
  readonly payload?: P;
  readonly options?: OccurrenceOptions;
};

export type ScheduleStatus = 'created' | 'updated' | 'unchanged' | 'conflict';

/** What putSchedule and reconcileSchedules did to a schedule (`deleted`: reconcile only). */
export interface ScheduleChange {
  readonly name: string;
  readonly status: ScheduleStatus | 'deleted';
  readonly nextFireAt: Date | null;
}

/** A fire time, with the local time in the schedule's zone (ISO 8601 with its offset then). */
export interface FireTime {
  readonly fireAt: Date;
  readonly localTime: string;
}

/**
 * A schedule's definition as the engine stored it, normalized with every default, in the shape
 * putSchedule takes: the task by its name, with its queue, and the payload as stored (already
 * through the task's codec, if it has one). Passed back to putSchedule, it's `unchanged`.
 */
export type ScheduleSpec = ScheduleTiming & SchedulePolicies & {
  readonly task: string;
  readonly queue: string;
  readonly payload: unknown;
  readonly options?: OccurrenceOptions;
};

/** What the engine knows about a schedule. `spec` is the definition as stored (see ScheduleSpec). */
export interface ScheduleInfo {
  readonly name: string;
  readonly owner: string | null;
  readonly state: 'active' | 'paused' | 'quarantined';
  readonly spec: ScheduleSpec;
  readonly nextFireAt: Date | null;
  /** A waiting occurrence's fire time (`overlap: 'queue_one'`). */
  readonly pendingFireAt: Date | null;
  readonly lastFireAt: Date | null;
  readonly lastTaskId: string | null;
  readonly fired: number;
  readonly overlapped: number;
  readonly dropped: number;
  readonly missedThrough: Date | null;
  readonly handledThrough: Date | null;
  readonly error: unknown;
  readonly createdAt: Date | null;
  readonly updatedAt: Date | null;
}

/**
 * A definition as the engine takes it (snake_case JSON), checked here as far as the value profile
 * goes; the engine validates the rest (cron syntax, zones, ranges) and refuses with 22023, which
 * the SDK raises as a ValueProfileError. `withTask` false: preview_schedule's (no queue, task,
 * payload or options).
 */
export function scheduleSpec(definition: ScheduleDefinition<any> | (ScheduleTiming & SchedulePolicies), withTask: boolean): { [key: string]: JsonValue } {
  const d = definition as ScheduleDefinition<unknown>;
  if (typeof d !== 'object' || d === null) throw new ValueProfileError('schedule', 'must be an object');
  if ((d.cron === undefined) === (d.everyMs === undefined)) throw new ValueProfileError('schedule', 'give cron or everyMs, not both');
  const out: { [key: string]: JsonValue } = {};
  if (d.cron !== undefined) out.cron = checkText('cron', d.cron, 255);
  if (d.everyMs !== undefined) out.every_ms = checkDuration('everyMs', d.everyMs);
  if (d.anchor !== undefined) out.anchor = checkTimestamp('anchor', d.anchor);
  if (d.timeZone !== undefined) out.time_zone = checkText('timeZone', d.timeZone, 255);
  if (d.missed !== undefined) out.missed = checkText('missed', d.missed, 16);
  if (d.catchUpMax !== undefined) out.catch_up_max = checkInt('catchUpMax', d.catchUpMax, 1, 1000);
  if (d.graceMs !== undefined) out.grace_ms = checkDuration('graceMs', d.graceMs);
  if (d.overlap !== undefined) out.overlap = checkText('overlap', d.overlap, 16);
  if (!withTask) return out;
  const o = d.options ?? {};
  let version = o.handlerVersion;
  let payload: unknown = d.payload ?? null;
  if (typeof d.task === 'string') {
    out.task = checkName('task', d.task);
    if (d.queue === undefined) throw new ValueProfileError('queue', 'is required with a task given by its name');
    out.queue = checkName('queue', d.queue);
  } else {
    out.task = d.task.name;
    out.queue = checkName('queue', d.queue ?? d.task.queue);
    version ??= d.task.version;
    if (d.payload !== undefined && d.task.options.codec) payload = d.task.options.codec.encode(d.payload);
  }
  out.payload = JSON.parse(encodeJson('payload', payload)) as JsonValue;
  const options: { [key: string]: JsonValue } = {};
  if (o.priority !== undefined) options.priority = checkInt('options.priority', o.priority, -32_768, 32_767);
  if (o.maxAttempts !== undefined) options.max_attempts = checkInt('options.maxAttempts', o.maxAttempts, 1, 1000);
  if (o.retry !== undefined) options.retry = retryPolicyJson('options.retry', o.retry);
  if (version !== undefined) options.handler_version = checkInt('options.handlerVersion', version, 1, 2_147_483_647);
  if (o.headers !== undefined) options.headers = checkHeaders('options.headers', o.headers);
  if (o.deadlines !== undefined) options.deadlines = deadlinesJson('options.deadlines', o.deadlines);
  if (Object.keys(options).length > 0) out.options = options;
  return out;
}

const date = (value: unknown): Date | null => (value instanceof Date ? value : null);

export function scheduleChange(row: Record<string, unknown>): ScheduleChange {
  return { name: String(row.name), status: row.status as ScheduleChange['status'], nextFireAt: date(row.next_fire_at) };
}

export function fireTime(row: Record<string, unknown>): FireTime {
  return { fireAt: row.fire_at as Date, localTime: String(row.local_time) };
}

type Json = Record<string, unknown>;

const isObject = (value: unknown): value is Json => typeof value === 'object' && value !== null && !Array.isArray(value);

/** Copies `from[key]` to `to[as]` when it has the type the engine stores (`typeof`). */
function copy(to: Json, as: string, from: Json, key: string, type: 'string' | 'number'): void {
  const value = from[key];
  if (typeof value === type) to[as] = value;
}

/** A stored retry policy (`ripresa.check_retry`'s form) as putSchedule takes it. */
function retryPolicy(stored: Json): RetryPolicy | undefined {
  const out: Json = { kind: stored.kind };
  if (stored.kind === 'fixed') copy(out, 'delayMs', stored, 'delay_ms', 'number');
  else if (stored.kind === 'exponential') {
    copy(out, 'baseMs', stored, 'base_ms', 'number');
    copy(out, 'factor', stored, 'factor', 'number');
    copy(out, 'maxMs', stored, 'max_ms', 'number');
    copy(out, 'jitter', stored, 'jitter', 'number');
  } else if (stored.kind !== 'none') return undefined;
  return out as unknown as RetryPolicy;
}

/** The stored spec (snake_case jsonb) in putSchedule's shape: the inverse of scheduleSpec. */
export function storedSpec(stored: unknown): ScheduleSpec {
  const s = isObject(stored) ? stored : {};
  const out: Json = {};
  copy(out, 'cron', s, 'cron', 'string');
  copy(out, 'everyMs', s, 'every_ms', 'number');
  copy(out, 'anchor', s, 'anchor', 'string');
  copy(out, 'timeZone', s, 'time_zone', 'string');
  out.task = typeof s.task === 'string' ? s.task : '';
  out.queue = typeof s.queue === 'string' ? s.queue : '';
  out.payload = s.payload ?? null;
  copy(out, 'missed', s, 'missed', 'string');
  copy(out, 'catchUpMax', s, 'catch_up_max', 'number');
  copy(out, 'graceMs', s, 'grace_ms', 'number');
  copy(out, 'overlap', s, 'overlap', 'string');
  if (isObject(s.options)) {
    const o = s.options;
    const options: Json = {};
    copy(options, 'priority', o, 'priority', 'number');
    copy(options, 'maxAttempts', o, 'max_attempts', 'number');
    if (isObject(o.retry)) {
      const retry = retryPolicy(o.retry);
      if (retry !== undefined) options.retry = retry;
    }
    copy(options, 'handlerVersion', o, 'handler_version', 'number');
    if (isObject(o.headers)) options.headers = { ...o.headers };
    if (isObject(o.deadlines)) {
      const deadlines: Json = {};
      copy(deadlines, 'startMs', o.deadlines, 'start_ms', 'number');
      copy(deadlines, 'runMs', o.deadlines, 'run_ms', 'number');
      copy(deadlines, 'progressMs', o.deadlines, 'progress_ms', 'number');
      copy(deadlines, 'totalMs', o.deadlines, 'total_ms', 'number');
      options.deadlines = deadlines;
    }
    out.options = options;
  }
  return out as unknown as ScheduleSpec;
}

export function scheduleInfo(row: Record<string, unknown>): ScheduleInfo {
  return {
    name: String(row.name),
    owner: row.owner == null ? null : String(row.owner),
    state: row.state as ScheduleInfo['state'],
    spec: storedSpec(row.spec),
    nextFireAt: date(row.next_fire_at),
    pendingFireAt: date(row.pending_fire_at),
    lastFireAt: date(row.last_fire_at),
    lastTaskId: row.last_task_id == null ? null : String(row.last_task_id),
    fired: Number(row.fired ?? 0),
    overlapped: Number(row.overlapped ?? 0),
    dropped: Number(row.dropped ?? 0),
    missedThrough: date(row.missed_through),
    handledThrough: date(row.handled_through),
    error: row.error ?? null,
    createdAt: date(row.created_at),
    updatedAt: date(row.updated_at),
  };
}
