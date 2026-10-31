// The ripresa_v1 calls this SDK makes (protocol 1) and the rows they return. Static SQL only:
// every value is a bound parameter, JSON travels as text cast to jsonb, so what the server parses
// is exactly what the value-profile checks saw.

export const PROTOCOL_RANGE = 'select min, max from ripresa_v1.protocol_range()';
export const ENQUEUE = 'select task_id, created from ripresa_v1.enqueue($1, $2, $3::jsonb, $4::jsonb)';
export const ENQUEUE_MANY = 'select idx, task_id, created from ripresa_v1.enqueue_many($1::jsonb) order by idx';
export const CANCEL = 'select ripresa_v1.cancel($1) as status';
export const TASK = 'select * from ripresa_v1.task($1)';
export const REGISTER_WORKER = 'select ripresa_v1.register_worker($1, $2::jsonb)';
export const HEARTBEAT_WORKER = 'select ripresa_v1.heartbeat_worker($1, $2)';
export const CLAIM = 'select * from ripresa_v1.claim($1, $2, $3::jsonb, $4, $5)';
export const RENEW = 'select task_id, status, lease_expires_at from ripresa_v1.renew($1, $2::jsonb, $3)';
export const COMPLETE = 'select ripresa_v1.complete($1, $2, $3, $4::jsonb) as status';
export const FAIL = 'select status, retry_at from ripresa_v1.fail($1, $2, $3, $4::jsonb, $5)';
export const RELEASE = 'select ripresa_v1.release($1, $2, $3) as status';
export const ACKNOWLEDGE_CANCEL = 'select ripresa_v1.acknowledge_cancel($1, $2, $3) as status';
export const QUARANTINE = 'select ripresa_v1.quarantine($1, $2, $3, $4::jsonb) as status';
export const CHECKPOINTS = 'select seq, kind, name, value from ripresa_v1.checkpoints($1, $2, $3)';
export const PUT_CHECKPOINT = 'select status, value from ripresa_v1.put_checkpoint($1, $2, $3, $4, $5, $6, $7::jsonb)';
export const SLEEP = 'select status, wake_at from ripresa_v1.sleep($1, $2, $3, $4, $5, $6::timestamptz, $7)';
// E06 (core contract, section "Waits, mailboxes and child workflows (E06)").
export const SPAWN = 'select status, child_id, created from ripresa_v1.spawn($1, $2, $3, $4, $5, $6, $7::jsonb, $8::jsonb)';
export const SEND = 'select status, value from ripresa_v1.send($1, $2, $3, $4, $5, $6::jsonb, $7, $8::jsonb)';
export const PRODUCER_SEND = 'select status, task_id from ripresa_v1.send($1::jsonb, $2, $3::jsonb)';
export const RECEIVE = 'select status, outcome, deadline_at from ripresa_v1.receive($1, $2, $3, $4, $5, $6, $7)';
export const WAIT_TASKS = 'select status, outcome, deadline_at from ripresa_v1.wait_tasks($1, $2, $3, $4, $5, $6::uuid[], $7, $8, $9::jsonb)';
export const WAIT_RESULTS = 'select idx, task_id, state, result, error from ripresa_v1.wait_results($1, $2, $3, $4)';
export const CONTINUE_AS_NEW = 'select status, run_at from ripresa_v1.continue_as_new($1, $2, $3, $4::jsonb, $5::jsonb)';
// E10 (core contract, section "Schedules (E10)").
export const PUT_SCHEDULE = 'select name, status, next_fire_at from ripresa_v1.put_schedule($1, $2::jsonb)';
export const RECONCILE_SCHEDULES = 'select name, status, next_fire_at from ripresa_v1.reconcile_schedules($1, $2::jsonb) order by name';
export const DELETE_SCHEDULE = 'select ripresa_v1.delete_schedule($1, $2::jsonb) as status';
export const SCHEDULE = 'select * from ripresa_v1.schedule($1)';
export const SCHEDULES = 'select * from ripresa_v1.schedules($1) order by name';
export const PREVIEW_SCHEDULE = 'select fire_at, local_time from ripresa_v1.preview_schedule($1::jsonb, $2, $3::timestamptz)';
export const NEXT_FIRE_TIMES = 'select fire_at, local_time from ripresa_v1.next_fire_times($1, $2)';
// How long until the next item falls due, on the database clock: next_due_at minus the `now` tick
// used (its report says), which honours ripresa.fake_now. The worker never compares clocks.
export const TICK =
  "select t.next_due_at, t.report, (extract(epoch from t.next_due_at - (t.report ->> 'now')::timestamptz) * 1000)::float8 as due_in_ms" +
  ' from ripresa_v1.tick($1, $2) t';

export type TaskState = 'scheduled' | 'ready' | 'held' | 'running' | 'waiting' | 'quarantined' | 'succeeded' | 'failed' | 'cancelled';
export type CancelOutcome = 'cancelled' | 'cancel_requested' | 'already_finished' | 'not_found';

/** What `ripresa_v1.task` says about a task. `result` and `error` are plain JSON. */
export interface TaskInfo {
  readonly taskId: string;
  readonly queue: string;
  readonly task: string;
  readonly state: TaskState;
  readonly result: unknown;
  readonly error: unknown;
  readonly epoch: number;
  readonly failures: number;
  readonly maxAttempts: number;
  readonly runAt: Date | null;
  readonly enqueuedAt: Date | null;
  readonly finishedAt: Date | null;
  readonly cancelRequested: boolean;
}

export function taskInfo(row: Record<string, unknown>): TaskInfo {
  return {
    taskId: String(row.task_id),
    queue: String(row.queue),
    task: String(row.task),
    state: row.state as TaskState,
    result: row.result ?? null,
    error: row.error ?? null,
    epoch: Number(row.epoch),
    failures: Number(row.failures),
    maxAttempts: Number(row.max_attempts),
    runAt: (row.run_at as Date | null) ?? null,
    enqueuedAt: (row.enqueued_at as Date | null) ?? null,
    finishedAt: (row.finished_at as Date | null) ?? null,
    cancelRequested: row.cancel_requested === true,
  };
}

/** One row of `ripresa_v1.claim`. */
export interface ClaimedTask {
  readonly taskId: string;
  readonly epoch: number;
  readonly leaseToken: string;
  readonly queue: string;
  readonly task: string;
  readonly handlerVersion: number;
  readonly payload: unknown;
  readonly headers: Readonly<Record<string, string>>;
  readonly failures: number;
  readonly maxAttempts: number;
  readonly enqueuedAt: Date | null;
  readonly parentId: string | null;
  readonly rootId: string | null;
  readonly deadlineAt: Date | null;
  /** The run: 1, then one more after each continue_as_new (`tasks.run`). */
  readonly run: number;
}

export function claimedTask(row: Record<string, unknown>): ClaimedTask {
  const headers = row.headers;
  return {
    taskId: String(row.task_id),
    epoch: Number(row.epoch),
    leaseToken: String(row.lease_token),
    queue: String(row.queue),
    task: String(row.task),
    handlerVersion: Number(row.handler_version),
    payload: row.payload ?? null,
    headers: typeof headers === 'object' && headers !== null && !Array.isArray(headers) ? (headers as Record<string, string>) : {},
    failures: Number(row.failures),
    maxAttempts: Number(row.max_attempts),
    enqueuedAt: (row.enqueued_at as Date | null) ?? null,
    parentId: row.parent_id == null ? null : String(row.parent_id),
    rootId: row.root_id == null ? null : String(row.root_id),
    deadlineAt: (row.deadline_at as Date | null) ?? null,
    run: Number(row.run ?? 1),
  };
}

/** `(p_task_id, p_epoch, p_lease_token)` for lease-owned calls. */
export function fence(task: ClaimedTask): [string, number, string] {
  return [task.taskId, task.epoch, task.leaseToken];
}
