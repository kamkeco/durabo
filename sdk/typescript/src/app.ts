// The client: task definitions and the producer API (enqueue, enqueueMany, cancel, info, result, send).

import pg from 'pg';

import { clientConfig, producerLimits, resolveUrl } from './conn.ts';
import type { Context } from './context.ts';
import { RipresaError, ResultTimeoutError, TaskCancelledError, TaskFailedError, ValueProfileError } from './errors.ts';
import { borrowed, owned } from './dberrors.ts';
import { asUserCode, childLogger, ConsoleLogger, describe, type Logger, userLogger } from './log.ts';
import { migrate, type MigrateOptions } from './migrate.ts';
import {
  checkDuration, checkHeaders, checkInt, checkName, checkText, checkTimestamp, encodeJson, type JsonValue, MAX_BATCH, MAX_DEPTH,
  MAX_JSON_BYTES, retryPolicyJson, type RetryPolicy,
} from './profile.ts';
import {
  type FireTime, fireTime, type ScheduleChange, scheduleChange, type ScheduleDefinition, type ScheduleInfo, scheduleInfo, type SchedulePolicies,
  scheduleSpec, type ScheduleTiming,
} from './schedules.ts';
import {
  CANCEL, type CancelOutcome, DELETE_SCHEDULE, ENQUEUE, ENQUEUE_MANY, NEXT_FIRE_TIMES, PREVIEW_SCHEDULE, PRODUCER_SEND, PUT_SCHEDULE, RECONCILE_SCHEDULES,
  SCHEDULE, SCHEDULES, TASK, type TaskInfo, taskInfo,
} from './sql.ts';
import { Worker, type WorkerOptions } from './worker.ts';

/** A handler: gets the durable context and the decoded payload; its return value is the result. */
export type Handler<P, R> = (ctx: Context<P>, payload: P) => R | Promise<R>;

/** Turns payloads into JSON and back. `decode` may validate (zod...): if it throws, the task is quarantined. */
export interface Codec<T> {
  encode(value: T): unknown;
  decode(json: unknown): T;
}

/** Deadlines on the database clock (core contract, section 2), in milliseconds. */
export interface Deadlines {
  readonly startMs?: number;
  readonly runMs?: number;
  readonly progressMs?: number;
  readonly totalMs?: number;
}

export interface TaskOptions<P> {
  /** The queue tasks go to by default. Default `default`. */
  readonly queue?: string;
  /** The handler version workers advertise and enqueues ask for. Default 1. */
  readonly version?: number;
  /** Default: the queue's. */
  readonly maxAttempts?: number;
  /** Default: the queue's. */
  readonly retry?: RetryPolicy;
  readonly deadlines?: Deadlines;
  /** Default: JSON as it is. */
  readonly codec?: Codec<P>;
}

export interface EnqueueOptions {
  /** Your node-postgres client: the enqueue runs on it, inside your transaction if one is open. */
  readonly client?: Queryable;
  /** Another queue than the task's. */
  readonly queue?: string;
  /** A Date, or ISO 8601 text with an offset or Z. Not with delayMs. */
  readonly runAt?: Date | string;
  readonly delayMs?: number;
  /** -32768 to 32767, higher first. */
  readonly priority?: number;
  readonly maxAttempts?: number;
  readonly retry?: RetryPolicy;
  /** A repeated key returns the original task (`created: false`). */
  readonly idempotencyKey?: string;
  readonly headers?: Readonly<Record<string, string>>;
  readonly deadlines?: Deadlines;
}

/** `ctx.spawn`'s options: enqueue's, plus the operation's name. A definition of this app has its version. */
export interface SpawnOptions extends Omit<EnqueueOptions, 'client'> {
  /** The operation's name in the history. Default: the task's name. */
  readonly name?: string;
}

/** `ctx.spawn`'s options for a task given by its name (another application's or SDK's). */
export interface SpawnByNameOptions extends SpawnOptions {
  /** Its handler version. Default 1. */
  readonly handlerVersion?: number;
}

/**
 * Where a message goes: a task id, anything with a `taskId` (a TaskRef, a child from `ctx.spawn`), or
 * the task holding an idempotency key in a queue, so a webhook can reach its workflow.
 */
export type SendTarget = string | { readonly taskId: string } | { readonly queue: string; readonly idempotencyKey: string };

/**
 * What a send did: `delivered` (it resolved the task's receive on the topic and woke it), `queued`
 * (kept in order until a receive takes it), `finished` (the task is final: nothing is stored) or
 * `not_found`; `taskId` is the task it reached, null when none.
 */
export interface SendResult {
  readonly taskId: string | null;
  readonly delivery: 'delivered' | 'queued' | 'finished' | 'not_found';
}

/** What enqueue needs from a connection: pg.Client and pg.PoolClient both fit. */
export type Queryable = Pick<pg.ClientBase, 'query'>;

/** One item of enqueueMany, made by `handle.item(payload, options)`. */
export interface EnqueueItem<R> {
  readonly queue: string;
  readonly task: string;
  readonly payload: string;
  readonly options: string;
  /** Carries the result type; never set. */
  readonly __result?: R;
}

/**
 * What the URL says: node-postgres takes the URL's value over the same setting in `pg`, even one the
 * URL leaves out (a URL without a password gives none), so the App refuses them in `pg`.
 */
const URL_SETTINGS = ['host', 'port', 'database', 'user', 'password'] as const;

/** Extra node-postgres settings for every connection: not the URL's (see URL_SETTINGS). */
export type PgSettings = Omit<pg.ClientConfig, 'connectionString' | (typeof URL_SETTINGS)[number]>;

export interface AppOptions {
  /** PostgreSQL URL, with the server, database, user and password. Default: RIPRESA_DSN, then DATABASE_URL. */
  readonly url?: string;
  /** Where log records go. Default: a ConsoleLogger on stderr. */
  readonly logger?: Logger;
  /** Connections in the producer pool. Default 4. */
  readonly poolSize?: number;
  /** Extra node-postgres settings for every connection (ssl, keepAlive...); the URL's own are refused. */
  readonly pg?: PgSettings;
}

/** A task type: `enqueue(payload)` is type-checked against the handler's payload type. */
export class TaskHandle<P, R> {
  readonly app: App;
  readonly name: string;
  readonly queue: string;
  readonly version: number;
  readonly handler: Handler<P, R>;
  readonly options: TaskOptions<P>;

  constructor(app: App, name: string, options: TaskOptions<P>, handler: Handler<P, R>) {
    this.app = app;
    this.name = checkName('task', name);
    this.queue = checkName('queue', options.queue ?? 'default');
    this.version = checkInt('version', options.version ?? 1, 1, 2_147_483_647);
    this.handler = handler;
    this.options = options;
    if (options.maxAttempts !== undefined) checkInt('maxAttempts', options.maxAttempts, 1, 1000);
    if (options.retry !== undefined) retryPolicyJson('retry', options.retry);
    if (options.deadlines !== undefined) deadlinesJson('deadlines', options.deadlines);
  }

  /**
   * Enqueues one task. With `client`, inside your transaction: a rollback removes the task, and a
   * serialization failure or deadlock (40001, 40P01) is yours to retry, with the whole transaction.
   */
  async enqueue(payload: P, options: EnqueueOptions = {}): Promise<TaskRef<R>> {
    const item = this.item(payload, options);
    const params = [item.queue, item.task, item.payload, item.options];
    const client = options.client;
    const { rows } = client === undefined
      ? await owned(() => this.app.pool.query<{ task_id: string; created: boolean }>(ENQUEUE, params))
      : await borrowed(() => client.query<{ task_id: string; created: boolean }>(ENQUEUE, params));
    const row = rows[0];
    if (row === undefined) throw new RipresaError('enqueue returned no row');
    return new TaskRef<R>(this.app, row.task_id, row.created);
  }

  /** An item for `app.enqueueMany`, checked against the value profile now. */
  item(payload: P, options: Omit<EnqueueOptions, 'client'> = {}): EnqueueItem<R> {
    const encoded = this.options.codec ? this.options.codec.encode(payload) : payload;
    return {
      queue: checkName('queue', options.queue ?? this.queue),
      task: this.name,
      payload: encodeJson('payload', encoded),
      options: encodeJson('options', enqueueOptions(this, options)),
    };
  }

  /** The payload as the handler gets it; throws if the codec rejects it. */
  decode(json: unknown): P {
    return this.options.codec ? this.options.codec.decode(json) : (json as P);
  }
}

/** A task that was enqueued. */
export class TaskRef<R> {
  readonly app: App;
  readonly taskId: string;
  /** False when an idempotency key returned an existing task. */
  readonly created: boolean;

  constructor(app: App, taskId: string, created: boolean) {
    this.app = app;
    this.taskId = taskId;
    this.created = created;
  }

  /** Waits for the result (polling). Throws TaskFailedError, TaskCancelledError or ResultTimeoutError. */
  result(timeoutMs?: number): Promise<R> {
    return this.app.result<R>(this.taskId, timeoutMs);
  }

  info(): Promise<TaskInfo | null> {
    return this.app.info(this.taskId);
  }

  cancel(): Promise<CancelOutcome> {
    return this.app.cancel(this.taskId);
  }
}

export class App {
  readonly url: string;
  readonly logger: Logger;
  readonly pgConfig: PgSettings;
  readonly tasks = new Map<string, TaskHandle<never, unknown>>();
  readonly #poolSize: number;
  /**
   * The logger as the App calls it (the producer pool, migrate): user code, like a worker's (STATUS,
   * user callbacks are user code). In a worker process it counts as running work for every attempt
   * the workers hold, so a blocking one can't hold a task past its lease (log.ts asUserCode).
   */
  readonly #log: Logger;
  #pool: pg.Pool | undefined;

  constructor(options: AppOptions | string = {}) {
    const opts = typeof options === 'string' ? { url: options } : options;
    this.url = resolveUrl(opts.url);
    this.logger = opts.logger ?? new ConsoleLogger();
    this.pgConfig = opts.pg ?? {};
    for (const key of URL_SETTINGS) {
      if ((this.pgConfig as Record<string, unknown>)[key] !== undefined) throw new ValueProfileError(`pg.${key}`, urlSetting(key));
    }
    this.#poolSize = checkInt('poolSize', opts.poolSize ?? 4, 1, 100);
    this.#log = userLogger(childLogger(this.logger, 'client'), asUserCode);
  }

  /** The producer pool, opened on first use. */
  get pool(): pg.Pool {
    if (this.#pool === undefined) {
      const log = this.#log;
      const pool = new pg.Pool({ ...clientConfig(this.url, producerLimits(), 'ripresa-client'), ...this.pgConfig, max: this.#poolSize });
      pool.on('error', (err) => log.warn(`an idle producer connection failed; it will be replaced: ${describe(err)}`));
      this.#pool = pool;
    }
    return this.#pool;
  }

  /** Defines a task. Workers run `handler`; `enqueue` on the handle is checked against its payload type. */
  task<P, R>(name: string, handler: Handler<P, R>): TaskHandle<P, R>;
  task<P, R>(name: string, options: TaskOptions<P>, handler: Handler<P, R>): TaskHandle<P, R>;
  task<P, R>(name: string, a: TaskOptions<P> | Handler<P, R>, b?: Handler<P, R>): TaskHandle<P, R> {
    const handler = typeof a === 'function' ? a : b;
    if (handler === undefined) throw new TypeError(`task ${name}: no handler`);
    const handle = new TaskHandle<P, R>(this, name, typeof a === 'function' ? {} : a, handler);
    if (this.tasks.has(handle.name)) throw new RipresaError(`task ${name} is already defined`);
    this.tasks.set(handle.name, handle as unknown as TaskHandle<never, unknown>);
    return handle;
  }

  /** Installs the engine if absent; refuses an incompatible one. True when it installed. */
  async migrate(options: MigrateOptions = {}): Promise<boolean> {
    const client = new pg.Client({ ...clientConfig(this.url, { ...producerLimits(), statementMs: 0, queryMs: 0 }, 'ripresa-migrate'), ...this.pgConfig });
    client.on('error', () => undefined);
    await client.connect();
    try {
      const installed = await owned(() => migrate(client, options)); // one transaction, rerun whole
      this.#log.info(installed ? 'installed the Ripresa engine' : 'the Ripresa engine is installed and compatible');
      return installed;
    } finally {
      await client.end().catch(() => undefined);
    }
  }

  /** Enqueues several tasks, all or nothing, in request order. At most 1,000. */
  async enqueueMany(items: ReadonlyArray<EnqueueItem<unknown>>, options: { readonly client?: Queryable } = {}): Promise<Array<TaskRef<unknown>>> {
    if (items.length === 0) return [];
    if (items.length > MAX_BATCH) throw new ValueProfileError('items', `at most ${MAX_BATCH} per call (got ${items.length})`);
    const body = `[${items.map((it) => `{"queue":${JSON.stringify(it.queue)},"task":${JSON.stringify(it.task)},"payload":${it.payload},"options":${it.options}}`).join(',')}]`;
    const client = options.client;
    const { rows } = client === undefined
      ? await owned(() => this.pool.query<{ idx: number; task_id: string; created: boolean }>(ENQUEUE_MANY, [body]))
      : await borrowed(() => client.query<{ idx: number; task_id: string; created: boolean }>(ENQUEUE_MANY, [body]));
    return rows.map((row) => new TaskRef<unknown>(this, row.task_id, row.created));
  }

  /** `cancelled` at once, `cancel_requested` for a running task, `already_finished` or `not_found`. */
  async cancel(taskId: string): Promise<CancelOutcome> {
    const { rows } = await owned(() => this.pool.query<{ status: CancelOutcome }>(CANCEL, [taskId]));
    return rows[0]?.status ?? 'not_found';
  }

  /** What the engine knows about a task, or null (unknown, or deleted by retention). */
  async info(taskId: string): Promise<TaskInfo | null> {
    const { rows } = await owned(() => this.pool.query<Record<string, unknown>>(TASK, [taskId]));
    const row = rows[0];
    return row === undefined ? null : taskInfo(row);
  }

  /** Polls until the task finishes; returns its result or throws (see TaskRef.result). Default 60 s. */
  async result<R>(taskId: string, timeoutMs = 60_000): Promise<R> {
    const deadline = Date.now() + timeoutMs;
    let pause = 50;
    let state: string | null = null;
    for (;;) {
      const info = await this.info(taskId);
      if (info === null) throw new RipresaError(`task ${taskId} not found`);
      state = info.state;
      if (info.state === 'succeeded') return info.result as R;
      if (info.state === 'failed') throw new TaskFailedError(taskId, info.error);
      if (info.state === 'cancelled') throw new TaskCancelledError(taskId);
      const left = deadline - Date.now();
      if (left <= 0) throw new ResultTimeoutError(taskId, state, timeoutMs);
      await new Promise((resolve) => setTimeout(resolve, Math.min(pause, left)));
      pause = Math.min(1000, Math.ceil(pause * 1.5));
    }
  }

  /**
   * Sends a message from outside any task (a webhook, an API handler, another service). With
   * `client`, inside your transaction: a rollback unsends it. A `TaskBoundError` (RP003) when the
   * target already holds its queue's bound of unconsumed messages (10,000 by default).
   */
  async send(target: SendTarget, topic: string, payload: unknown, options: { readonly client?: Queryable } = {}): Promise<SendResult> {
    const params = [targetJson(target), checkText('topic', topic, 255), messageJson(payload)];
    const client = options.client;
    const { rows } = client === undefined
      ? await owned(() => this.pool.query<{ status: SendResult['delivery']; task_id: string | null }>(PRODUCER_SEND, params))
      : await borrowed(() => client.query<{ status: SendResult['delivery']; task_id: string | null }>(PRODUCER_SEND, params));
    const row = rows[0];
    if (row === undefined) throw new RipresaError('send returned no row');
    return { taskId: row.task_id ?? null, delivery: row.status };
  }

  // -- schedules (core contract, section "Schedules (E10)"): declared by the application, from
  // whichever process starts it; tick fires them, and the engine computes every fire time.

  /** Creates or changes a schedule: `created`, `updated`, `unchanged`, or `conflict` when another owner has it. */
  async putSchedule<P>(name: string, definition: ScheduleDefinition<P>, options: { readonly client?: Queryable } = {}): Promise<ScheduleChange> {
    const rows = await this.#query(PUT_SCHEDULE, [checkName('name', name), encodeJson('schedule', scheduleSpec(definition, true))], options.client);
    if (rows[0] === undefined) throw new RipresaError('put_schedule returned no row');
    return scheduleChange(rows[0]);
  }

  /**
   * Makes `owner`'s schedules exactly `schedules` (by name, at most 1,000): each stored as by
   * putSchedule with the owner, the owner's others deleted. All or nothing.
   */
  async reconcileSchedules(owner: string, schedules: Readonly<Record<string, ScheduleDefinition<any>>>, options: { readonly client?: Queryable } = {}): Promise<ScheduleChange[]> {
    const items = Object.entries(schedules).map(([name, definition]) => ({ name: checkName('name', name), ...scheduleSpec(definition, true) }));
    if (items.length > MAX_BATCH) throw new ValueProfileError('schedules', `at most ${MAX_BATCH} per call (got ${items.length})`);
    const rows = await this.#query(RECONCILE_SCHEDULES, [checkName('owner', owner), encodeJson('schedules', items)], options.client);
    return rows.map(scheduleChange);
  }

  /** Deletes a schedule (its occurrences stay): `deleted` or `not_found`. */
  async deleteSchedule(name: string, options: { readonly onBehalfOf?: string; readonly reason?: string; readonly client?: Queryable } = {}): Promise<'deleted' | 'not_found'> {
    const audit: { [key: string]: JsonValue } = {};
    if (options.onBehalfOf !== undefined) audit.on_behalf_of = checkText('onBehalfOf', options.onBehalfOf, 255);
    if (options.reason !== undefined) audit.reason = checkText('reason', options.reason, 1000);
    const rows = await this.#query(DELETE_SCHEDULE, [checkName('name', name), JSON.stringify(audit)], options.client);
    return (rows[0]?.status as 'deleted' | 'not_found' | undefined) ?? 'not_found';
  }

  /** One schedule, or null. */
  async schedule(name: string): Promise<ScheduleInfo | null> {
    const rows = await this.#query(SCHEDULE, [checkName('name', name)]);
    return rows[0] === undefined ? null : scheduleInfo(rows[0]);
  }

  /** Every schedule, or one owner's, by name. */
  async schedules(owner?: string): Promise<ScheduleInfo[]> {
    return (await this.#query(SCHEDULES, [owner === undefined ? null : checkName('owner', owner)])).map(scheduleInfo);
  }

  /** The first `count` (1–1,000, default 10) fire times of a definition after `after` (default now); stores nothing. */
  async previewSchedule(timing: ScheduleTiming & SchedulePolicies, options: { readonly count?: number; readonly after?: Date | string } = {}): Promise<FireTime[]> {
    const count = checkInt('count', options.count ?? 10, 1, MAX_BATCH);
    const after = options.after === undefined ? null : checkTimestamp('after', options.after);
    return (await this.#query(PREVIEW_SCHEDULE, [encodeJson('schedule', scheduleSpec(timing, false)), count, after])).map(fireTime);
  }

  /** A schedule's next `count` (1–1,000, default 10) fire times, from its next one (from now when it isn't active). */
  async nextFireTimes(name: string, count = 10): Promise<FireTime[]> {
    return (await this.#query(NEXT_FIRE_TIMES, [checkName('name', name), checkInt('count', count, 1, MAX_BATCH)])).map(fireTime);
  }

  /** One statement: on the producer pool (rerun after 40001 or 40P01), or on `client`, in its transaction. */
  async #query(sql: string, params: unknown[], client?: Queryable): Promise<Array<Record<string, unknown>>> {
    const { rows } = client === undefined
      ? await owned(() => this.pool.query<Record<string, unknown>>(sql, params))
      : await borrowed(() => client.query<Record<string, unknown>>(sql, params));
    return rows;
  }

  /** A worker for this app's tasks. `await worker.run()` until SIGTERM, SIGINT or `stop()`. */
  worker(options: WorkerOptions = {}): Worker {
    return new Worker(this, options);
  }

  /** Closes the producer pool. */
  async close(): Promise<void> {
    const pool = this.#pool;
    this.#pool = undefined;
    if (pool !== undefined) await pool.end();
  }
}

export function deadlinesJson(field: string, d: Deadlines): { [key: string]: JsonValue } {
  const out: { [key: string]: JsonValue } = {};
  if (d.startMs !== undefined) out.start_ms = checkDuration(`${field}.startMs`, d.startMs);
  if (d.runMs !== undefined) out.run_ms = checkDuration(`${field}.runMs`, d.runMs);
  if (d.progressMs !== undefined) out.progress_ms = checkDuration(`${field}.progressMs`, d.progressMs);
  if (d.totalMs !== undefined) out.total_ms = checkDuration(`${field}.totalMs`, d.totalMs);
  return out;
}

function enqueueOptions(task: TaskHandle<never, unknown> | TaskHandle<any, any>, o: Omit<EnqueueOptions, 'client'>): JsonValue {
  const out: { [key: string]: JsonValue } = { handler_version: task.version };
  if (o.runAt !== undefined && o.delayMs !== undefined) throw new ValueProfileError('options', 'pass runAt or delayMs, not both');
  if (o.runAt !== undefined) out.run_at = checkTimestamp('options.runAt', o.runAt);
  if (o.delayMs !== undefined) out.delay_ms = checkDuration('options.delayMs', o.delayMs);
  if (o.priority !== undefined) out.priority = checkInt('options.priority', o.priority, -32_768, 32_767);
  const maxAttempts = o.maxAttempts ?? task.options.maxAttempts;
  if (maxAttempts !== undefined) out.max_attempts = checkInt('options.maxAttempts', maxAttempts, 1, 1000);
  const retry = o.retry ?? task.options.retry;
  if (retry !== undefined) out.retry = retryPolicyJson('options.retry', retry);
  if (o.idempotencyKey !== undefined) out.idempotency_key = checkText('options.idempotencyKey', o.idempotencyKey, 512);
  if (o.headers !== undefined) out.headers = checkHeaders('options.headers', o.headers);
  const deadlines = o.deadlines ?? task.options.deadlines;
  if (deadlines !== undefined) out.deadlines = deadlinesJson('options.deadlines', deadlines);
  return out;
}

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

function checkUuid(field: string, value: unknown): string {
  if (typeof value !== 'string' || !UUID.test(value)) throw new ValueProfileError(field, 'must be a task id (a UUID)');
  return value.toLowerCase();
}

/** A send's target as the engine takes it: `{"task_id"}` or `{"queue", "idempotency_key"}`. */
export function targetJson(target: SendTarget): string {
  if (typeof target === 'string') return JSON.stringify({ task_id: checkUuid('target', target) });
  if (typeof target === 'object' && target !== null) {
    const t = target as { taskId?: unknown; queue?: unknown; idempotencyKey?: unknown };
    if (t.taskId !== undefined) return JSON.stringify({ task_id: checkUuid('target.taskId', t.taskId) });
    if (t.queue !== undefined || t.idempotencyKey !== undefined) {
      return JSON.stringify({ queue: checkName('target.queue', t.queue), idempotency_key: checkText('target.idempotencyKey', t.idempotencyKey, 512) });
    }
  }
  throw new ValueProfileError('target', 'must be a task id, { taskId } or { queue, idempotencyKey }');
}

/**
 * A message's payload, checked for what a receive stores (contract, E06's bounds): wrapped in its
 * outcome, `{"outcome": "value", "value": payload}`, 31 bytes and one level more.
 */
export function messageJson(payload: unknown): string {
  const text = encodeJson('payload', payload, MAX_JSON_BYTES - 31);
  if (depthOf(JSON.parse(text)) > MAX_DEPTH - 1) {
    throw new ValueProfileError('payload', `must not nest deeper than ${MAX_DEPTH - 1} levels: a receive stores it inside its outcome, one level more`);
  }
  return text;
}

function depthOf(value: unknown): number {
  if (value === null || typeof value !== 'object') return 0;
  let deepest = 0;
  for (const item of Object.values(value)) deepest = Math.max(deepest, depthOf(item));
  return deepest + 1;
}

/**
 * What spawn sends for `task`, a definition of this app (its codec, queue and version, as enqueue
 * takes them) or a task's name (another application's or SDK's: no codec, `handlerVersion` or 1,
 * and the engine's default queue, the caller's, unless `queue` names one).
 */
export function spawnRequest(task: TaskHandle<any, any> | string, payload: unknown, options: SpawnByNameOptions): { task: string; payload: string; options: string } {
  let handle: Pick<TaskHandle<any, any>, 'name' | 'version' | 'options'> & { queue: string | undefined };
  let encoded = payload;
  if (typeof task === 'string') {
    handle = { name: checkName('task', task), queue: undefined, version: checkInt('options.handlerVersion', options.handlerVersion ?? 1, 1, 2_147_483_647), options: {} };
  } else {
    if (options.handlerVersion !== undefined) throw new ValueProfileError('options.handlerVersion', 'is for a task given by its name: a definition has its version');
    handle = task;
    if (task.options.codec) encoded = task.options.codec.encode(payload);
  }
  const opts = enqueueOptions(handle as TaskHandle<any, any>, options) as { [key: string]: JsonValue };
  const queue = options.queue ?? handle.queue;
  if (queue !== undefined) opts.queue = checkName('options.queue', queue);
  return { task: handle.name, payload: encodeJson('payload', encoded), options: encodeJson('options', opts) };
}

/** Why `pg` can't carry one of the URL's settings, and what to do instead. */
function urlSetting(key: (typeof URL_SETTINGS)[number]): string {
  const ignored = `node-postgres takes the URL's ${key} over this setting, even when the URL has none`;
  if (key !== 'password') return `${ignored}: give it in the URL`;
  return (
    `${ignored}, and a callback couldn't reach the lease thread's connection (a function can't cross threads): ` +
    'give the password in the URL, or in PGPASSWORD or ~/.pgpass, which node-postgres reads when the URL has none'
  );
}

/** Creates an App: `const app = connect(process.env.DATABASE_URL)`. */
export function connect(options: AppOptions | string = {}): App {
  return new App(options);
}
