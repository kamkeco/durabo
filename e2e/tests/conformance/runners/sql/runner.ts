// The SQL reference runner: a complete Ripresa worker that calls the ripresa_v1 functions
// directly, with no SDK, following the SDK steps of docs/design/core-contract.md section 6. It is
// the example SDK authors read (conformance/README.md walks through it), and the runner every
// scenario's golden was first generated with. Comments cite the contract's step numbers.
//
// JSON stays text end to end: the runner never decodes a payload, checkpoint or result into
// JavaScript values, so it can't lose precision or reorder anything an SDK's codec might.

import { randomUUID } from 'node:crypto';

import pg from 'pg';

import {
  type Command, durationMs, encodeTagged, type HandlerOutcome, instant, type Instruction, type KillPoint, operationName, optionsInUnit, PROTOCOL,
  Protocol, setDurationUnit, type StartCommand, ValueProfileError, type WorkerOptions, untilContinuedOrAborted } from '../protocol.ts';

const SUPPORTS = ['step', 'group', 'sleep', 'complete', 'fail', 'block', 'keep_going', 'transaction', 'spawn', 'send', 'receive', 'wait', 'continue_as_new', 'patch',
          // The APIs beyond the core it ships (runners.json `ships`): E22's budgets, E07's listener (T26).
          'agents', 'wake_ups'];
const RAW = (text: string): string => text;
// jsonb, json and timestamptz arrive as the text PostgreSQL sent; bigints as decimal text.
pg.types.setTypeParser(3802, RAW);
pg.types.setTypeParser(114, RAW);
pg.types.setTypeParser(1184, RAW);

/** A step's E22 budget (scenario-format.md, `step`'s `budget`): what it reserves, under which keys, and the usage it settles at. */
interface Budgeted {
  reserve: unknown;
  keys?: string[];
  usage?: unknown;
}

export interface Lease {
  taskId: string;
  epoch: string;
  token: string;
}

interface Claimed {
  task_id: string;
  epoch: string;
  lease_token: string;
  queue: string;
  task: string;
  /** The task's handler version (E04, E11): its handler is `<task>@<version>` above 1. */
  handler_version: string;
  payload: string;
  /** ISO 8601, as jsonb writes it: the post-lock time the lease was computed from, or null from an engine without it. */
  now: string | null;
  lease_expires_at: string;
  /** The task's parent (a spawned child), or null. */
  parent_id: string | null;
  /** The claim gave up on heads another transaction held: claim again at once. */
  more: boolean;
  /** The task's run: 1, then one more after each continue_as_new (contract section 6, item 20). */
  run: string;
}

export interface Running {
  lease: Lease;
  abort: AbortController;
  /** Real time of the last successful renewal (step 5's local deadline). */
  renewedAt: number;
  /** A `stuck` step body runs (round 10, item 4): it ignores its abort, so the process exits at the deadline. */
  stuck?: boolean;
  /** The handler settled with escaped steps left (item 9): they are aborted and no longer renewed for. */
  ending?: boolean;
  /** The steps the handler started without awaiting them (round 10, item 4), and what aborts them. */
  escaped?: { abort: AbortController; work: Array<Promise<unknown>> };
}

interface StoredCheckpoint {
  kind: string;
  name: string;
  value: string;
  /** A step's value under "ok", as jsonb text, or null. */
  ok: string | null;
}

/** Why a handler stopped early: the lease is gone, the task was cancelled, or the worker is stopping. */
// (No constructor parameter properties here: Node runs this file with type stripping only.)
class Stop extends Error {
  readonly outcome: HandlerOutcome;
  constructor(outcome: HandlerOutcome) {
    super(outcome);
    this.outcome = outcome;
  }
}

/** The handler's own cancellation of a durable call (round 10, item 4; contract section 6, item 19(c)). */
class HandlerCancelled extends Error {}

/** A user error raised by a step or by the handler: what `fail` writes. */
class UserError extends Error {
  readonly error: { type: string; message: string; original_type?: string };
  readonly retryable: boolean;
  readonly op: number | undefined;
  constructor(error: { type: string; message: string; original_type?: string }, retryable: boolean, op?: number) {
    super(error.message);
    this.error = error;
    this.retryable = retryable;
    this.op = op;
  }
}

/**
 * The SDK's own error for a result, step value or error the value profile refuses (the engine
 * answered SQLSTATE class 22, or the runner refused it first): `value_profile`, which fails the
 * task as non-retryable (OI-12). Its message is the SDK's own wording; goldens compare its type.
 */
function profileError(cause: unknown, op?: number): UserError {
  return new UserError({ type: 'value_profile', message: diagnostic(cause) }, false, op);
}

/**
 * Input-decoding SQLSTATEs, whose PostgreSQL message quotes the offending value: an SDK reports
 * the SQLSTATE and a fixed description of its own instead (contract section 6, item 18).
 */
const INPUT_DECODING: Record<string, string> = {
  '22P02': 'invalid input syntax', '22P05': 'untranslatable character', '22021': 'character not in repertoire',
  '22003': 'numeric value out of range', '22007': 'invalid datetime format', '22008': 'datetime field overflow',
};

/** An error's message for a diagnostic: never a value an input-decoding message would quote. */
function diagnostic(cause: unknown): string {
  const code = sqlstate(cause);
  if (code !== undefined && INPUT_DECODING[code] !== undefined) return `SQLSTATE ${code}: ${INPUT_DECODING[code]}`;
  return (cause as Error).message;
}

/** A step's outcome: its value as stored JSON text, or the error it raised; `live` when it ran in this attempt. */
type StepOutcome = ({ ok: string } | { error: { type: string; message: string; original_type?: string }; retryable: boolean }) & { live: boolean };

/**
 * A replay met another operation than the one the history has at `seq`, or one its record doesn't
 * fit (`why`, E06's SDK rule 3): nondeterminism (step 6).
 */
class Diverged extends Error {
  readonly seq: number;
  readonly kind: string;
  readonly name: string;
  readonly stored: StoredCheckpoint;
  readonly why: string | undefined;
  constructor(seq: number, kind: string, name: string, stored: StoredCheckpoint, why?: string) {
    super(`operation ${seq} diverged`);
    this.seq = seq;
    this.kind = kind;
    this.name = name;
    this.stored = stored;
    this.why = why;
  }
}

/**
 * The checks a replayed receive or child wait gets beyond its kind, name and shape, each named so a
 * broken runner can skip one (runners/broken.ts): E06's SDK rule 3 (`timeout`, `mode`, `count`,
 * `index`, `child`) and rule 7 (`rows`).
 */
export type WaitCheck = 'timeout' | 'mode' | 'count' | 'index' | 'child' | 'rows';

/** A stored checkpoint the runner can't decode (step 6). */
class Undecodable extends Error {
  readonly seq: number;
  readonly stored: StoredCheckpoint;
  constructor(seq: number, stored: StoredCheckpoint) {
    super(`operation ${seq} can't be decoded`);
    this.seq = seq;
    this.stored = stored;
  }
}

/** A step's name and timeout, checked before the step takes its number (conformance/runner-protocol.md). */
function checkName(ins: Instruction, op: number): string {
  try {
    if (ins.timeout_ms !== undefined) durationMs(ins.timeout_ms, 'timeout_ms');
    return operationName(ins.name, 'name');
  } catch (error) {
    if (error instanceof ValueProfileError) throw profileError(error, op);
    throw error;
  }
}

/**
 * A durable-operation call answered `conflict`: its seq holds another kind or name. Any of them can
 * (contract section 5, "Durable operations"), and it always means nondeterminism (step 6).
 */
class Conflict extends Error {
  readonly seq: number;
  readonly kind: string;
  readonly name: string;
  constructor(seq: number, kind: string, name: string) {
    super(`conflict at operation ${seq}`);
    this.seq = seq;
    this.kind = kind;
    this.name = name;
  }
}

/**
 * Errors after which the same call is sent again: a lost connection (the socket's error, such as
 * ECONNRESET, or the server's class 08 or 57P01), a deadlock, a serialization failure. Every engine
 * call is its own transaction, and a lease-owned call repeated after its first run committed gets
 * that run's answer (OI-15, contract section 3), so the repeat is safe even when the first run's
 * reply was lost.
 */
function retriable(error: unknown): boolean {
  if (!(error instanceof pg.DatabaseError)) return true; // the connection failed, not the statement
  const code = sqlstate(error) ?? '';
  return code.startsWith('08') || code === '57P01' || code === '40001' || code === '40P01';
}

/**
 * Which per-task bound an RP003 names, from its CONSTRAINT field only (E06's SDK rule 8): the queue
 * setting `max_task_children` or `max_task_messages`; null when the engine named neither.
 */
function taskBound(error: unknown): 'children' | 'messages' | null {
  const constraint = (error as { constraint?: unknown }).constraint;
  return constraint === 'max_task_children' ? 'children' : constraint === 'max_task_messages' ? 'messages' : null;
}

/** The SQLSTATE of an error the server sent; undefined for anything else (a socket's ECONNRESET). */
function sqlstate(error: unknown): string | undefined {
  return error instanceof pg.DatabaseError ? error.code : undefined;
}

/**
 * Microseconds since 1970 of an ISO 8601 time with Z or an offset, as ripresa.iso() and jsonb write
 * them. Exact: a stored wake time has microseconds, which a JavaScript Date would drop.
 */
export function micros(text: string): bigint | undefined {
  const m = /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,6}))?(?:Z|([+-])(\d{2}):(\d{2})(?::(\d{2}))?)$/.exec(text);
  if (m === null) return undefined;
  const day = new Date(0);
  day.setUTCFullYear(Number(m[1]), Number(m[2]) - 1, Number(m[3]));
  day.setUTCHours(Number(m[4]), Number(m[5]), Number(m[6]), 0);
  const offset = m[8] === undefined ? 0 : (m[8] === '-' ? -1 : 1) * (Number(m[9]) * 3600 + Number(m[10]) * 60 + Number(m[11] ?? 0));
  return (BigInt(day.getTime()) - BigInt(offset) * 1000n) * 1000n + BigInt((m[7] ?? '').padEnd(6, '0'));
}

const SAFE = 9_007_199_254_740_991n;
const NUMBER = /-?(\d+)(?:\.(\d+))?(?:[eE]([+-]?\d+))?/y;

/**
 * Whether every number in the JSON text is within ±(2^53 − 1), compared exactly: what every SDK
 * decodes without changing it (STATUS, numbers). A stored value outside that can't be decoded.
 */
export function numbersInProfile(text: string): boolean {
  for (let i = 0; i < text.length; i++) {
    const c = text[i]!;
    if (c === '"') {
      for (i++; i < text.length && text[i] !== '"'; i++) if (text[i] === '\\') i++;
      continue;
    }
    if (c !== '-' && (c < '0' || c > '9')) continue;
    NUMBER.lastIndex = i;
    const m = NUMBER.exec(text);
    if (m === null) continue;
    i += m[0].length - 1;
    const mantissa = BigInt(m[1]! + (m[2] ?? ''));
    const exponent = BigInt(m[3] ?? '0') - BigInt((m[2] ?? '').length);
    if (mantissa !== 0n && (exponent >= 0n ? mantissa * 10n ** exponent > SAFE : mantissa > SAFE * 10n ** -exponent)) return false;
  }
  return true;
}

/**
 * A step failure as the handler receives it (review B4): its type and message, and for an error
 * class the SDK can't rebuild, `StepError` with the original's type (STATUS, "Step failures replay
 * exactly"). Its record in a checkpoint adds `retryable: false` for one that isn't: what the SQL
 * runner, which has no classes, rebuilds a replay's retryability from.
 */
type Failure = { type: string; message: string; original_type?: string; retryable?: boolean };

/** Whether a `step` instruction catches its failure: `"caught": true`, or what the handler receives. */
function catches(ins: Instruction): boolean {
  return ins.caught === true || (ins.caught !== null && typeof ins.caught === 'object');
}

/** A step checkpoint's envelope, exactly one of {"ok"} and {"error": {type, message}}; undefined if it isn't one. */
function stepEnvelope(text: string): { ok?: unknown; error?: Failure } | undefined {
  const value = JSON.parse(text) as unknown;
  if (value === null || typeof value !== 'object' || Array.isArray(value)) return undefined;
  const keys = Object.keys(value);
  if (keys.length !== 1) return undefined;
  if (keys[0] === 'ok') return value;
  const error = (value as { error?: { type?: unknown; message?: unknown } }).error;
  if (keys[0] !== 'error' || error === null || typeof error !== 'object') return undefined;
  return typeof error.type === 'string' && typeof error.message === 'string' ? value as { error: Failure } : undefined;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

/** A codec id (contract, "Changing workflow code (E11)", Encodings). */
const CODEC_ID = /^[a-z0-9][a-z0-9._-]{0,62}\/[1-9][0-9]{0,8}$/;

/**
 * The codec reader (E11, Encodings; conformance/vectors/codec-envelopes.json): a value that isn't a
 * top-level object with a `$codec` member is itself; one that is must be exactly `$codec` and
 * `data` with a well-formed id, and only `plain/1`, the one codec this runner has, gives a value:
 * its `data`, unwrapped once. Undefined otherwise: the value is undecodable. Parsed exactly (no
 * number goes through a double); a value without an envelope stays the text it was.
 */
export function codecRead(text: string): string | undefined {
  const members = topMembers(text);
  if (members === undefined || !members.has('$codec')) return text;
  if (members.size !== 2 || !members.has('data')) return undefined; // a malformed envelope
  const id = JSON.parse(members.get('$codec')!) as unknown;
  if (typeof id !== 'string' || !CODEC_ID.test(id) || id !== 'plain/1') return undefined; // a malformed id, or a codec it lacks
  return members.get('data')!;
}

/** The codec writer: a value whose top level is an object with a `$codec` member is stored escaped as plain/1. */
export function escaped(text: string): string {
  return topMembers(text)?.has('$codec') === true ? `{"$codec":"plain/1","data":${text}}` : text;
}

/**
 * A JSON object's members as the raw text of each value, by key; undefined for any other value.
 * Scanned, not parsed, so every number keeps its text (the runner never decodes values).
 */
function topMembers(text: string): Map<string, string> | undefined {
  let i = 0;
  const ws = (): void => {
    while (i < text.length && ' \t\n\r'.includes(text[i]!)) i++;
  };
  const string = (): void => { // at the opening quote: past the closing one
    for (i++; i < text.length && text[i] !== '"'; i++) if (text[i] === '\\') i++;
    i++;
  };
  ws();
  if (text[i] !== '{') return undefined;
  i++;
  const out = new Map<string, string>();
  ws();
  if (text[i] === '}') return out;
  for (;;) {
    ws();
    const keyAt = i;
    string();
    const key = JSON.parse(text.slice(keyAt, i)) as string;
    ws();
    i++; // the colon
    ws();
    const start = i;
    let depth = 0;
    while (i < text.length) {
      const c = text[i]!;
      if (c === '"') {
        string();
        if (depth === 0) break;
        continue;
      }
      if (c === '{' || c === '[') depth++;
      else if (c === '}' || c === ']') {
        if (depth === 0) break;
        depth--;
        if (depth === 0) {
          i++;
          break;
        }
      } else if (c === ',' && depth === 0) break;
      i++;
    }
    out.set(key, text.slice(start, i).trim());
    ws();
    if (text[i] === ',') {
      i++;
      continue;
    }
    return out;
  }
}

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

/**
 * E06's SDK rule 3: a stored spawn, send, receive or wait value in exactly the engine's form, keys,
 * types and bounds; anything else is undecodable. (Parsed only to check its shape: the value the
 * handler gets stays the stored text.)
 */
function e06Value(kind: string, text: string): boolean {
  let v: unknown;
  try {
    v = JSON.parse(text);
  } catch {
    return false;
  }
  if (!isRecord(v)) return false;
  const keys = Object.keys(v).sort().join(',');
  if (kind === 'spawn') return keys === 'created,task_id' && typeof v.task_id === 'string' && UUID.test(v.task_id) && typeof v.created === 'boolean';
  if (kind === 'send') {
    return keys === 'delivery,task_id' && (v.task_id === null || (typeof v.task_id === 'string' && UUID.test(v.task_id)))
      && ['delivered', 'queued', 'finished', 'not_found'].includes(String(v.delivery));
  }
  if (v.outcome === 'timeout' || v.outcome === 'cancelled') return keys === 'outcome';
  if (v.outcome !== 'value' || keys !== 'outcome,value') return false;
  if (kind === 'receive') return true;
  const w = v.value;
  if (!isRecord(w)) return false;
  const count = w.count;
  if (w.mode === 'all') return Object.keys(w).sort().join(',') === 'count,mode' && Number.isInteger(count) && (count as number) >= 1 && (count as number) <= 1000;
  return w.mode === 'first' && Object.keys(w).sort().join(',') === 'count,index,mode' && count === 1 && Number.isInteger(w.index) && (w.index as number) >= 0 && (w.index as number) <= 999;
}

export class SqlRunner {
  readonly protocol = new Protocol();
  readonly workerId = randomUUID();
  pool!: pg.Pool;
  renewer!: pg.Client;
  options!: WorkerOptions;
  handlers: Record<string, Instruction[]> = {};
  readonly running = new Map<string, Running>();
  stopping = false;
  config!: pg.ClientConfig;
  #loops: Array<Promise<void>> = [];

  async connectRenewer(): Promise<pg.Client> {
    const client = new pg.Client(this.config);
    client.on('error', (error) => process.stderr.write(`renewal connection lost: ${error.message}\n`));
    await client.connect();
    return client;
  }

  /** Runs `body` until the worker stops; an error is logged and the loop goes on after a pause. */
  async loop(name: string, until: () => boolean, body: () => Promise<number>): Promise<void> {
    while (!until()) {
      let pause: number;
      try {
        pause = await body();
      } catch (error) {
        process.stderr.write(`${name}: ${(error as Error).message}\n`);
        pause = 100;
      }
      if (pause > 0) await new Promise((r) => setTimeout(r, pause));
    }
  }

  constructor() {
    this.protocol.onCommand((command) => {
      this.handle(command).catch((error: unknown) => {
        this.protocol.emit({ event: 'fatal', message: String((error as Error).stack ?? error) });
        process.exit(70);
      });
    });
  }

  async handle(command: Command): Promise<void> {
    switch (command.type) {
      case 'start': return this.start(command);
      case 'enqueue': return this.enqueue(command);
      case 'cancel': {
        const { rows } = await this.pool.query<{ status: string }>('select ripresa_v1.cancel($1) as status', [command.task_id]);
        this.protocol.emit({ event: 'cancel_result', id: command.id, status: rows[0]!.status });
        return;
      }
      case 'send': return this.produceSend(command);
      case 'stop': return this.stop(command.id);
      default: return;
    }
  }

  // Step 1: check the protocol, register, then run the claim, tick and renew loops.
  async start(command: StartCommand): Promise<void> {
    if (command.protocol !== PROTOCOL) throw new Error(`runner protocol ${PROTOCOL}, suite sent ${command.protocol}`);
    this.options = command.worker;
    this.handlers = command.handlers;
    setDurationUnit(command.duration_unit); // the SDK API unit the scenario is for: a fraction refused (ms) or rounded up (s)
    // Step 5: every connection gets a statement timeout well under lease_ms / 3.
    const timeout = Math.max(500, Math.floor(this.options.lease_ms / 4));
    // In the startup packet's `options`, as the Python SDK sends it: a transaction pooler refuses a
    // statement_timeout startup parameter, and drops `options` (PgBouncer with ignore_startup_parameters
    // = options), when the pooled role carries the setting instead (core contract, section 6, item 2).
    const config = { connectionString: command.database_url, options: `-c statement_timeout=${timeout}`, keepAlive: true };
    this.pool = new pg.Pool({ ...config, max: this.options.concurrency + 2 });
    this.pool.on('error', (error) => process.stderr.write(`idle connection lost: ${error.message}\n`));
    this.config = config;
    this.renewer = await this.connectRenewer();
    const range = await this.pool.query<{ min: number; max: number }>('select * from ripresa_v1.protocol_range()');
    if (range.rows[0]!.min > 1 || range.rows[0]!.max < 1) throw new Error('the engine does not speak protocol 1');
    await this.pool.query('select ripresa_v1.register_worker($1, $2)', [this.workerId, JSON.stringify({
      queues: this.options.queues, capabilities: this.capabilities(), sdk: 'ripresa-sql-reference', pid: process.pid,
    })]);
    if (this.options.wake_ups === true) await this.listen(command.database_url);
    this.#loops = [this.claimLoop(), this.tickLoop(), this.renewLoop()];
    this.protocol.emit({ event: 'ready', runner: 'sql', protocol: PROTOCOL, supports: SUPPORTS });
  }

  /** The (task, version) pairs this worker serves (E04): a handler `job@2` is version 2 of job (E11). */
  capabilities(): Array<{ task: string; version: number }> {
    return Object.keys(this.handlers).sort().map((key) => {
      const at = key.lastIndexOf('@');
      return at < 0 ? { task: key, version: 1 } : { task: key.slice(0, at), version: Number(key.slice(at + 1)) };
    });
  }

  // The producer side: enqueue and cancel through ripresa_v1, as a client library would.
  async enqueue(command: Extract<Command, { type: 'enqueue' }>): Promise<void> {
    try {
      const payload = escaped(encodeTagged(command.payload ?? null, 'payload') ?? 'null');
      const options = encodeTagged(optionsInUnit(command.options ?? {}), 'options') ?? '{}';
      const send = async (client: pg.Pool | pg.PoolClient): Promise<Array<{ task_id: string; created: boolean }>> => (await client.query<{ task_id: string; created: boolean }>(
        'select task_id, created from ripresa_v1.enqueue($1, $2, $3::jsonb, $4::jsonb)', [command.queue, command.task, payload, options])).rows;
      const rows = command.transaction === undefined ? await send(this.pool) : await this.inCallerTransaction(command.transaction, send);
      this.protocol.emit({ event: 'enqueued', id: command.id, task_id: rows[0]!.task_id, created: rows[0]!.created });
    } catch (error) {
      // E11: a drained (queue, task, version) refuses the enqueue (RP004), never retried.
      if (sqlstate(error) === 'RP004') {
        this.protocol.emit({ event: 'rejected', id: command.id, error: 'version_drained', message: diagnostic(error) });
        return;
      }
      // Input the value profile excludes: refused here (no JSON form) or by the engine (class 22).
      if (!(error instanceof ValueProfileError) && !sqlstate(error)?.startsWith('22')) throw error;
      this.protocol.emit({ event: 'rejected', id: command.id, error: 'value_profile', message: diagnostic(error) });
    }
  }

  /**
   * A producer call inside a transaction its caller owns (review F12): the caller's own connection,
   * begun and ended by the caller, the call made on it, and no retry inside it (contract section 6,
   * item 17). Ends with `end`, or rolls back when the call failed.
   */
  async inCallerTransaction<R>(end: 'commit' | 'rollback', work: (client: pg.PoolClient) => Promise<R>): Promise<R> {
    const client = await this.pool.connect();
    try {
      await client.query('begin');
      const out = await work(client);
      await client.query(end);
      return out;
    } catch (error) {
      await client.query('rollback').catch(() => {});
      throw error;
    } finally {
      client.release();
    }
  }

  // Step 2: claim up to the free slots; when nothing comes, wait a poll interval.
  async claimLoop(): Promise<void> {
    let turn = 0;
    await this.loop('claim', () => this.stopping, async () => {
      const free = this.options.concurrency - this.running.size;
      if (free <= 0) return this.options.poll_ms;
      const queue = this.options.queues[turn++ % this.options.queues.length]!;
      const sent = Date.now();
      // `now` and `lease_expires_at` go through to_jsonb, which writes ISO 8601 whatever the
      // session's DateStyle (an engine without the `now` column gives null there).
      const { rows } = await this.pool.query<Claimed>(
        `select c.task_id, c.epoch::text as epoch, c.lease_token, c.queue, c.task, c.handler_version::text as handler_version, c.payload, c.parent_id, j ->> 'now' as now,
                j ->> 'lease_expires_at' as lease_expires_at, c.more, c.run::text as run
           from ripresa_v1.claim($1, $2, $3, $4, $5) as c cross join lateral (select to_jsonb(c) - 'payload' as j) as x`,
        [this.workerId, queue, JSON.stringify(this.capabilities()), free, this.options.lease_ms]);
      // A claim reply that arrives with less than half the lease left, measured from when the claim
      // was sent, is dropped without running the task and without releasing it: its lease runs out
      // and tick recovers the task (contract section 6, item 5; round 10, item 4). One that arrives
      // once the worker is stopping is given back.
      const late = Date.now() - sent > this.options.lease_ms / 2;
      // The give-up row (contract section 7; STATUS, "A claim reports work it couldn't take"): a
      // claim that stopped at its bound of 100 heads not taken with nothing claimed returns one row
      // whose task_id is null, more = true. It is no task: skip it, and claim again after a backoff,
      // 10 ms doubling to 1 s while claims keep giving up.
      const tasks = rows.filter((r) => r.task_id !== null);
      for (const row of tasks) this.launch(row, late ? 'late' : this.stopping ? 'stopping' : undefined);
      if (tasks.length === 0 && rows.length > 0) {
        this.#giveUp = Math.min(Math.max(10, this.#giveUp * 2), 1000);
        return this.#giveUp;
      }
      this.#giveUp = 0;
      // Rows with more = true: the claim gave up on heads others held, so claim again at once for
      // the slots still free (contract section 6, item 3). This runner does after any claim that got work.
      if (tasks.some((r) => r.more)) return 0;
      if (tasks.length > 0) return 0;
      return this.#listener === undefined ? this.options.poll_ms : await this.waitForWork();
    });
  }

  /** The give-up backoff's current delay in ms: 0 until a claim gives up. */
  #giveUp = 0;

  // E07's listener, with wake_ups on (contract, "Notifications (E07)", the listener; T26): a session
  // of its own that LISTENs on its queues' wake channels and arms them when a claim finds nothing.
  #listener: pg.Client | undefined;
  #channels: string[] = [];
  /** Set by a notification on a wake channel; cleared before each arm, so one between arm and sleep isn't missed. */
  #notified = false;
  #wake: (() => void) | undefined;

  async listen(url: string): Promise<void> {
    const listener = new pg.Client({ connectionString: url, keepAlive: true });
    listener.on('error', (error) => process.stderr.write(`listener lost: ${error.message}\n`));
    listener.on('notification', (n) => {
      if (!n.channel.startsWith('ripresa_wake_')) return;
      this.#notified = true;
      this.#wake?.();
    });
    await listener.connect();
    const { rows } = await listener.query<{ channel: string }>('select channel from ripresa_v1.queue_channels($1::text[])', [this.options.queues]);
    this.#channels = [...new Set(rows.map((r) => r.channel))];
    for (const channel of this.#channels) {
      if (!/^ripresa_wake_[0-9]{1,2}$/.test(channel)) throw new Error(`queue_channels answered ${channel}, no wake channel`);
      await listener.query(`listen ${channel}`); // lowercase: no quoting
    }
    this.#listener = listener;
  }

  /**
   * With nothing claimed: arm the queues' shards (wake_arm) and, when every one is armed or covered,
   * sleep until a notification or the safety poll (poll_ms), then give the keys up (wake_release)
   * before claiming again; `work` claims at once, `locked` and `retry` after a short back-off. A
   * dropped notification costs only the safety poll's latency. Returns the claim loop's pause.
   */
  async waitForWork(): Promise<number> {
    const listener = this.#listener!;
    const work = JSON.stringify(this.options.queues.map((queue) => ({ queue, capabilities: this.capabilities() })));
    this.#notified = false;
    const { rows } = await listener.query<{ channel: string; key: string | null; state: string }>(
      'select channel, key, state from ripresa_v1.wake_arm($1::text[], $2::jsonb)', [this.#channels, work]);
    const armed = rows.filter((r) => r.key === 'arm').map((r) => r.channel);
    const covered = rows.filter((r) => r.key === 'cover').map((r) => r.channel);
    const asleep = rows.length > 0 && rows.every((r) => r.state === 'armed' || r.state === 'covered');
    if (asleep && !this.#notified && !this.stopping) {
      await new Promise<void>((resolve) => {
        const timer = setTimeout(resolve, this.options.poll_ms);
        this.#wake = () => {
          clearTimeout(timer);
          resolve();
        };
      });
    }
    this.#wake = undefined;
    if (armed.length + covered.length > 0) await listener.query('select * from ripresa_v1.wake_release($1::text[], $2::text[])', [armed, covered]);
    return asleep || rows.some((r) => r.state === 'work') ? 0 : 10;
  }

  // Step 3: tick at least once a second, busy or not, so expired leases get reaped.
  async tickLoop(): Promise<void> {
    await this.loop('tick', () => this.stopping, async () => {
      await this.pool.query('select * from ripresa_v1.tick($1)', [this.workerId]);
      return Math.min(1000, this.options.poll_ms * 10);
    });
  }

  // Step 4: renew every held lease in one call every lease_ms / 3, on its own connection.
  // Step 5: abort a handler whose lease hasn't been renewed for 2 × lease_ms / 3. An SDK also exits
  // the process if an aborted handler is still running at its lease deadline (STATUS, SDK lease
  // safety). This runner runs no user code and its handlers stop as soon as they are aborted, so by
  // the coordinator's decision it needn't, except for a `stuck` step body, the stand-in for user code
  // that ignores its abort (round 10, item 4): with one running in an aborted attempt, it exits with
  // status 70 at the deadline less item 7's margin, as an SDK does (contract section 6, items 7, 8).
  async renewLoop(): Promise<void> {
    const every = Math.floor(this.options.lease_ms / 3);
    const deadline = (2 * this.options.lease_ms) / 3;
    const margin = Math.min(1000, Math.max(100, 0.05 * this.options.lease_ms));
    let renewing: Promise<void> | undefined;
    while (!this.stopping || this.running.size > 0) {
      await new Promise((r) => setTimeout(r, Math.min(every, 250)));
      // The local deadline holds even while a renewal hangs (contract section 6, item 7).
      for (const r of this.running.values()) {
        if (Date.now() - r.renewedAt > deadline) r.abort.abort(new Stop('lease_lost'));
        if (r.stuck === true && (r.abort.signal.aborted || r.ending === true) && Date.now() - r.renewedAt >= deadline - margin) this.exitStuck(r);
      }
      if (renewing !== undefined) continue; // one renewal at a time
      // Only work that hasn't been aborted is renewed (items 6 and 9).
      const due = [...this.running.values()].filter((r) => !r.abort.signal.aborted && r.ending !== true && Date.now() - r.renewedAt >= every);
      if (due.length === 0) continue;
      renewing = this.renew(due).finally(() => {
        renewing = undefined;
      });
    }
  }

  /** One renew call for `due`; each answer goes to the attempt it was sent for, if that attempt still runs. */
  async renew(due: Running[]): Promise<void> {
    const leases = due.map((r) => ({ task_id: r.lease.taskId, epoch: Number(r.lease.epoch), lease_token: r.lease.token }));
    const sentAt = Date.now();
    try {
      const { rows } = await this.renewer.query<{ task_id: string; status: string }>(
        'select task_id, status from ripresa_v1.renew($1, $2, $3)', [this.workerId, JSON.stringify(leases), this.options.lease_ms]);
      for (const row of rows) {
        const r = due.find((d) => d.lease.taskId === row.task_id);
        if (r !== undefined && this.running.get(row.task_id) === r) this.renewed(r, row.status, sentAt);
      }
    } catch (error) {
      process.stderr.write(`renew failed: ${(error as Error).message}\n`);
      await this.renewer.end().catch(() => {});
      this.renewer = await this.connectRenewer().catch(() => this.renewer);
    }
  }

  /** What a renewal said about one lease: `lost` stops the handler; `cancel_requested` renewed it, and stops it too. */
  renewed(r: Running, status: string, sentAt: number): void {
    if (status === 'lost') {
      r.abort.abort(new Stop('lease_lost'));
      return;
    }
    // busy: another transaction holds the task's row, and renew didn't wait for it (E03). Not a
    // renewal: the lease is kept, and the next pass asks again.
    if (status === 'busy') return;
    r.renewedAt = sentAt; // measured from when the renewal was sent
    if (status === 'cancel_requested') r.abort.abort(new Stop('cancelled'));
  }

  launch(row: Claimed, why?: 'late' | 'stopping'): void {
    const lease: Lease = { taskId: row.task_id, epoch: row.epoch, token: row.lease_token };
    const running: Running = { lease, abort: new AbortController(), renewedAt: Date.now() };
    if (why === 'late') running.abort.abort(new Stop('lease_lost')); // dropped: nothing runs, nothing is called
    else if (why === 'stopping') running.abort.abort(new Stop('released')); // released before the handler starts
    this.running.set(row.task_id, running);
    this.runTask(row, running)
      .catch((error: unknown) => {
        process.stderr.write(`task ${row.task_id}: ${(error as Error).stack ?? String(error)}\n`);
        return 'aborted' as const;
      })
      .then((outcome) => {
        this.running.delete(row.task_id);
        this.protocol.emit({ event: 'handler_done', task_id: row.task_id, attempt: Number(row.epoch), outcome });
      });
  }

  // Steps 6 and 7: replay from the checkpoints, run the instructions, then complete or fail.
  async runTask(row: Claimed, running: Running): Promise<HandlerOutcome> {
    const { lease, abort } = running;
    const attempt = Number(lease.epoch);
    const at = (point: KillPoint, op?: number, name?: string): Promise<void> =>
      this.checkpointGate(point, lease, attempt, abort.signal, op, name);
    try {
      if (abort.signal.aborted) throw abort.signal.reason as Error;
      const claimedAt = this.claimTime(row);
      await at('after_claim');
      const stored = await this.loadCheckpoints(lease.taskId);
      // E11's SDK rule 2 (contract, "Changing workflow code (E11)", Patches): at every attempt above
      // epoch 1, the run's outline with its first page of checkpoints: its highest seq and its
      // patches, which a patch's answer reads. At epoch 1 there is no history.
      const outline = attempt > 1 ? await this.replayOutline(lease.taskId) : { lastSeq: -1, patches: [] as string[] };
      // Step 6: a payload the SDK can't decode exactly quarantines this task, never its batch; so
      // does one its codec can't read (E11, Encodings: a codec envelope it doesn't have).
      const payload = this.decodeValue(row.payload);
      if (payload === undefined) return await this.undecodablePayload(lease);
      // A claimed task this worker has no handler for is quarantined (contract section 6, item 17).
      const version = row.handler_version ?? '1';
      if (!((version === '1' ? row.task : `${row.task}@${version}`) in this.handlers)) return await this.unknownTask(lease, row.task);
      const instructions = this.instructionsFor(row.task, version);
      let seq = 0;
      // E11's patches (SDK rules 3 and 4): this attempt's answers by id, and the patches taken and
      // not yet recorded, each with the seq k it was taken at.
      const answers = new Map<string, boolean>();
      const taken: Array<{ id: string; k: number; op: number }> = [];
      const values: Array<[string, string]> = []; // each step's value, live or replayed, for "echo": "steps"
      const handles = new Map<string, string>(); // each spawn's child id, by the spawn's name
      const run = Number(row.run);
      // Section 6 item 19 (b), E06's rule 9: once the engine refused a durable call with an SQLSTATE
      // after it took its seq (RP003), the attempt takes no further seq: every later durable call
      // fails at once, running nothing, naming the refused call. continue_as_new takes none, and the
      // handler may still return or raise.
      let holed: string | undefined;
      const refused = (op: number): UserError | undefined => (holed === undefined ? undefined
        : new UserError({ type: 'operation_after_failure', message: `operation ${op}: no durable call after ${holed}` }, false, op));
      let pending: { seq: number; op: number; name: string; error: Failure; retryable: boolean; kind?: 'transaction' } | undefined;
      // A step failure the handler survived is checkpointed before the next durable operation or
      // completion (STATUS, checkpoints), so a replay re-raises it without running the step.
      // Taken patches go first (E11's rule 4): every checkpoint at a seq of k or more comes after the
      // patch taken at k, a survived failure's included. `outcome`: the flush before an outcome.
      const recordTaken = async (outcome = true): Promise<void> => {
        while (taken.length > 0 && this.patchesDue(outcome)) {
          const t = taken.shift()!;
          await this.recordPatch(lease, t.id, t.k, t.op);
        }
      };
      const flush = async (outcome = false): Promise<void> => {
        await recordTaken(outcome);
        if (pending === undefined) return;
        const p = pending;
        pending = undefined;
        const record = JSON.stringify({ error: { ...p.error, ...(p.retryable ? {} : { retryable: false }) } });
        // A transactional step's survived failure is written alone, with no step transaction (E08, rule 4).
        if (p.kind === 'transaction') await this.transactionRecord(lease, p.seq, p.name, record, null, abort.signal);
        else await this.putStep(lease, p.seq, p.name, record, abort.signal, p.op);
        await at('after_checkpoint', p.op, p.name);
      };
      // Returning while recorded operations remain unreplayed is nondeterminism too (STATUS).
      const unreplayed = (): boolean => [...stored.keys()].some((k) => k >= seq);
      // One step at seq `s`: replayed from its checkpoint, or run, encoded and checkpointed. Its
      // value is the stored one, also when put_checkpoint found the seq taken (the first write wins).
      // `own`: the body's signal when the handler has one of its own for the call (an escaped step's,
      // a handler timeout's), and what the body calls once it has started (round 10, item 4).
      const runStep = async (ins: Instruction, s: number, op: number, own?: { signal: AbortSignal; started?: () => void }): Promise<StepOutcome> => {
        const name = ins.name as string;
        const replay = stored.get(s);
        if (replay !== undefined) {
          if (replay.kind !== 'step' || replay.name !== name) throw new Diverged(s, 'step', name, replay);
          const text = this.decodeStored(replay.value);
          const value = text === undefined ? undefined : stepEnvelope(text);
          if (value === undefined) throw new Undecodable(s, replay);
          if (value.error !== undefined) {
            const { retryable, ...error } = value.error;
            return { error, retryable: retryable !== false, live: false };
          }
          const ok = this.decodeValue(replay.ok ?? 'null'); // E11: a codec envelope it can't read is undecodable
          if (ok === undefined) throw new Undecodable(s, replay);
          return { ok, live: false };
        }
        await at('before_step', op, name);
        // E22's budgets (agents.md 2.4; contract, "Budgets"): a call under budgets reserves its amounts
        // at its seq before its body runs, all or nothing; exhausted fails the step, not retryable, with
        // nothing run. A replayed call (above) reserves nothing: it was settled with its checkpoint.
        const budget = ins.budget as Budgeted | undefined;
        if (budget !== undefined) {
          const r = await this.budgetReserve(lease, s, budget, own?.signal ?? abort.signal);
          if (r.status === 'exhausted') {
            return { error: { type: 'budget_exhausted', message: `step ${name}: its ${String(r.unit)} budget has no room` }, retryable: false, live: true };
          }
        }
        const timeout = ins.timeout_ms === undefined ? undefined : durationMs(ins.timeout_ms, 'timeout_ms');
        // A step's idempotency key (contract section 6, item 20), its task id written {task}: run 1's has no run.
        const key = `{task}:${run === 1 ? '' : `r${run}:`}${s}:${name}`;
        const ran = await this.timed(timeout, name, own?.signal ?? abort.signal, (signal) => this.runStepBody(ins, attempt, lease, op, signal, key, own?.started)); // reports its own effect
        // A step whose function returned keeps its checkpoint at an abort while the lease is held
        // (contract section 6, item 9): a cancellation or shutdown that came meanwhile stops the
        // attempt after the write; a lost lease stops it before.
        let stopAfter: Stop | undefined;
        try {
          await at('after_effect', op, name);
        } catch (error) {
          if (!(error instanceof Stop) || error.outcome === 'lease_lost' || !('value' in ran)) throw error;
          stopAfter = error;
        }
        if (!('value' in ran)) return { ...ran, live: true };
        // The codec, apart from the body: a value the profile refuses fails the task (OI-12).
        let text: string;
        try {
          text = encodeTagged(ran.value, 'returns') ?? 'null';
        } catch (error) {
          if (error instanceof ValueProfileError) throw profileError(error, op);
          throw error;
        }
        const signal = stopAfter === undefined ? abort.signal : new AbortController().signal;
        // Under budgets, the call's settlement and its checkpoint commit in one transaction (contract,
        // budget_settle), so a recorded call is settled and an unrecorded one is charged in full when
        // its attempt ends. The value goes through the codec writer either way (E11).
        const checkpoint = `{"ok":${escaped(text)}}`;
        const r = budget === undefined ? await this.putStep(lease, s, name, checkpoint, signal, op)
          : await this.putStepSettled(lease, s, name, checkpoint, budget, signal, op);
        if (stopAfter !== undefined) throw stopAfter;
        // The first write wins: on exists, the step's value is the stored one, decoded like a replay's.
        const ok = r.status === 'exists' ? this.decodeValue(r.ok ?? 'null') : text;
        if (ok === undefined) throw new Undecodable(s, { kind: 'step', name, value: r.value, ok: r.ok });
        await at('after_checkpoint', op, name);
        return { ok, live: true };
      };
      // The instructions in program order; a patch puts the branch it takes in its place (E11).
      const work: Array<[number, Instruction]> = [...instructions.entries()];
      for (let next = work.shift(); next !== undefined; next = work.shift()) {
        const [op, ins] = next;
        const name = typeof ins.name === 'string' ? ins.name : undefined;
        // An instruction for other runs doesn't exist in this one (a handler that differs by run).
        if (Array.isArray(ins.on_runs) && !ins.on_runs.includes(run)) continue;
        switch (ins.op) {
          case 'step': {
            const only = ins.on_attempts as number[] | undefined;
            if (only !== undefined && !only.includes(attempt)) break; // a nondeterministic handler
            const hole = refused(op);
            if (hole !== undefined) {
              if (!catches(ins)) throw hole;
              this.caught(lease, attempt, op, name!, hole.error, false); // the handler catches the SDK's error and goes on
              continue;
            }
            checkName(ins, op);
            const s = seq++;
            await flush();
            if (ins.awaited === false) {
              // Round 10, item 4, escaped work (contract section 6, items 8 and 9): the step is started
              // and never awaited. The handler goes on once the body has started (its effect); the body
              // is aborted when the handler settles, and waited for before anything ends the attempt
              // (settleEscaped). A body that returned first keeps its checkpoint.
              const escaped = running.escaped ??= { abort: new AbortController(), work: [] };
              if (escaped.work.length === 0) abort.signal.addEventListener('abort', () => escaped.abort.abort(abort.signal.reason), { once: true });
              let started!: () => void;
              const begun = new Promise<void>((resolve) => {
                started = resolve;
              });
              const work = runStep(ins, s, op, { signal: escaped.abort.signal, started }).catch(() => undefined); // nobody awaits its failure
              escaped.work.push(work);
              await Promise.race([begun, work]);
              continue;
            }
            // Round 10, item 4 (contract section 6, item 19(c)): with handler_timeout_ms the handler
            // cancels the call itself once it has run that long on the worker's clock, as Python's
            // asyncio.timeout would, and catches the cancellation. It lands in the body; a record
            // write runs to its end, and the cancellation is then delivered in place of its value.
            // Either way the call had started, so the attempt takes no further seq.
            const own = ins.handler_timeout_ms === undefined ? undefined
              : { abort: new AbortController(), cancelled: new HandlerCancelled(`step ${String(name)}: cancelled by its handler`) };
            const timer = own === undefined ? undefined : setTimeout(() => own.abort.abort(own.cancelled), Number(ins.handler_timeout_ms));
            const stop = (): void => own?.abort.abort(abort.signal.reason);
            if (own !== undefined) abort.signal.addEventListener('abort', stop, { once: true });
            let outcome: StepOutcome | undefined;
            try {
              outcome = await runStep(ins, s, op, own === undefined ? undefined : { signal: own.abort.signal });
            } catch (error) {
              if (own === undefined || error !== own.cancelled) throw error;
            } finally {
              clearTimeout(timer);
              abort.signal.removeEventListener('abort', stop);
            }
            if (outcome === undefined || (own !== undefined && own.abort.signal.reason === own.cancelled)) {
              holed = this.handlerCancelled(s, op) ?? holed;
              continue;
            }
            if ('error' in outcome) {
              if (catches(ins)) {
                // What the handler's catch receives, live or replayed (review B4).
                this.caught(lease, attempt, op, name!, outcome.error, outcome.retryable);
                if (outcome.live) pending = { seq: s, op, name: name!, error: outcome.error, retryable: outcome.retryable };
                continue;
              }
              throw new UserError(outcome.error, outcome.retryable, op);
            }
            values.push([name!, outcome.ok]);
            break;
          }
          case 'group': {
            // Steps run at once, as Promise.all or asyncio.gather runs them (review F12). Each takes
            // its seq when the group calls it, in list order, before any of them runs (contract
            // section 6, item 11), so the order they finish in changes nothing a replay meets.
            const members = ins.steps as Instruction[];
            const hole = refused(op);
            if (hole !== undefined) throw hole;
            for (const m of members) checkName(m, op);
            const seqs = members.map(() => seq++);
            await flush();
            const settled = await Promise.allSettled(members.map((m, k) => runStep(m, seqs[k]!, op).catch((error: unknown) => {
              if (error instanceof Stop && !abort.signal.aborted) abort.abort(error); // the other members stop too
              throw error;
            })));
            // Nothing ends the attempt while a member still runs (item 9). Then a stop wins, then the
            // first failure in list order.
            const failed = settled.flatMap((r) => (r.status === 'rejected' ? [r.reason as unknown] : []));
            if (failed.length > 0) throw failed.find((e) => e instanceof Stop) ?? failed[0];
            for (const [k, r] of settled.entries()) {
              const outcome = (r as PromiseFulfilledResult<StepOutcome>).value;
              if ('error' in outcome) throw new UserError(outcome.error, outcome.retryable, op);
              values.push([members[k]!.name as string, outcome.ok]);
            }
            break;
          }
          case 'sleep': {
            const hole = refused(op);
            if (hole !== undefined) throw hole;
            await flush();
            // Arguments are checked before the operation takes a sequence number: one the value
            // profile refuses takes none, so a replay meets the same operations at the same numbers.
            const args = this.sleepArgs(ins);
            if (args instanceof ValueProfileError) {
              this.rejectedOp(lease, attempt, op, ins, args);
              break;
            }
            const replay = stored.get(seq);
            if (replay !== undefined) {
              if (replay.kind !== 'sleep' || replay.name !== name) return this.diverged(lease, seq, 'sleep', name!, replay);
              // T11: a replayed sleep is over once its stored wake time is at or before the claim's
              // database time. Otherwise it is called again: the engine keeps the stored wake time
              // and suspends the task until then (or answers elapsed if that time has passed since).
              const over = this.sleepOver(replay, claimedAt);
              if (over === undefined) return this.undecodable(lease, seq, replay);
              if (over) {
                seq++;
                break;
              }
            }
            await this.settleEscaped(lease, false); // a suspending call waits for the attempt's escaped steps (item 9)
            const outcome = await this.sleep(lease, seq, ins, args, op, attempt, abort.signal, replay !== undefined);
            seq++;
            if (outcome !== undefined) return outcome;
            break;
          }
          case 'complete': {
            await flush(true);
            if (unreplayed()) return this.unreplayed(lease, seq, stored);
            let result: string;
            try {
              result = ins.echo === 'payload' ? payload
                : ins.echo === 'steps' ? `{${values.map(([n, v]) => `${JSON.stringify(n)}:${v}`).join(',')}}`
                : (encodeTagged(ins.result, 'result') ?? 'null');
            } catch (error) {
              // A result the codec refuses (NaN, an infinity) fails the task as non-retryable (OI-12).
              if (error instanceof ValueProfileError) throw profileError(error, op);
              throw error;
            }
            return await this.finish(lease, attempt, op, result, abort.signal);
          }
          case 'fail': {
            const on = ins.on_attempts as number[] | undefined;
            if (on !== undefined && !on.includes(attempt)) break;
            await recordTaken(); // a taken patch is recorded before any outcome (E11's rule 4)
            throw new UserError(ins.error as { type: string; message: string }, ins.retryable !== false, op);
          }
          case 'patch': {
            // E11 (contract, "Changing workflow code (E11)", Patches, SDK rules 1 to 4): the id checked
            // first; the answer from this attempt's earlier one, the run's recorded patches, or whether
            // the history goes past this point (k <= last_seq); a new patch is taken at k and recorded by
            // the next flush. It takes no seq; the branch taken runs in its place, under its op.
            if (Array.isArray(ins.on_attempts) && !ins.on_attempts.includes(attempt)) break;
            const hole = refused(op);
            if (hole !== undefined) throw hole;
            const id = String(ins.id);
            if (!/^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/.test(id) || id.startsWith('ripresa:')) {
              throw profileError(new ValueProfileError(`patch id ${JSON.stringify(id)}: not a name, or reserved for the SDK`), op);
            }
            let answer = answers.get(id);
            if (answer === undefined) {
              const decided = this.patchDecision(id, seq, outline);
              answer = decided.answer;
              answers.set(id, answer);
              if (decided.record) taken.push({ id, k: seq, op });
              seq += this.patchSeqs(); // a broken runner's patch takes a seq
            }
            const branch = (answer ? ins.new : ins.old) as Instruction[] | undefined;
            work.unshift(...(branch ?? []).map((m): [number, Instruction] => [op, m]));
            break;
          }
          case 'transaction': {
            // E08: the step's SQL (a row of conformance.ledger) and its checkpoint commit together or
            // not at all (contract, "Transactional steps (E08)"; transactionStep).
            const only = ins.on_attempts as number[] | undefined;
            if (only !== undefined && !only.includes(attempt)) break;
            const hole = refused(op);
            if (hole !== undefined) throw hole;
            checkName(ins, op);
            const s = seq++;
            await flush();
            const outcome = await this.transactionStep(ins, s, op, attempt, lease, stored, abort.signal, at);
            if ('error' in outcome) {
              if (catches(ins)) {
                this.caught(lease, attempt, op, name!, outcome.error, outcome.retryable);
                if (outcome.live) pending = { seq: s, op, name: name!, error: outcome.error, retryable: outcome.retryable, kind: 'transaction' };
                continue;
              }
              throw new UserError(outcome.error, outcome.retryable, op);
            }
            values.push([name!, outcome.ok]);
            break;
          }
          case 'keep_going': {
            // Review B3: an adversarial handler. It holds at its kill point whatever happens meanwhile,
            // then makes each durable call of `then`, ignoring what comes back, and ends as `ends`
            // says. This runner is its own SDK, so its guard is here: once the lease is lost (a
            // renewal said lost), every one is refused before it takes a seq or sends anything, and
            // so are the outcome calls (finish and fail check the lease first). Scenarios continue the
            // handler only after the loss; earlier, its calls would have to run, which this runner
            // doesn't do.
            if (Array.isArray(ins.on_attempts) && !ins.on_attempts.includes(attempt)) break;
            await this.protocol.killPoint('keep_going', { task_id: lease.taskId, attempt, op });
            if (!abort.signal.aborted) throw new UserError({ type: 'unsupported_instruction', message: 'keep_going calls only after the lease is lost' }, false, op);
            if (ins.ends === 'fail') throw new UserError(ins.error as { type: string; message: string }, true, op);
            return await this.finish(lease, attempt, op, encodeTagged(ins.result ?? null, 'result') ?? 'null', abort.signal);
          }
          case 'block': // until the worker stops the handler: a cancellation, a lost lease or shutdown
            if (Array.isArray(ins.on_attempts) && !ins.on_attempts.includes(attempt)) break;
            await new Promise<void>((resolve) => {
              if (abort.signal.aborted) resolve();
              else abort.signal.addEventListener('abort', () => resolve(), { once: true });
            });
            throw abort.signal.reason as Error;
          case 'spawn': case 'send': case 'receive': case 'wait': {
            if (Array.isArray(ins.on_attempts) && !ins.on_attempts.includes(attempt)) break;
            const hole = refused(op);
            if (hole !== undefined) throw hole;
            await flush();
            const s = seq++;
            if (ins.op === 'receive' || ins.op === 'wait') await this.settleEscaped(lease, false); // a suspending call (item 9)
            const r = await this.durable({ ins, seq: s, op, attempt, lease, parent: row.parent_id ?? null, stored, handles, signal: abort.signal });
            if ('end' in r) return r.end;
            if ('drained' in r) holed = `the ${ins.op} at seq ${s} (operation ${op}), which the engine refused for a drained version (RP004)`;
            else if ('rejected' in r) holed = `the ${ins.op} at seq ${s} (operation ${op}), which the engine refused at ${r.rejected === null ? 'a per-task' : `the ${r.rejected}`} bound (RP003)`;
            else values.push([r.name, r.value]);
            break;
          }
          case 'continue_as_new': {
            if (Array.isArray(ins.on_attempts) && !ins.on_attempts.includes(attempt)) break;
            await flush(true);
            const ended = await this.continueAsNew(lease, ins, attempt, op, abort.signal);
            if (ended === 'refused') break; // E11: the drained version refused it (RP004); the handler goes on
            return ended;
          }
          default:
            throw new UserError({ type: 'unsupported_instruction', message: `the SQL runner has no ${ins.op}` }, false, op);
        }
      }
      await flush(true);
      if (unreplayed()) return this.unreplayed(lease, seq, stored);
      return await this.finish(lease, attempt, instructions.length, 'null', abort.signal);
    } catch (error) {
      if (error instanceof UserError) return this.fail(lease, attempt, error, abort.signal);
      if (error instanceof Stop) return this.stopped(lease, error.outcome);
      if (error instanceof Conflict) {
        return this.diverged(lease, error.seq, error.kind, error.name, (await this.loadCheckpoints(lease.taskId)).get(error.seq));
      }
      if (error instanceof Diverged) return this.diverged(lease, error.seq, error.kind, error.name, error.stored, error.why);
      if (error instanceof Undecodable) return this.undecodable(lease, error.seq, error.stored);
      throw error;
    }
  }

  /**
   * E08's `ctx.transaction` (contract, "Transactional steps (E08)", rules 2 to 5): replayed from a
   * `transaction` checkpoint; otherwise, on one connection, BEGIN at READ COMMITTED, read the
   * transaction's id, run the step's SQL (the ledger row), check the attempt may still act, call
   * transaction_checkpoint on that connection, and commit on `stored` or roll back on anything else. A
   * COMMIT that fails without an answer is settled by rule 5's probe. An abort meanwhile rolls back.
   */
  async transactionStep(ins: Instruction, s: number, op: number, attempt: number, lease: Lease, stored: Map<number, StoredCheckpoint>, signal: AbortSignal,
    at: (point: KillPoint, op?: number, name?: string) => Promise<void>): Promise<StepOutcome> {
    const name = ins.name as string;
    const replay = stored.get(s);
    if (replay !== undefined) {
      if (replay.kind !== 'transaction' || replay.name !== name) throw new Diverged(s, 'transaction', name, replay);
      const text = this.decodeStored(replay.value);
      const value = text === undefined ? undefined : stepEnvelope(text);
      if (value === undefined) throw new Undecodable(s, replay);
      if (value.error !== undefined) {
        const { retryable, ...error } = value.error;
        return { error, retryable: retryable !== false, live: false };
      }
      return { ok: this.decodeStored(replay.ok ?? 'null')!, live: false };
    }
    await at('before_step', op, name);
    const client = await this.stepClient();
    let open = false;
    let broken: Error | undefined;
    try {
      await client.query('begin isolation level read committed');
      open = true;
      const xact = (await client.query<{ xact: string }>('select pg_current_xact_id()::text as xact')).rows[0]!.xact;
      this.protocol.emit({ event: 'effect', task_id: lease.taskId, attempt, op, name });
      await client.query('insert into conformance.ledger (task_id, name, epoch, value) values ($1, $2, $3, $4::jsonb)',
        [lease.taskId, name, lease.epoch, encodeTagged(ins.writes ?? null, 'writes') ?? 'null']);
      await at('after_effect', op, name);
      if (ins.hangs === true || (Array.isArray(ins.hangs) && ins.hangs.includes(attempt))) {
        // Its row written, the function waits until the step is aborted (a cancellation, a lost lease).
        await new Promise<void>((resolve) => (signal.aborted ? resolve() : signal.addEventListener('abort', () => resolve(), { once: true })));
        throw signal.reason as Error;
      }
      const raises = ins.raises as { error: { type: string; message: string }; retryable?: boolean; on_attempts?: number[] } | undefined;
      if (raises !== undefined && (raises.on_attempts === undefined || raises.on_attempts.includes(attempt))) {
        await client.query('rollback');
        open = false;
        return { error: raises.error, retryable: raises.retryable !== false, live: true };
      }
      let text: string;
      try {
        text = encodeTagged(ins.returns ?? null, 'returns') ?? 'null';
      } catch (error) {
        if (error instanceof ValueProfileError) throw profileError(error, op);
        throw error;
      }
      if (signal.aborted) throw signal.reason as Error; // rule 3, step 5: the attempt may no longer act
      const row = await this.transactionRecord(lease, s, name, `{"ok":${text}}`, xact, signal, client);
      if (row.status === 'stored') {
        try {
          await client.query('commit');
        } catch (error) {
          broken = error as Error;
          open = false;
          // A COMMIT without an answer: the point is reached once the probe finds it committed.
          const settled = await this.probe(lease, s, name, `{"ok":${text}}`);
          if ('ok' in settled) await at('after_checkpoint', op, name);
          return settled;
        }
        open = false;
        await at('after_checkpoint', op, name);
        return { ok: row.ok ?? 'null', live: true };
      }
      await client.query('rollback');
      open = false;
      return { ok: row.ok ?? 'null', live: true }; // exists: committed before, the stored value wins
    } catch (error) {
      if (open) await client.query('rollback').catch(() => {});
      throw error;
    } finally {
      client.release(broken);
    }
  }

  /** A pooled connection of a transactional step's own; one that breaks while checked out is said, not fatal. */
  async stepClient(): Promise<pg.PoolClient> {
    const client = await this.pool.connect();
    if (client.listenerCount('error') === 0) client.on('error', (error) => process.stderr.write(`transactional step connection lost: ${error.message}\n`));
    return client;
  }

  /**
   * transaction_checkpoint, on the step's connection inside its transaction (with its id), or alone
   * in an implicit transaction of its own for a survived failure (null id). `stored` and `exists`
   * return; `lease_lost` stops the attempt; `conflict` is nondeterminism; `corrupt` quarantines.
   */
  async transactionRecord(lease: Lease, seq: number, name: string, value: string, xact: string | null, signal: AbortSignal,
    client?: pg.PoolClient): Promise<{ status: string; ok: string | null }> {
    if (signal.aborted) throw signal.reason as Error;
    const sql = "select status, value::text as value, value -> 'ok' as ok from ripresa_v1.transaction_checkpoint($1, $2, $3, $4, $5, $6::jsonb, $7::xid8)";
    const args = [...this.leaseArgs(lease), seq, name, value, xact];
    let row: { status: string; value: string | null; ok: string | null } | undefined;
    try {
      row = client === undefined ? (await this.call<{ status: string; value: string | null; ok: string | null }>(sql, args))[0]
        : (await client.query<{ status: string; value: string | null; ok: string | null }>(sql, args)).rows[0];
    } catch (error) {
      if (sqlstate(error)?.startsWith('22')) throw profileError(error);
      throw error;
    }
    if (row!.status === 'lease_lost') throw new Stop('lease_lost');
    if (row!.status === 'conflict') throw new Conflict(seq, 'transaction', name);
    if (row!.status === 'corrupt') throw new Undecodable(seq, { kind: 'transaction', name, value: row!.value ?? 'null', ok: null });
    return row!;
  }

  /**
   * Rule 5: a COMMIT that failed without an answer, settled under the task's row lock on another
   * connection: BEGIN at READ COMMITTED, the same call with that transaction's id, then roll back
   * whatever the answer. `exists`: the step committed; `stored`: it didn't, and the try failed.
   */
  async probe(lease: Lease, seq: number, name: string, value: string): Promise<StepOutcome> {
    const client = await this.stepClient();
    try {
      await client.query('begin isolation level read committed');
      const xact = (await client.query<{ xact: string }>('select pg_current_xact_id()::text as xact')).rows[0]!.xact;
      const row = await this.transactionRecord(lease, seq, name, value, xact, new AbortController().signal, client).finally(() => client.query('rollback').catch(() => {}));
      if (row.status === 'exists') return { ok: row.ok ?? 'null', live: true };
      return { error: { type: 'connection_lost', message: `the COMMIT of transaction ${name} got no answer, and it didn't commit` }, retryable: true, live: true };
    } finally {
      client.release();
    }
  }

  /** Reports what a `caught` step's catch received (runner-protocol.md, `caught`; review B4). */
  caught(lease: Lease, attempt: number, op: number, name: string, error: Failure, retryable: boolean): void {
    const received = { type: error.type, message: error.message, retryable, ...(error.original_type === undefined ? {} : { original_type: error.original_type }) };
    this.protocol.emit({ event: 'caught', task_id: lease.taskId, attempt, op, name, error: received });
  }

  /** A `stuck` body still runs at the lease deadline of its aborted attempt: the process ends (round 10, item 4). */
  exitStuck(r: Running): void {
    process.stderr.write(`task ${r.lease.taskId}: a step body still runs at the lease deadline after its abort: exiting with status 70\n`);
    process.exit(70);
  }

  /** What a later durable call names when it fails at once after the handler cancelled the step at `seq` (item 19(c)). */
  handlerCancelled(seq: number, op: number): string | undefined {
    return `the step at seq ${seq} (operation ${op}), which its handler cancelled`;
  }

  /**
   * The attempt's escaped steps (round 10, item 4): before a call that ends the attempt they are
   * aborted (`stop`) and no longer renewed for, then waited for; before a suspending call they are
   * only waited for (contract section 6, items 8 and 9). A stuck one waits here until the exit.
   */
  async settleEscaped(lease: Lease, stop: boolean): Promise<void> {
    const running = this.running.get(lease.taskId);
    const escaped = running?.escaped;
    if (running === undefined || escaped === undefined) return;
    if (stop) {
      running.ending = true;
      if (!escaped.abort.signal.aborted) escaped.abort.abort(new Error('the handler settled'));
    }
    await Promise.all(escaped.work);
  }

  /** One engine call, sent again after a lost connection, deadlock or serialization failure. */
  async call<R extends pg.QueryResultRow>(sql: string, args: unknown[]): Promise<R[]> {
    for (let tries = 1; ; tries++) {
      try {
        return (await this.pool.query<R>(sql, args)).rows;
      } catch (error) {
        if (!retriable(error) || tries === 3) throw error;
        await new Promise((r) => setTimeout(r, 50 * tries));
      }
    }
  }

  /** The (task, epoch, token) every lease-owned call starts with (contract section 3). */
  leaseArgs(lease: Lease): [string, string, string] {
    return [lease.taskId, lease.epoch, lease.token];
  }

    /**
       * Reports a kill point and waits for the suite; stops if the lease ended meanwhile. A point the SDK
       * testing observer reports (after_claim, after_checkpoint, before_sleep, before_complete,
       * before_fail) ends its hold as the observer's does (runner-protocol.md, "Kill points"; round 10,
       * item 2): once the attempt's signal aborts (its lease lost, its cancellation reaching the worker,
       * the worker stopping), the runner goes on with its stop handling without waiting for `continue`.
       * The step body's own points (before_step, after_effect) are the application's code, which holds
       * until `continue` whatever the SDK says, in every runner.
       */
      async checkpointGate(point: KillPoint, lease: Lease, attempt: number, signal: AbortSignal, op?: number, name?: string): Promise<void> {
        if (signal.aborted) throw signal.reason as Error;
        const held = this.protocol.killPoint(point, { task_id: lease.taskId, attempt, ...(op === undefined ? {} : { op }), ...(name === undefined ? {} : { name }) });
        if (point === 'before_step' || point === 'after_effect') await held;
        else await untilContinuedOrAborted(held, signal);
        if (signal.aborted) throw signal.reason as Error;
      }

  /** Step 6: every checkpoint of the task, in pages of 1,000. Read without the lease. */
  async loadCheckpoints(taskId: string): Promise<Map<number, StoredCheckpoint>> {
    const out = new Map<number, StoredCheckpoint>();
    for (let after = -1; ;) {
      const rows = await this.call<StoredCheckpoint & { seq: number }>(
        "select seq, kind, name, value, value -> 'ok' as ok from ripresa_v1.checkpoints($1, $2, 1000)", [taskId, after]);
      for (const row of rows) out.set(row.seq, row);
      if (rows.length < 1000) return out;
      after = rows.at(-1)!.seq;
    }
  }

  instructionsFor(task: string, version = '1'): Instruction[] {
    return this.handlers[version === '1' ? task : `${task}@${version}`] ?? [];
  }

  /** E11's SDK rule 2: the run's highest seq of 0 or more (-1 for none) and its patches in the order taken. */
  async replayOutline(taskId: string): Promise<{ lastSeq: number; patches: string[] }> {
    const [row] = await this.call<{ last_seq: number | null; patches: string[] | null }>('select last_seq, patches from ripresa_v1.replay_outline($1)', [taskId]);
    return { lastSeq: row?.last_seq ?? -1, patches: row?.patches ?? [] };
  }

  /**
   * E11's SDK rule 3, for an id this attempt hasn't answered yet, with `k` the seqs the run has
   * reserved: true when the run recorded it; else false when the history holds a checkpoint at `k`
   * or later (the run passed this point without the patch); else true, and the patch is taken
   * (`record`). A broken runner answers otherwise.
   */
  patchDecision(id: string, k: number, outline: { lastSeq: number; patches: string[] }): { answer: boolean; record: boolean } {
    if (outline.patches.includes(id)) return { answer: true, record: false };
    if (k <= outline.lastSeq) return { answer: false, record: false };
    return { answer: true, record: true };
  }

  /** How many seqs a patch takes: none (the contract's Patches). A broken runner's takes one. */
  patchSeqs(): number {
    return 0;
  }

  /** Whether a flush records the taken patches: always, before the next durable call's lookup and any outcome. */
  patchesDue(_outcome: boolean): boolean {
    return true;
  }

  /**
   * E11's SDK rule 4: a taken patch's record. `stored` and `exists` are success; `conflict` (the run
   * holds a checkpoint at k or later) is nondeterminism naming that checkpoint; `quarantined` (a
   * corrupt record of the id) is the engine's quarantine; `lease_lost` stops the attempt; RP003 is
   * the run's 1,001st patch.
   */
  async recordPatch(lease: Lease, id: string, k: number, op: number): Promise<void> {
    let row: { status: string; seq: number | null; kind: string | null; name: string | null } | undefined;
    try {
      [row] = await this.call<{ status: string; seq: number | null; kind: string | null; name: string | null }>(
        'select status, seq, kind, name from ripresa_v1.patched($1, $2, $3, $4, $5)', [...this.leaseArgs(lease), k, id]);
    } catch (error) {
      if (sqlstate(error) !== 'RP003') throw error;
      throw new UserError({ type: 'task_bound', message: 'the run is at its bound of patches' }, false, op);
    }
    const status = row?.status;
    if (status === 'stored' || status === 'exists') return;
    if (status === 'conflict') throw new Diverged(row!.seq ?? k, 'patch', id, { kind: row!.kind ?? '', name: row!.name ?? '', value: 'null', ok: null });
    if (status === 'quarantined') {
      this.running.delete(lease.taskId);
      throw new Stop('quarantined');
    }
    if (status === 'lease_lost') throw new Stop('lease_lost');
    throw new Error(`patched answered ${String(status)}`);
  }

  /**
   * A stored application value (a payload, a step's value) as the handler gets it: decoded exactly
   * (step 6), then read by the codec rule (E11, Encodings): a `plain/1` envelope unwrapped once;
   * undefined (undecodable) for a malformed envelope, a malformed codec id or a codec this runner
   * doesn't have. A broken runner hands envelopes on as they are.
   */
  decodeValue(text: string): string | undefined {
    const exact = this.decodeStored(text);
    return exact === undefined ? undefined : codecRead(exact);
  }

  /**
   * The step's body: the stand-in for user code, and the only place that reports its effect, so
   * every invocation is counted (review F11). Returns the value it produced, still in the tagged
   * encoding (the codec runs apart from it), or the error it raised.
   */
  async runStepBody(ins: Instruction, attempt: number, lease: Lease, op: number, signal?: AbortSignal, key?: string, started?: () => void): Promise<{ value: unknown } | { error: Failure; retryable: boolean }> {
    this.protocol.emit({ event: 'effect', task_id: lease.taskId, attempt, op, name: ins.name });
    started?.(); // an escaped step's handler goes on now (round 10, item 4)
    if (ins.stuck === true || (Array.isArray(ins.stuck) && ins.stuck.includes(attempt))) {
      // Round 10, item 4: a body that never returns and ignores its abort (contract section 6, item 8).
      // Once the attempt is aborted, the renewal loop ends the process with status 70 at the deadline.
      const running = this.running.get(lease.taskId);
      if (running !== undefined) running.stuck = true;
      await new Promise<never>(() => {});
    }
    if (ins.hangs === true || (Array.isArray(ins.hangs) && ins.hangs.includes(attempt))) {
      // A body that never returns by itself: it ends when the step is aborted (its timeout, or the attempt stopping).
      await new Promise<void>((resolve) => {
        if (signal === undefined || signal.aborted) resolve();
        else signal.addEventListener('abort', () => resolve(), { once: true });
      });
      // An escaped one reports after_effect once aborted, and settles only when the suite continues it:
      // a script holds it there to see that nothing ends the attempt meanwhile (round 10, item 4).
      if (ins.awaited === false) await this.protocol.killPoint('after_effect', { task_id: lease.taskId, attempt, op, name: String(ins.name) });
      throw (signal?.reason as Error | undefined) ?? new Error('aborted');
    }
    const raises = ins.raises as { error: { type: string; message: string }; retryable?: boolean; on_attempts?: number[]; rebuildable?: boolean } | undefined;
    if (raises !== undefined && (raises.on_attempts === undefined || raises.on_attempts.includes(attempt))) {
      // A class the SDK can't rebuild reaches the handler as its StepError, with the original's type
      // and message, on this run too, so a replay takes the same branch (STATUS, "Step failures replay exactly").
      if (raises.rebuildable === false) return { error: { type: 'StepError', message: raises.error.message, original_type: raises.error.type }, retryable: raises.retryable !== false };
      return { error: raises.error, retryable: raises.retryable !== false };
    }
    return { value: ins.key === true ? (key ?? null) : (ins.returns ?? null) };
  }

  /**
   * Runs a step's body under its local timeout (review F12), measured on the worker's own clock: a
   * body still running at `timeoutMs` is aborted, and the step fails with the SDK's `step_timeout`,
   * retryable like any failure. Without a timeout the body runs until it returns or the attempt stops.
   */
  async timed<R>(timeoutMs: number | undefined, name: string, attempt: AbortSignal, body: (signal: AbortSignal) => Promise<R>): Promise<R | { error: Failure; retryable: boolean }> {
    const step = new AbortController();
    const stop = (): void => step.abort(attempt.reason);
    if (attempt.aborted) stop(); // a handler's own cancellation may come before the body starts (round 10, item 4)
    else attempt.addEventListener('abort', stop, { once: true });
    let timer: NodeJS.Timeout | undefined;
    try {
      const running = body(step.signal);
      running.catch(() => {}); // settles after a timeout too: nobody waits for it then
      const timedOut = new Promise<'timeout'>((resolve) => {
        if (timeoutMs !== undefined) timer = setTimeout(() => resolve('timeout'), timeoutMs);
      });
      const first = await Promise.race([running, timedOut]);
      if (first !== 'timeout') return first;
      step.abort(new Error('step timeout'));
      return { error: { type: 'step_timeout', message: `step ${name} ran longer than ${timeoutMs} ms` }, retryable: true };
    } finally {
      clearTimeout(timer);
      attempt.removeEventListener('abort', stop);
    }
  }

  /**
   * put_checkpoint for a step, live or a caught failure's. The first write wins: on `exists` the
   * stored value is the step's value. `conflict` throws Conflict, `lease_lost` stops the handler.
   */
  async putStep(lease: Lease, seq: number, name: string, value: string, signal: AbortSignal, op?: number): Promise<{ status: string; value: string; ok: string | null }> {
    if (signal.aborted) throw signal.reason as Error;
    const [taskId, epoch, token] = this.leaseArgs(lease);
    let row: { status: string; value: string; ok: string | null } | undefined;
    try {
      [row] = await this.call<{ status: string; value: string; ok: string | null }>(
        "select status, value, value -> 'ok' as ok from ripresa_v1.put_checkpoint($1, $2, $3, $4, $5, $6, $7::jsonb)", [taskId, epoch, token, seq, 'step', name, value]);
    } catch (error) {
      if (sqlstate(error)?.startsWith('22')) throw profileError(error, op); // a step value or error the profile refuses
      throw error;
    }
    if (row!.status === 'lease_lost') throw new Stop('lease_lost');
    if (row!.status === 'conflict') throw new Conflict(seq, 'step', name);
    return row!;
  }

  /** Step 6: a replay that reaches `seq` with another kind or name diverged; quarantine with the diff. */
  async diverged(lease: Lease, seq: number, kind: string, name: string, stored: StoredCheckpoint | undefined, why?: string): Promise<HandlerOutcome> {
    await this.settleEscaped(lease, true);
    const has = stored === undefined ? 'another operation' : `${stored.kind} "${stored.name}"`;
    // Exactly the contract's reason ("Changing workflow code (E11)", Nondeterminism's reason): where,
    // what the code did, what the history has; equal for a divergence within one kind and name.
    const recorded = why !== undefined ? { kind, name } : stored === undefined ? undefined : { kind: stored.kind, name: stored.name };
    const reason = {
      type: 'nondeterminism', message: why !== undefined ? `operation ${seq} (${kind} "${name}"): ${why}` : `operation ${seq}: the handler ran ${kind} "${name}", the history has ${has}`,
      seq, replayed: { kind, name }, ...(recorded === undefined ? {} : { recorded }),
    };
    const [row] = await this.call<{ status: string }>('select ripresa_v1.quarantine($1, $2, $3, $4) as status', [...this.leaseArgs(lease), JSON.stringify(reason)]);
    return row!.status === 'quarantined' ? 'quarantined' : 'lease_lost';
  }

  /**
   * The claim's database time, which decides whether a replayed sleep is over (T11): the claim's
   * `now` column, the post-lock time its lease was computed from (contract section 6, item 5); from
   * an engine without it, the lease's expiry less the lease the claim asked for.
   */
  claimTime(row: Claimed): bigint {
    const at = row.now !== null ? micros(row.now) : micros(row.lease_expires_at);
    if (at === undefined) throw new Error(`claim of ${row.task_id}: unreadable time ${row.now ?? row.lease_expires_at}`);
    return row.now !== null ? at : at - BigInt(this.options.lease_ms) * 1000n;
  }

  /** Whether a stored sleep is over at the claim's time: its wake time is at or before it. Undefined: undecodable. */
  sleepOver(stored: StoredCheckpoint, claimedAt: bigint): boolean | undefined {
    const value = JSON.parse(stored.value) as { wake_at?: unknown };
    const keys = value !== null && typeof value === 'object' ? Object.keys(value) : [];
    const wake = keys.length === 1 && typeof value.wake_at === 'string' ? micros(value.wake_at) : undefined;
    return wake === undefined ? undefined : wake <= claimedAt;
  }

  /** Step 6: a checkpoint the runner can't decode quarantines the task, naming the operation, never the value. */
  async undecodable(lease: Lease, seq: number, stored: StoredCheckpoint): Promise<HandlerOutcome> {
    await this.settleEscaped(lease, true);
    const reason = { type: 'undecodable_checkpoint', message: `operation ${seq} (${stored.kind} "${stored.name}"): its stored value can't be decoded` };
    const [row] = await this.call<{ status: string }>('select ripresa_v1.quarantine($1, $2, $3, $4) as status', [...this.leaseArgs(lease), JSON.stringify(reason)]);
    return row!.status === 'quarantined' ? 'quarantined' : 'lease_lost';
  }

  /**
   * A stored payload or checkpoint value as the handler gets it: JSON text, decoded exactly, or
   * undefined when the SDK can't decode it without changing it (a number beyond ±(2^53 − 1)).
   */
  decodeStored(text: string): string | undefined {
    return numbersInProfile(text) ? text : undefined;
  }

  /** A claimed task with no handler here: quarantined as unknown_task. */
  async unknownTask(lease: Lease, task: string): Promise<HandlerOutcome> {
    const reason = { type: 'unknown_task', message: `this worker has no handler for task ${JSON.stringify(task)}` };
    const [row] = await this.call<{ status: string }>('select ripresa_v1.quarantine($1, $2, $3, $4) as status', [...this.leaseArgs(lease), JSON.stringify(reason)]);
    return row!.status === 'quarantined' ? 'quarantined' : 'lease_lost';
  }

  /** Step 6: a payload the runner can't decode quarantines the task, naming no value. */
  async undecodablePayload(lease: Lease): Promise<HandlerOutcome> {
    const reason = { type: 'undecodable_checkpoint', message: "the task's payload can't be decoded" };
    const [row] = await this.call<{ status: string }>('select ripresa_v1.quarantine($1, $2, $3, $4) as status', [...this.leaseArgs(lease), JSON.stringify(reason)]);
    return row!.status === 'quarantined' ? 'quarantined' : 'lease_lost';
  }

  /** The handler returned before replaying everything recorded: quarantine, naming no values. */
  async unreplayed(lease: Lease, seq: number, stored: Map<number, StoredCheckpoint>): Promise<HandlerOutcome> {
    await this.settleEscaped(lease, true);
    const first = Math.min(...[...stored.keys()].filter((k) => k >= seq));
    const c = stored.get(first)!;
    const reason = {
      type: 'nondeterminism', message: `the handler returned before operation ${first} (${c.kind} "${c.name}"), which the history has`,
      seq: first, replayed: { kind: 'return' }, recorded: { kind: c.kind, name: c.name },
    };
    const [row] = await this.call<{ status: string }>('select ripresa_v1.quarantine($1, $2, $3, $4) as status', [...this.leaseArgs(lease), JSON.stringify(reason)]);
    return row!.status === 'quarantined' ? 'quarantined' : 'lease_lost';
  }

  /** A sleep's wake time or delay, or the value-profile error that refuses it. */
  sleepArgs(ins: Instruction): { wakeAt: string | null; delay: number | null } | ValueProfileError {
    try {
      operationName(ins.name, 'name');
      if (ins.until !== undefined) return { wakeAt: instant(ins.until, 'until'), delay: null };
      return { wakeAt: null, delay: durationMs(ins.delay_ms, 'delay_ms') };
    } catch (error) {
      if (error instanceof ValueProfileError) return error;
      throw error;
    }
  }

  /**
   * A durable sleep: one call writes the checkpoint, schedules the task and ends the lease. A
   * replayed sleep that isn't over yet calls it again (no kill points: it is a replay), and the
   * engine keeps the stored wake time. Returns undefined when the sleep is over and the handler goes on.
   */
  async sleep(lease: Lease, seq: number, ins: Instruction, args: { wakeAt: string | null; delay: number | null }, op: number, attempt: number,
    signal: AbortSignal, replayed = false): Promise<HandlerOutcome | undefined> {
    const name = ins.name as string;
    if (replayed) {
      if (signal.aborted) throw signal.reason as Error;
    } else {
      await this.checkpointGate('before_sleep', lease, attempt, signal, op, name);
    }
    const [row] = (await this.call<{ status: string; wake_at: string | null }>(
      'select status, wake_at from ripresa_v1.sleep($1, $2, $3, $4, $5, $6, $7)', [...this.leaseArgs(lease), seq, name, args.wakeAt, args.delay])) as [{ status: string; wake_at: string | null }];
    if (ins.rejected !== undefined) this.protocol.emit({ event: 'op_accepted', task_id: lease.taskId, attempt, op });
    if (row.status === 'conflict') throw new Conflict(seq, 'sleep', name); // nothing changed; the lease is kept
    if (row.status === 'lease_lost') return 'lease_lost';
    // The stored wake time came after the claim: the engine answers elapsed and keeps the lease; go on.
    if (row.status === 'elapsed') return undefined;
    // Every other answer ended the lease: suspended, cancelled (a cancellation was pending) or
    // quarantined (the stored sleep at this seq is corrupt; the engine quarantined the task).
    if (!['suspended', 'cancelled', 'quarantined'].includes(row.status)) throw new Error(`sleep answered ${row.status}`);
    this.running.delete(lease.taskId);
    if (row.status !== 'suspended') return row.status as HandlerOutcome;
    if (!replayed) await this.protocol.killPoint('after_sleep', { task_id: lease.taskId, attempt, op, name });
    return 'suspended';
  }

  /**
   * E06's durable operations (contract, "Waits, mailboxes and child workflows (E06)", SDK rules 1 to
   * 10): replayed from the checkpoint at `seq`, of its kind and name, or called. A `spawn` records
   * its child's id under its name, for later sends and waits; a `receive` or `wait` that suspends or
   * cancels ends the attempt. Returns the value the handler gets (JSON text, for "echo": "steps"),
   * a refusal at a bound (RP003, rule 8), or how the attempt ended.
   */
  async durable(o: { ins: Instruction; seq: number; op: number; attempt: number; lease: Lease; parent: string | null; stored: Map<number, StoredCheckpoint>;
    handles: Map<string, string>; signal: AbortSignal }): Promise<{ name: string; value: string } | { rejected: 'children' | 'messages' | null } | { drained: true } | { end: HandlerOutcome }> {
    const { ins, seq, op, attempt, lease, stored, handles, signal } = o;
    const kind = ins.op as 'spawn' | 'send' | 'receive' | 'wait';
    const name = operationName(ins.name ?? (kind === 'spawn' ? ins.task : kind === 'wait' ? 'wait' : ins.topic), 'name');
    const child = (n: unknown): string => {
      const id = handles.get(String(n));
      if (id === undefined) throw new UserError({ type: 'unknown_child', message: `no spawn named ${String(n)} before operation ${op}` }, false, op);
      return id;
    };
    if (signal.aborted) throw signal.reason as Error;
    const ids = kind === 'wait' ? (ins.children as unknown[]).map(child) : []; // a child wait's children, as spawn returned them
    let value: string;
    const replay = stored.get(seq);
    if (replay !== undefined) {
      if (replay.kind !== kind || replay.name !== name) throw new Diverged(seq, kind, name, replay);
      const text = this.decodeStored(replay.value);
      if (text === undefined || !e06Value(kind, text)) throw new Undecodable(seq, replay);
      const why = this.replayMismatch(kind, ins, text, ids.length);
      if (why !== undefined) throw new Diverged(seq, kind, name, replay, why);
      value = text;
    } else {
      let sql: string;
      let args: unknown[];
      if (kind === 'spawn') {
        sql = 'select status, json_build_object(\'task_id\', child_id, \'created\', created)::text as value from ripresa_v1.spawn($1, $2, $3, $4, $5, $6, $7::jsonb, $8::jsonb)';
        args = [seq, name, ins.task, escaped(encodeTagged(ins.payload ?? null, 'payload') ?? 'null'), encodeTagged(optionsInUnit((ins.options ?? {}) as Record<string, unknown>), 'options') ?? '{}'];
      } else if (kind === 'send') {
        const to = ins.to === 'parent' ? { task_id: o.parent } : isRecord(ins.to) && 'child' in ins.to ? { task_id: child(ins.to.child) } : ins.to;
        sql = 'select status, value::text as value from ripresa_v1.send($1, $2, $3, $4, $5, $6::jsonb, $7, $8::jsonb)';
        args = [seq, name, JSON.stringify(to), ins.topic, escaped(encodeTagged(ins.payload ?? null, 'payload') ?? 'null')];
      } else if (kind === 'receive') {
        sql = 'select status, outcome::text as value from ripresa_v1.receive($1, $2, $3, $4, $5, $6, $7)';
        args = [seq, name, ins.topic, ins.timeout_ms === undefined ? null : durationMs(ins.timeout_ms, 'timeout_ms')];
      } else {
        sql = 'select status, outcome::text as value from ripresa_v1.wait_tasks($1, $2, $3, $4, $5, $6::uuid[], $7, $8, $9::jsonb)';
        args = [seq, name, ids, this.waitMode(ins), ins.timeout_ms === undefined ? null : durationMs(ins.timeout_ms, 'timeout_ms'),
          JSON.stringify(ins.cancel_on_timeout === false ? { cancel_on_timeout: false } : {})];
      }
      let row: { status: string; value: string | null };
      try {
        [row] = (await this.call<{ status: string; value: string | null }>(sql, [...this.leaseArgs(lease), ...args])) as [{ status: string; value: string | null }];
      } catch (error) {
        // RP003 (rule 8): the call took its seq and left no record (rule 9). Its bound is the setting
        // the engine names in CONSTRAINT, never guessed from the call's kind or the message: none
        // named, none reported (null), as TypeScript's TaskBoundError has it.
        if (sqlstate(error) === 'RP004') {
          // E11: a spawn of a drained (queue, task, version) took its seq and left no record, as RP003 does.
          if (ins.rejected !== 'version_drained') throw new UserError({ type: 'version_drained', message: diagnostic(error) }, false, op);
          this.protocol.emit({ event: 'op_rejected', task_id: lease.taskId, attempt, op, error: 'version_drained', message: diagnostic(error) });
          return { drained: true };
        }
        if (sqlstate(error) !== 'RP003') throw error;
        const bound = taskBound(error);
        const message = bound === null ? 'the task is at a per-task bound the engine did not name' : `the task is at its ${bound} bound`;
        if (ins.rejected !== 'task_bound') throw new UserError({ type: 'task_bound', message }, false, op);
        this.protocol.emit({ event: 'op_rejected', task_id: lease.taskId, attempt, op, error: 'task_bound', bound, message });
        return { rejected: bound };
      }
      if (ins.rejected !== undefined) this.protocol.emit({ event: 'op_accepted', task_id: lease.taskId, attempt, op });
      if (row.status === 'conflict') throw new Conflict(seq, kind, name);
      if (row.status === 'lease_lost') return { end: 'lease_lost' };
      if (['waiting', 'cancelled', 'quarantined'].includes(row.status)) {
        this.running.delete(lease.taskId);
        return { end: row.status === 'waiting' ? 'suspended' : (row.status as HandlerOutcome) };
      }
      if (!['stored', 'exists', 'resolved'].includes(row.status) || row.value === null) throw new Error(`${kind} answered ${row.status}`);
      value = row.value;
    }
    if (kind === 'spawn') handles.set(name, (JSON.parse(value) as { task_id: string }).task_id);
    if ((kind === 'receive' || kind === 'wait') && /^\{\s*"outcome"\s*:\s*"cancelled"\s*\}$/.test(value)) {
      // A recorded cancellation, replayed after an administrator's resume (rule 10).
      throw new UserError({ type: 'wait_cancelled', message: `operation ${op}: the wait was cancelled` }, false, op);
    }
    if (kind === 'wait' && /"outcome"\s*:\s*"value"/.test(value)) {
      value = await this.childResults(lease.taskId, seq, name, value, ids, replay ?? { kind, name, value, ok: null });
    }
    return { name, value };
  }

  /** A child wait's mode, as the instruction says (default all). */
  waitMode(ins: Instruction): string {
    return ins.mode === 'first' ? 'first' : 'all';
  }

  /** Whether the runner makes that check of a replayed wait: always. A broken runner skips one. */
  checks(_check: WaitCheck): boolean {
    return true;
  }

  /**
   * E06's SDK rule 3: what makes a replayed receive or child wait nondeterminism beyond another kind
   * or name (`n` is the number of children the call passes). A recorded timeout for a call without
   * one; a child wait whose recorded mode isn't the call's, whose count isn't the number of children
   * passed (`all`) or whose index is out of their range (`first`). Undefined when the record fits the
   * call. The reason names the operation's metadata only, never the recorded value's numbers.
   */
  replayMismatch(kind: string, ins: Instruction, text: string, n: number): string | undefined {
    if (kind !== 'receive' && kind !== 'wait') return undefined;
    const v = JSON.parse(text) as { outcome: string; value?: { mode?: string; count?: number; index?: number } };
    if (v.outcome === 'timeout' && ins.timeout_ms === undefined && this.checks('timeout')) return 'the history recorded a timeout, the handler waits without one';
    if (kind !== 'wait' || v.outcome !== 'value') return undefined;
    const w = v.value!;
    if (w.mode !== this.waitMode(ins) && this.checks('mode')) return `the history recorded a wait for ${String(w.mode)} of the children, the handler waits for ${this.waitMode(ins)}`;
    if (w.mode === 'all' && w.count !== n && this.checks('count')) return 'the history recorded a wait for another number of children than the handler passes';
    if (w.mode === 'first' && (w.index ?? 0) >= n && this.checks('index')) return 'the history recorded a first child at a position beyond the children the handler passes';
    return undefined;
  }

  /**
   * Rule 7: a resolved child wait's rows, read without the lease in pages, presented in the order of
   * the children passed (`all`) or as the winner with its index (`first`): each child's state, with
   * its result (succeeded) or error (failed, cancelled). Any set of rows but `count` rows at 0 to
   * `count` − 1, or the winner's one row at `index`, is undecodable; a row whose child isn't the one
   * passed at its position is nondeterminism (rule 3; a position beyond them is the count's or the
   * index's check).
   */
  async childResults(taskId: string, seq: number, name: string, outcome: string, ids: readonly string[], stored: StoredCheckpoint): Promise<string> {
    type Row = { idx: number; task_id: string; state: string; result: string | null; error: string | null };
    const rows: Row[] = [];
    for (let after = -1; ;) {
      const page = await this.call<Row>(
        'select idx, task_id, state, result::text as result, error::text as error from ripresa_v1.wait_results($1, $2, $3, 1000)', [taskId, seq, after]);
      rows.push(...page);
      if (page.length < 1000) break;
      after = page.at(-1)!.idx;
    }
    const w = (JSON.parse(outcome) as { value: { mode: string; count: number; index?: number } }).value;
    const expected = w.mode === 'first' ? [w.index ?? 0] : Array.from({ length: w.count }, (_, k) => k);
    if (this.checks('rows') && (rows.length !== expected.length || rows.some((r, k) => r.idx !== expected[k]))) throw new Undecodable(seq, stored);
    for (const r of rows) {
      const passed = ids[r.idx];
      if (passed !== undefined && r.task_id !== passed && this.checks('child')) {
        throw new Diverged(seq, 'wait', name, stored, `the history recorded another child at position ${r.idx} than the one the handler passes there`);
      }
    }
    const each = rows.map((r) => this.presentChild(r));
    return w.mode === 'first'
      ? `{"outcome":"value","index":${w.index ?? rows[0]?.idx ?? 0},"child":${each[0] ?? 'null'}}`
      : `{"outcome":"value","children":[${each.join(',')}]}`;
  }

  /**
   * One child's row as the handler sees it: its result, or its error's type and message (the
   * fields every SDK's error has; error records may carry SDK-specific ones besides, STATUS).
   */
  presentChild(r: { state: string; result: string | null; error: string | null }): string {
    if (r.state === 'succeeded') return `{"state":"succeeded","result":${r.result ?? 'null'}}`;
    const e = r.error === null ? null : (JSON.parse(r.error) as { type?: unknown; message?: unknown });
    const error = e === null ? 'null' : JSON.stringify({ ...(e.type === undefined ? {} : { type: e.type }), ...(e.message === undefined ? {} : { message: e.message }) });
    return `{"state":${JSON.stringify(r.state)},"error":${error}}`;
  }

  /** Rule 11: the run continues as new: the attempt ends as an outcome does, never returning to the handler. */
  async continueAsNew(lease: Lease, ins: Instruction, attempt: number, op: number, signal: AbortSignal): Promise<HandlerOutcome | 'refused'> {
    await this.settleEscaped(lease, true);
    if (signal.aborted) throw signal.reason as Error;
    const options = {
      ...(ins.delay_ms === undefined ? {} : { delay_ms: durationMs(ins.delay_ms, 'delay_ms') }),
      ...(ins.handler_version === undefined ? {} : { handler_version: Number(ins.handler_version) }), // E11: the new run's version
    };
    let row: { status: string };
    try {
      [row] = (await this.call<{ status: string }>('select status from ripresa_v1.continue_as_new($1, $2, $3, $4::jsonb, $5::jsonb)',
        [...this.leaseArgs(lease), escaped(encodeTagged(ins.payload ?? null, 'payload') ?? 'null'), JSON.stringify(options)])) as [{ status: string }];
    } catch (error) {
      // E11: continuing into a drained version, given or kept, is refused (RP004) with nothing written:
      // the attempt goes on (continue_as_new takes no seq).
      if (sqlstate(error) !== 'RP004') throw error;
      if (ins.rejected !== 'version_drained') throw new UserError({ type: 'version_drained', message: diagnostic(error) }, false, op);
      this.protocol.emit({ event: 'op_rejected', task_id: lease.taskId, attempt, op, error: 'version_drained', message: diagnostic(error) });
      return 'refused';
    }
    if (ins.rejected !== undefined) this.protocol.emit({ event: 'op_accepted', task_id: lease.taskId, attempt, op });
    if (row.status === 'lease_lost') return 'lease_lost';
    this.running.delete(lease.taskId);
    return row.status === 'continued' ? 'continued' : (row.status as HandlerOutcome);
  }

  /** The producer's send (rule 12): the delivery and the task reached, or the bound it hit. */
  async produceSend(command: Extract<Command, { type: 'send' }>): Promise<void> {
    try {
      const { rows } = await this.pool.query<{ status: string; task_id: string | null }>('select status, task_id from ripresa_v1.send($1::jsonb, $2, $3::jsonb)',
        [JSON.stringify(command.target), command.topic, escaped(encodeTagged(command.payload ?? null, 'payload') ?? 'null')]);
      this.protocol.emit({ event: 'sent', id: command.id, task_id: rows[0]!.task_id, delivery: rows[0]!.status });
    } catch (error) {
      if (sqlstate(error) !== 'RP003') throw error;
      const bound = taskBound(error);
      this.protocol.emit({ event: 'rejected', id: command.id, error: 'task_bound', bound, message: bound === null ? 'the target is at a per-task bound the engine did not name' : `the target is at its ${bound} bound` });
    }
  }

  /** An operation the value profile refused: expected when the scenario says so, else a handler error. */
  rejectedOp(lease: Lease, attempt: number, op: number, ins: Instruction, error: Error): 'rejected' {
    if (ins.rejected === undefined) throw new UserError({ type: 'value_profile', message: error.message }, false, op);
    this.protocol.emit({ event: 'op_rejected', task_id: lease.taskId, attempt, op, error: 'value_profile', message: error.message });
    return 'rejected';
  }

  /** Step 7: the handler returned. A result the value profile refuses fails the task (OI-12). */
  async finish(lease: Lease, attempt: number, op: number, result: string, signal: AbortSignal): Promise<HandlerOutcome> {
    await this.settleEscaped(lease, true); // nothing ends the attempt while its user code runs (item 9)
    await this.checkpointGate('before_complete', lease, attempt, signal, op);
    let status: string;
    try {
      [{ status }] = (await this.call<{ status: string }>(
        'select ripresa_v1.complete($1, $2, $3, $4::jsonb) as status', [...this.leaseArgs(lease), escaped(result)])) as [{ status: string }];
    } catch (error) {
      if (!sqlstate(error)?.startsWith('22')) throw error;
      return this.fail(lease, attempt, profileError(error, op), signal);
    }
    if (status !== 'ok') return 'lease_lost';
    this.running.delete(lease.taskId);
    await this.protocol.killPoint('after_complete', { task_id: lease.taskId, attempt, op });
    return 'completed';
  }

  /** Step 7: the handler raised. Non-retryable errors say so; the engine decides about retries. */
  async fail(lease: Lease, attempt: number, error: UserError, signal: AbortSignal): Promise<HandlerOutcome> {
    await this.settleEscaped(lease, true);
    try {
      await this.checkpointGate('before_fail', lease, attempt, signal, error.op);
    } catch (stop) {
      if (stop instanceof Stop) return this.stopped(lease, stop.outcome);
      throw stop;
    }
    const send = (e: UserError): Promise<Array<{ status: string }>> => this.call<{ status: string }>(
      'select status from ripresa_v1.fail($1, $2, $3, $4::jsonb, $5)', [...this.leaseArgs(lease), JSON.stringify(e.error), e.retryable]);
    let row: { status: string } | undefined;
    try {
      [row] = await send(error);
    } catch (refused) {
      // An error the value profile refuses fails the task as non-retryable, with the SDK's own
      // value_profile error in its place (OI-12; STATUS, errors).
      if (!sqlstate(refused)?.startsWith('22') || error.error.type === 'value_profile') throw refused;
      [row] = await send(profileError(refused, error.op));
    }
    if (row!.status === 'lease_lost') return 'lease_lost';
    this.running.delete(lease.taskId);
    await this.protocol.killPoint('after_fail', { task_id: lease.taskId, attempt, ...(error.op === undefined ? {} : { op: error.op }) });
    return row!.status === 'cancelled' ? 'cancelled' : 'failed';
  }

  /** The worker stopped the handler: acknowledge a cancellation (step 4), release on shutdown (step 8). */
  async stopped(lease: Lease, outcome: HandlerOutcome): Promise<HandlerOutcome> {
    await this.settleEscaped(lease, true);
    if (outcome === 'cancelled') {
      const [row] = await this.call<{ status: string }>('select ripresa_v1.acknowledge_cancel($1, $2, $3) as status', this.leaseArgs(lease));
      return row!.status === 'cancelled' ? 'cancelled' : 'lease_lost';
    }
    if (outcome === 'released') {
      const [row] = await this.call<{ status: string }>('select ripresa_v1.release($1, $2, $3) as status', this.leaseArgs(lease));
      return row!.status === 'ok' ? 'released' : row!.status === 'cancelled' ? 'cancelled' : 'lease_lost';
    }
    return outcome; // a lost lease: do nothing (step 7)
  }

  // Step 8: stop claiming, give handlers the grace period, then release what is still running.
  async stop(id: number): Promise<void> {
    this.stopping = true;
    const deadline = Date.now() + this.options.shutdown_grace_ms;
    while (this.running.size > 0 && Date.now() < deadline) await new Promise((r) => setTimeout(r, 20));
    for (const r of this.running.values()) r.abort.abort(new Stop('released'));
    this.#wake?.(); // a claim loop asleep on its listener goes on, sees stopping and ends
    await Promise.all(this.#loops);
    if (this.#listener !== undefined) await Promise.race([this.#listener.end(), new Promise((r) => setTimeout(r, 1000))]);
    await this.pool.end();
    // A renewal still unanswered (a proxy holding it) doesn't hold up the exit.
    await Promise.race([this.renewer.end(), new Promise((r) => setTimeout(r, 1000))]);
    this.protocol.emit({ event: 'stopped', id });
    process.exit(0);
  }

      /**
       * budget_reserve for the call at `seq` (E22): `reserved`, `exists` (a repeat after a lost reply)
       * or `exhausted`, with the unit and key of the first budget without room; `lease_lost` stops the
       * handler.
       */
      async budgetReserve(lease: Lease, seq: number, budget: Budgeted, signal: AbortSignal): Promise<{ status: string; unit: string | null; key: string | null }> {
        if (signal.aborted) throw signal.reason as Error;
    // Keys only when the call names some: p_keys' default is none, so the trace shows none either.
    const keys = budget.keys ?? [];
    const amounts = encodeTagged(budget.reserve, 'budget.reserve') ?? '{}';
    const [row] = await this.call<{ status: string; unit: string | null; key: string | null }>(keys.length === 0
      ? 'select status, unit, key from ripresa_v1.budget_reserve($1, $2, $3, $4, $5::jsonb)'
      : 'select status, unit, key from ripresa_v1.budget_reserve($1, $2, $3, $4, $5::jsonb, $6::text[])',
    keys.length === 0 ? [...this.leaseArgs(lease), seq, amounts] : [...this.leaseArgs(lease), seq, amounts, keys]);
        if (row!.status === 'lease_lost') throw new Stop('lease_lost');
        return row!;
      }

      /**
       * putStep for a call under budgets: budget_settle at the usage the call reported (its reservation
       * when the scenario gives none) and the step's put_checkpoint in one transaction (contract,
       * budget_settle), on a connection of its own. `lease_lost` from either rolls back and stops the
       * handler; `conflict` rolls back and is nondeterminism, as putStep's.
       */
      async putStepSettled(lease: Lease, seq: number, name: string, value: string, budget: Budgeted, signal: AbortSignal, op?: number): Promise<{ status: string; value: string; ok: string | null }> {
        if (signal.aborted) throw signal.reason as Error;
        const client = await this.pool.connect();
        try {
          await client.query('begin');
          try {
            const usage = encodeTagged(budget.usage ?? budget.reserve, 'budget.usage') ?? '{}';
            const settled = (await client.query<{ s: string }>('select ripresa_v1.budget_settle($1, $2, $3, $4, $5::jsonb) as s',
              [...this.leaseArgs(lease), seq, usage])).rows[0]!.s;
            if (settled === 'lease_lost') throw new Stop('lease_lost');
            const row = (await client.query<{ status: string; value: string; ok: string | null }>(
              "select status, value, value -> 'ok' as ok from ripresa_v1.put_checkpoint($1, $2, $3, $4, $5, $6, $7::jsonb)",
              [...this.leaseArgs(lease), seq, 'step', name, value])).rows[0]!;
            if (row.status === 'lease_lost') throw new Stop('lease_lost');
            if (row.status === 'conflict') throw new Conflict(seq, 'step', name);
            await client.query('commit');
            return row;
          } catch (error) {
            await client.query('rollback').catch(() => {});
            if (sqlstate(error)?.startsWith('22')) throw profileError(error, op); // a step value the profile refuses
            throw error;
          }
        } finally {
          client.release();
        }
      }
}
