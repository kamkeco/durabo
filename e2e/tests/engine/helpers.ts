// Helpers for the engine's tests: a dedicated session on a virtual clock (ripresa.fake_now) or on
// the database's real clock, with typed calls to the ripresa_v1 functions, and a way to catch SQL
// errors.

import type pg from 'pg';

import type { TestDb } from '../../fixtures/index.ts';

export const T0 = '2030-01-01T00:00:00.000Z';
export const WORKER_A = '00000000-0000-4000-8000-00000000000a';
export const WORKER_B = '00000000-0000-4000-8000-00000000000b';
export const CAPS = [{ task: 'job', version: 1 }];
export const BOOM = { type: 'Boom', message: 'boom' };

/** What claim returns. bigint columns (epoch) arrive as strings. */
export interface Claimed {
  task_id: string;
  epoch: string;
  lease_token: string;
  lease_expires_at: Date;
  queue: string;
  task: string;
  handler_version: number;
  payload: unknown;
  headers: Record<string, string>;
  failures: number;
  max_attempts: number;
  enqueued_at: Date;
  parent_id: string | null;
  root_id: string | null;
  deadline_at: Date | null;
}

export interface Lease {
  task_id: string;
  epoch: string | number;
  lease_token: string;
}

export interface TaskRow {
  task_id: string;
  queue: string;
  task: string;
  state: string;
  result: unknown;
  error: Record<string, unknown> | null;
  epoch: string;
  failures: number;
  max_attempts: number;
  run_at: Date;
  enqueued_at: Date;
  finished_at: Date | null;
  cancel_requested: boolean;
  /** The recovery budget (revised OI-14): lost leases since the last reset, and its bound. */
  losses: number;
  max_losses: number;
}

export interface PgError {
  code?: string;
  message?: string;
}

/** Resolves to the error a statement raised, or null when it succeeded. */
export async function sqlError(run: Promise<unknown>): Promise<PgError | null> {
  return run.then(
    () => null,
    (err: PgError) => err,
  );
}

/** JSON nested `depth` arrays deep: depth 1 is [0]. */
export function nested(depth: number): string {
  return '['.repeat(depth) + '0' + ']'.repeat(depth);
}

/** A dedicated session whose clock is ripresa.fake_now, starting at T0. */
export class Engine {
  private nowMs: number;

  private constructor(
    readonly client: pg.Client,
    start: string,
  ) {
    this.nowMs = Date.parse(start);
  }

  static async open(db: TestDb, start: string = T0): Promise<Engine> {
    const engine = new Engine(await db.session(), start);
    await engine.setNow(start);
    return engine;
  }

  /** A session on a connection the test opened itself (on another server), its clock at `start`. */
  static async fromClient(client: pg.Client, start: string = T0): Promise<Engine> {
    const engine = new Engine(client, start);
    await engine.setNow(start);
    return engine;
  }

  /** A dedicated session on the database's real clock: ripresa.fake_now is unset. */
  static async openRealClock(db: TestDb): Promise<Engine> {
    const engine = new Engine(await db.session(), T0);
    await engine.client.query("select set_config('ripresa.fake_now', '', false)");
    engine.nowMs = Number.NaN;
    return engine;
  }

  get now(): Date {
    return new Date(this.nowMs);
  }

  async setNow(at: string | Date): Promise<void> {
    const iso = typeof at === 'string' ? at : at.toISOString();
    await this.client.query("select set_config('ripresa.fake_now', $1, false)", [iso]);
    this.nowMs = Date.parse(iso);
  }

  async advance(ms: number): Promise<void> {
    await this.setNow(new Date(this.nowMs + ms));
  }

  async pid(): Promise<number> {
    return (await this.one<{ pid: number }>('select pg_backend_pid() as pid')).pid;
  }

  async query<R extends pg.QueryResultRow = Record<string, unknown>>(text: string, params: unknown[] = []): Promise<R[]> {
    return (await this.client.query<R>(text, params)).rows;
  }

  async one<R extends pg.QueryResultRow = Record<string, unknown>>(text: string, params: unknown[] = []): Promise<R> {
    const rows = await this.query<R>(text, params);
    if (rows.length !== 1) throw new Error(`expected one row, got ${rows.length}: ${text}`);
    return rows[0] as R;
  }

  /**
   * put_queue. Outside a transaction of the test's own, in a READ COMMITTED one, as SDKs and the CLI
   * run it: put_queue refuses a change to the per-key settings under REPEATABLE READ and
   * SERIALIZABLE (25000), which RIPRESA_E2E_ISOLATION may make the database's default. Inside the
   * test's transaction, at that transaction's level.
   */
  async putQueue(name: string, options: Record<string, unknown>): Promise<Record<string, unknown>> {
    const sql = 'select * from ripresa_v1.put_queue($1, $2)';
    const params = [name, JSON.stringify(options)];
    if (this.client.getTransactionStatus() !== 'I') return this.one(sql, params);
    await this.client.query('begin isolation level read committed');
    try {
      const row = await this.one(sql, params);
      await this.client.query('commit');
      return row;
    } catch (err) {
      await this.client.query('rollback').catch(() => undefined);
      throw err;
    }
  }

  async enqueue(queue: string, task: string, payload: unknown, options: Record<string, unknown> = {}): Promise<string> {
    const row = await this.one<{ task_id: string; created: boolean }>(
      'select * from ripresa_v1.enqueue($1, $2, $3, $4)',
      [queue, task, JSON.stringify(payload), JSON.stringify(options)],
    );
    return row.task_id;
  }

  async claim(
    queue = 'q',
    opts: { worker?: string; caps?: unknown; limit?: number; leaseMs?: number } = {},
  ): Promise<Claimed[]> {
    return this.query<Claimed>('select * from ripresa_v1.claim($1, $2, $3, $4, $5)', [
      opts.worker ?? WORKER_A,
      queue,
      JSON.stringify(opts.caps ?? CAPS),
      opts.limit ?? 10,
      opts.leaseMs ?? 10_000,
    ]);
  }

  async claimOne(queue = 'q', opts: { worker?: string; caps?: unknown; leaseMs?: number } = {}): Promise<Claimed> {
    const claimed = await this.claim(queue, { ...opts, limit: 1 });
    if (claimed.length !== 1) throw new Error(`expected to claim one task from ${queue}, got ${claimed.length}`);
    return claimed[0] as Claimed;
  }

  async renew(leases: Lease[], leaseMs = 10_000, worker = WORKER_A) {
    const items = leases.map((l) => ({ task_id: l.task_id, epoch: Number(l.epoch), lease_token: l.lease_token }));
    return this.query<{ task_id: string; status: string; lease_expires_at: Date | null }>(
      'select * from ripresa_v1.renew($1, $2, $3)',
      [worker, JSON.stringify(items), leaseMs],
    );
  }

  async complete(l: Lease, result: unknown = null): Promise<string> {
    const row = await this.one<{ s: string }>('select ripresa_v1.complete($1, $2, $3, $4) as s', [
      l.task_id,
      l.epoch,
      l.lease_token,
      JSON.stringify(result),
    ]);
    return row.s;
  }

  async fail(l: Lease, error: unknown = BOOM, retryable = true) {
    return this.one<{ status: string; retry_at: Date | null }>('select * from ripresa_v1.fail($1, $2, $3, $4, $5)', [
      l.task_id,
      l.epoch,
      l.lease_token,
      JSON.stringify(error),
      retryable,
    ]);
  }

  async release(l: Lease): Promise<string> {
    return (await this.one<{ s: string }>('select ripresa_v1.release($1, $2, $3) as s', [l.task_id, l.epoch, l.lease_token])).s;
  }

  async acknowledgeCancel(l: Lease): Promise<string> {
    const sql = 'select ripresa_v1.acknowledge_cancel($1, $2, $3) as s';
    return (await this.one<{ s: string }>(sql, [l.task_id, l.epoch, l.lease_token])).s;
  }

  async quarantine(l: Lease, reason: unknown = { type: 'Nondeterminism', message: 'diverged' }): Promise<string> {
    const sql = 'select ripresa_v1.quarantine($1, $2, $3, $4) as s';
    return (await this.one<{ s: string }>(sql, [l.task_id, l.epoch, l.lease_token, JSON.stringify(reason)])).s;
  }

  async putCheckpoint(l: Lease, seq: number, kind: string, name: string, value: unknown) {
    return this.one<{ status: string; value: unknown }>('select * from ripresa_v1.put_checkpoint($1, $2, $3, $4, $5, $6, $7)', [
      l.task_id,
      l.epoch,
      l.lease_token,
      seq,
      kind,
      name,
      JSON.stringify(value),
    ]);
  }

  async sleep(l: Lease, seq: number, name: string, at: { wakeAt?: string; delayMs?: number }) {
    return this.one<{ status: string; wake_at: Date | null }>('select * from ripresa_v1.sleep($1, $2, $3, $4, $5, $6, $7)', [
      l.task_id,
      l.epoch,
      l.lease_token,
      seq,
      name,
      at.wakeAt ?? null,
      at.delayMs ?? null,
    ]);
  }

  async checkpoints(taskId: string) {
    return this.query<{ seq: number; kind: string; name: string; value: unknown }>(
      'select seq, kind, name, value from ripresa_v1.checkpoints($1)',
      [taskId],
    );
  }

  async tick(maxMs = 1000) {
    return this.one<{ next_due_at: Date | null; report: Record<string, Record<string, unknown>> }>(
      'select * from ripresa_v1.tick(null, $1)',
      [maxMs],
    );
  }

  async cancel(taskId: string): Promise<string> {
    return (await this.one<{ s: string }>('select ripresa_v1.cancel($1) as s', [taskId])).s;
  }

  async task(taskId: string): Promise<TaskRow> {
    return this.one<TaskRow>('select * from ripresa_v1.task($1)', [taskId]);
  }

  async attempts(taskId: string) {
    return this.query<{ epoch: string; outcome: string; worker_id: string }>(
      'select epoch, outcome, worker_id from ripresa.attempts where task_id = $1 order by epoch',
      [taskId],
    );
  }
}

export const pause = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

/** The seed of a generative test: RIPRESA_E2E_SEED when it's set, so a failure replays, else random. */
export function seedFromEnv(): number {
  const fromEnv = process.env.RIPRESA_E2E_SEED;
  return fromEnv ? Number(fromEnv) >>> 0 : Math.floor(Math.random() * 2 ** 32);
}

/** A small seeded random generator (mulberry32): the same seed gives the same run. */
export class Rng {
  private state: number;

  constructor(readonly seed: number) {
    this.state = seed >>> 0;
  }

  /** A number in [0, 1). */
  next(): number {
    this.state = (this.state + 0x6d2b79f5) >>> 0;
    let t = this.state;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  }

  /** An integer from lo to hi, both included. */
  int(lo: number, hi: number): number {
    return lo + Math.floor(this.next() * (hi - lo + 1));
  }

  pick<T>(items: readonly T[]): T {
    return items[this.int(0, items.length - 1)] as T;
  }

  chance(p: number): boolean {
    return this.next() < p;
  }
}

/** What an SDK in JavaScript makes of a JSON text it decodes and encodes again. */
export function javascriptRoundTrip(text: string): string {
  return JSON.stringify(JSON.parse(text));
}

/**
 * What Python's json.loads then json.dumps make of a JSON text: a number without a fraction or
 * exponent is an exact int, any other becomes a float printed by repr (shortest digits, an
 * exponent below 1e-4 or from 1e16, ".0" on integral values).
 */
export function pythonRoundTrip(text: string): string {
  let out = '';
  for (let i = 0; i < text.length; ) {
    const ch = text[i] as string;
    if (ch === '"') {
      let j = i + 1;
      while (text[j] !== '"') j += text[j] === '\\' ? 2 : 1;
      out += text.slice(i, j + 1);
      i = j + 1;
    } else if (ch === '-' || (ch >= '0' && ch <= '9')) {
      const token = (/^-?\d+(\.\d+)?([eE][+-]?\d+)?/.exec(text.slice(i)) as RegExpExecArray)[0];
      out += pythonNumber(token);
      i += token.length;
    } else {
      out += ch;
      i++;
    }
  }
  return out;
}

function pythonNumber(token: string): string {
  if (/^-?\d+$/.test(token)) return BigInt(token).toString();
  const x = Number(token);
  if (x === 0) return Object.is(x, -0) ? '-0.0' : '0.0';
  const [mantissa, exponent] = x.toExponential().split('e') as [string, string];
  const exp = Number(exponent);
  const digits = mantissa.replace('-', '').replace('.', '');
  const sign = x < 0 ? '-' : '';
  if (exp < -4 || exp >= 16) {
    const m = digits.length > 1 ? `${digits[0]}.${digits.slice(1)}` : digits;
    return `${sign}${m}e${exp < 0 ? '-' : '+'}${String(Math.abs(exp)).padStart(2, '0')}`;
  }
  if (exp >= digits.length - 1) return `${sign}${digits}${'0'.repeat(exp - digits.length + 1)}.0`;
  if (exp >= 0) return `${sign}${digits.slice(0, exp + 1)}.${digits.slice(exp + 1)}`;
  return `${sign}0.${'0'.repeat(-exp - 1)}${digits}`;
}

/** Every lease-owned function, with what it returns for a lost lease (`lost(name)`). */
export const LEASE_OWNED: [string, (e: Engine, lease: Lease) => Promise<string>][] = [
  ['renew', async (e, l) => (await e.renew([l]))[0]?.status ?? 'none'],
  ['complete', (e, l) => e.complete(l, 'stale')],
  ['fail', async (e, l) => (await e.fail(l)).status],
  ['release', (e, l) => e.release(l)],
  ['acknowledge_cancel', (e, l) => e.acknowledgeCancel(l)],
  ['quarantine', (e, l) => e.quarantine(l)],
  ['put_checkpoint', async (e, l) => (await e.putCheckpoint(l, 0, 'step', 's', { ok: 'stale' })).status],
  ['sleep', async (e, l) => (await e.sleep(l, 0, 'nap', { delayMs: 60_000 })).status],
];

export const lost = (name: string) => (name === 'renew' ? 'lost' : 'lease_lost');

/** Everything the engine stores about a task. */
export async function snapshot(e: Engine, id: string) {
  return e.one(
    `select (select to_jsonb(t) from ripresa.tasks t where t.id = $1) as task,
            (select jsonb_agg(to_jsonb(a) order by a.epoch) from ripresa.attempts a where a.task_id = $1) as attempts,
            (select jsonb_agg(to_jsonb(c) order by c.seq) from ripresa.checkpoints c where c.task_id = $1) as checkpoints,
            (select to_jsonb(l) from ripresa.leases l where l.task_id = $1) as lease`,
    [id],
  );
}

/** Waits until the database clock has passed a task's lease expiry, as `session` sees the lease. */
export async function waitUntilLeaseExpired(
  session: { query<R extends pg.QueryResultRow>(text: string, params?: unknown[]): Promise<R[]> },
  taskId: string,
): Promise<void> {
  for (let i = 0; i < 500; i++) {
    const rows = await session.query<{ past: boolean }>(
      'select clock_timestamp() > l.expires_at as past from ripresa.leases as l where l.task_id = $1',
      [taskId],
    );
    if (rows[0]?.past) return;
    await pause(20);
  }
  throw new Error(`the lease of ${taskId} never expired`);
}

/** Waits until a backend is blocked on a lock. */
export async function waitUntilBlocked(db: TestDb, pid: number): Promise<void> {
  for (let i = 0; i < 200; i++) {
    const rows = await db.query<{ wait: string | null }>(
      'select wait_event_type as wait from pg_stat_activity where pid = $1',
      [pid],
    );
    if (rows[0]?.wait === 'Lock') return;
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  throw new Error(`backend ${pid} never blocked on a lock`);
}
