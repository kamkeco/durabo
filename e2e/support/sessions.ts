// Forced interleavings: drive several PostgreSQL sessions step by step, hold one at a chosen point,
// and assert that a statement is blocked on a lock, as research/pgtask/p8_interleavings.py does by
// hand.
//
// Two ways to hold a session at a point:
// - a lock it will need: an uncommitted row lock (`select ... for update` in an open transaction)
//   or an uncommitted insert of the same key, held by another session; the statement under test
//   stops at its own lock and resumes when the holder commits or rolls back;
// - a gate (an advisory-lock barrier): the session, or any process, runs `gate.sql` where it
//   should wait, and passes when the test opens the gate.

import type pg from 'pg';

import type { TestDb } from '../fixtures/db.ts';
import { EVIDENCE, type EvidenceSource } from './evidence.ts';
import { waitUntil } from './wait.ts';

/**
 * The first key of every gate's `pg_advisory_lock(int, int)`. Two-key advisory locks live apart
 * from single-key ones, so gates never collide with the engine's own advisory locks.
 */
export const GATE_NAMESPACE = 15015;

/** A backend's row in pg_stat_activity, with the pids blocking it. */
export interface BackendState {
  readonly pid: number;
  /** active, idle, idle in transaction, ... */
  readonly state: string | null;
  /** 'Lock' when it waits for a heavyweight lock. */
  readonly waitEventType: string | null;
  /** For locks: transactionid, tuple, relation, advisory, ... */
  readonly waitEvent: string | null;
  readonly blockedBy: readonly number[];
  readonly query: string | null;
}

/** Reads one backend's state on another connection (the pool). Undefined when the backend is gone. */
export async function backendState(db: TestDb, pid: number): Promise<BackendState | undefined> {
  const rows = await db.query<{
    state: string | null;
    wait_event_type: string | null;
    wait_event: string | null;
    blocked_by: number[];
    query: string | null;
  }>(
    `select state, wait_event_type, wait_event, pg_blocking_pids(pid) as blocked_by, query
       from pg_stat_activity where pid = $1`,
    [pid],
  );
  const row = rows[0];
  if (row === undefined) return undefined;
  return {
    pid,
    state: row.state,
    waitEventType: row.wait_event_type,
    waitEvent: row.wait_event,
    blockedBy: row.blocked_by,
    query: row.query,
  };
}

function describeState(state: BackendState | undefined): string {
  if (state === undefined) return 'its backend is gone';
  const wait = state.waitEventType === null ? 'not waiting' : `waiting on ${state.waitEventType}/${state.waitEvent}`;
  const blockers = state.blockedBy.length > 0 ? `, blocked by ${state.blockedBy.join(', ')}` : '';
  return `${state.state ?? 'unknown state'}, ${wait}${blockers}; last statement: ${(state.query ?? '').slice(0, 200)}`;
}

export interface BlockedOptions {
  /** The lock's wait_event: 'transactionid', 'tuple', 'relation', 'advisory', ... Default: any lock. */
  readonly on?: string;
  /** The session or backend pid that must be among the blockers (pg_blocking_pids). */
  readonly by?: Session | number;
  /** Default 5 s. */
  readonly timeoutMs?: number;
}

/**
 * Waits until backend `pid` is blocked on a heavyweight lock (wait_event_type = 'Lock'), and
 * returns its state; throws with its actual state after the timeout. Works for any backend: a
 * worker process's, found in pg_stat_activity, as well as a session's.
 */
export async function expectBlocked(db: TestDb, pid: number, options: BlockedOptions = {}, label = `backend ${pid}`): Promise<BackendState> {
  const byPid = typeof options.by === 'number' ? options.by : options.by?.pid;
  const holder = typeof options.by === 'object' ? `${options.by.label} (pid ${byPid})` : `pid ${byPid}`;
  const want = `${options.on === undefined ? 'a lock' : `a ${options.on} lock`}${byPid === undefined ? '' : ` held by ${holder}`}`;
  let last: BackendState | undefined;
  return waitUntil(
    async () => {
      last = await backendState(db, pid);
      if (last === undefined) throw new Error(`${label} has no backend: its connection is gone`);
      const blocked =
        last.waitEventType === 'Lock' &&
        (options.on === undefined || last.waitEvent === options.on) &&
        (byPid === undefined || last.blockedBy.includes(byPid));
      return blocked ? last : undefined;
    },
    () => `${label} is not blocked on ${want}: ${describeState(last)}`,
    { timeoutMs: options.timeoutMs ?? 5_000, intervalMs: 10 },
  );
}

/** A statement sent but not awaited yet. Await it for its rows. */
export class Pending<R extends pg.QueryResultRow = Record<string, unknown>> implements PromiseLike<R[]> {
  readonly sql: string;
  readonly #promise: Promise<R[]>;
  #settled = false;

  constructor(sql: string, promise: Promise<R[]>) {
    this.sql = sql;
    this.#promise = promise.finally(() => {
      this.#settled = true;
    });
    // Rejections surface where the test awaits; never as an unhandled rejection meanwhile.
    this.#promise.catch(() => {});
  }

  /** True once the statement has returned or failed. */
  get settled(): boolean {
    return this.#settled;
  }

  then<A = R[], B = never>(
    onFulfilled?: ((rows: R[]) => A | PromiseLike<A>) | null,
    onRejected?: ((reason: unknown) => B | PromiseLike<B>) | null,
  ): Promise<A | B> {
    return this.#promise.then(onFulfilled, onRejected);
  }
}

export class Session {
  readonly label: string;
  readonly pid: number;
  readonly client: pg.Client;
  readonly #db: TestDb;
  #last: string | undefined;
  #inFlight: Pending<pg.QueryResultRow> | undefined;

  constructor(db: TestDb, label: string, client: pg.Client, pid: number) {
    this.#db = db;
    this.label = label;
    this.client = client;
    this.pid = pid;
  }

  /** Runs one statement and returns its rows. */
  async query<R extends pg.QueryResultRow = Record<string, unknown>>(sql: string, params: unknown[] = []): Promise<R[]> {
    return this.start<R>(sql, params);
  }

  /** Runs one statement and returns its single row. */
  async one<R extends pg.QueryResultRow = Record<string, unknown>>(sql: string, params: unknown[] = []): Promise<R> {
    const rows = await this.query<R>(sql, params);
    if (rows.length !== 1) throw new Error(`${this.label}: expected one row, got ${rows.length}: ${sql}`);
    return rows[0] as R;
  }

  /**
   * Sends a statement without waiting for it, so the test can act while it runs or blocks.
   * Statements on one session run in order: a later `query` waits behind this one.
   */
  start<R extends pg.QueryResultRow = Record<string, unknown>>(sql: string, params: unknown[] = []): Pending<R> {
    this.#last = sql;
    const pending = new Pending<R>(
      sql,
      this.client.query<R>(sql, params).then(
        (result) => result.rows,
        (error: Error) => {
          error.message = `${this.label}: ${error.message}`;
          throw error;
        },
      ),
    );
    this.#inFlight = pending;
    return pending;
  }

  begin(mode = ''): Promise<unknown> {
    return this.query(`begin ${mode}`.trim());
  }

  commit(): Promise<unknown> {
    return this.query('commit');
  }

  rollback(): Promise<unknown> {
    return this.query('rollback');
  }

  /** This session's pg_stat_activity row, read on another connection. */
  state(): Promise<BackendState | undefined> {
    return backendState(this.#db, this.pid);
  }

  /**
   * Waits until this session is blocked on a heavyweight lock (wait_event_type = 'Lock'),
   * optionally a given kind (`on`: 'transactionid', 'tuple', 'advisory', ...) held by a given
   * session or pid (`by`). Throws, with the session's actual state, when it isn't by `timeoutMs`.
   */
  expectBlocked(options: BlockedOptions = {}): Promise<BackendState> {
    return expectBlocked(this.#db, this.pid, options, `${this.label} (pid ${this.pid})`);
  }

  /** True when this session is blocked on a lock right now. */
  async isBlocked(): Promise<boolean> {
    return (await this.state())?.waitEventType === 'Lock';
  }

  /** The last statement sent, and whether it's still running. */
  describe(): string {
    const running = this.#inFlight !== undefined && !this.#inFlight.settled;
    return `${this.label} (pid ${this.pid}): ${running ? 'running' : 'last ran'} ${(this.#last ?? 'nothing').slice(0, 200)}`;
  }
}

/**
 * An advisory-lock barrier. The test's holder session takes it exclusively; a participant waits at
 * `gate.sql` (a shared, transaction-scoped lock) until `open()`. Shared, so every waiter passes at
 * once; transaction-scoped, so a waiter holds nothing once its transaction ends. Any process can
 * participate: hand it `gate.sql`, or the two keys.
 */
export class Gate {
  readonly label: string;
  readonly id: number;
  readonly #holder: pg.Client;
  readonly #db: TestDb;
  #open = false;

  constructor(db: TestDb, label: string, id: number, holder: pg.Client) {
    this.#db = db;
    this.label = label;
    this.id = id;
    this.#holder = holder;
  }

  /** The advisory lock keys, for `pg_advisory_xact_lock_shared(key[0], key[1])` elsewhere. */
  get key(): readonly [number, number] {
    return [GATE_NAMESPACE, this.id];
  }

  /** Waits for the gate to open. Run it first in the transaction to hold back, or on its own. */
  get sql(): string {
    return `select pg_advisory_xact_lock_shared(${GATE_NAMESPACE}, ${this.id})`;
  }

  get isOpen(): boolean {
    return this.#open;
  }

  /** Pids of the backends waiting at this gate. */
  async waiters(): Promise<number[]> {
    const rows = await this.#db.query<{ pid: number }>(
      `select pid from pg_locks
        where locktype = 'advisory' and not granted and objsubid = 2
          and classid = $1::int::oid and objid = $2::int::oid
          and database = (select oid from pg_database where datname = current_database())
        order by pid`,
      [GATE_NAMESPACE, this.id],
    );
    return rows.map((row) => row.pid);
  }

  /** Waits until at least `count` backends wait at the gate, and returns their pids. */
  async waitForWaiters(count: number, options: { timeoutMs?: number } = {}): Promise<number[]> {
    let last: number[] = [];
    return waitUntil(
      async () => {
        last = await this.waiters();
        return last.length >= count ? last : undefined;
      },
      () => `gate ${this.label} has ${last.length} waiter(s) (${last.join(', ') || 'none'}), waiting for ${count}`,
      { timeoutMs: options.timeoutMs ?? 5_000, intervalMs: 10 },
    );
  }

  /** Lets every waiter through, and every later arrival until `close()`. */
  async open(): Promise<void> {
    if (this.#open) return;
    const { rows } = await this.#holder.query<{ ok: boolean }>('select pg_advisory_unlock($1, $2) as ok', [...this.key]);
    if (rows[0]?.ok !== true) throw new Error(`gate ${this.label}: the holder did not hold it`);
    this.#open = true;
  }

  /** Closes the gate again; waits for participants still inside a transaction past it. */
  async close(): Promise<void> {
    if (!this.#open) return;
    await this.#holder.query('select pg_advisory_lock($1, $2)', [...this.key]);
    this.#open = false;
  }
}

/** The `sessions` fixture: labelled sessions and gates on the test database. */
export class Sessions implements EvidenceSource {
  readonly #db: TestDb;
  readonly #sessions: Session[] = [];
  readonly #gates: Gate[] = [];

  constructor(db: TestDb) {
    this.#db = db;
  }

  /** A dedicated connection, named `label` in pg_stat_activity.application_name. */
  async open(label: string): Promise<Session> {
    const client = await this.#db.session();
    const { rows } = await client.query<{ pid: number }>(
      "select pg_backend_pid() as pid, set_config('application_name', $1, false)",
      [label],
    );
    const session = new Session(this.#db, label, client, (rows[0] as { pid: number }).pid);
    this.#sessions.push(session);
    return session;
  }

  /** Wraps a client the test already has (from db.session()), to drive and inspect it the same way. */
  async adopt(client: pg.Client, label: string): Promise<Session> {
    const { rows } = await client.query<{ pid: number }>('select pg_backend_pid() as pid');
    const session = new Session(this.#db, label, client, (rows[0] as { pid: number }).pid);
    this.#sessions.push(session);
    return session;
  }

  /** Opens a session, begins a transaction and runs `sql` in it, leaving the transaction open. */
  async holding(label: string, sql: string, params: unknown[] = []): Promise<Session> {
    const session = await this.open(label);
    await session.begin();
    await session.query(sql, params);
    return session;
  }

  /** A closed gate, held by its own connection. */
  async gate(label = `gate${this.#gates.length + 1}`): Promise<Gate> {
    const id = this.#gates.length + 1;
    const holder = await this.#db.session();
    await holder.query("select set_config('application_name', $1, false)", [`gate:${label}`]);
    await holder.query('select pg_advisory_lock($1, $2)', [GATE_NAMESPACE, id]);
    const gate = new Gate(this.#db, label, id, holder);
    this.#gates.push(gate);
    return gate;
  }

  get all(): readonly Session[] {
    return this.#sessions;
  }

  async [EVIDENCE](): Promise<string> {
    if (this.#sessions.length === 0 && this.#gates.length === 0) return '';
    const lines: string[] = [];
    for (const session of this.#sessions) {
      const state = await session.state().catch(() => undefined);
      lines.push(`session ${session.describe()}\n  now: ${describeState(state)}`);
    }
    for (const gate of this.#gates) {
      const waiters = await gate.waiters().catch(() => []);
      lines.push(`gate ${gate.label} (${gate.key.join(', ')}): ${gate.isOpen ? 'open' : 'closed'}, waiters: ${waiters.join(', ') || 'none'}`);
    }
    return lines.join('\n');
  }
}
