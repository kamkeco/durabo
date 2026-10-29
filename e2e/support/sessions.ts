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

import { randomBytes } from 'node:crypto';

import type pg from 'pg';

import type { TestDb } from '../fixtures/db.ts';
import { backendPidOf, closeConnection, destroySocket, signalBackend } from './backends.ts';
import { EVIDENCE, type EvidenceSource } from './evidence.ts';
import { settlesWithin, waitUntil } from './wait.ts';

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

/**
 * Reads one backend's state on another connection (the pool). Undefined when the backend is gone,
 * or isn't the test database's: the server is shared, so a pid can belong to another worktree's
 * backend. `signal` cancels the read (waitUntil passes one to its probes).
 */
export async function backendState(db: TestDb, pid: number, signal?: AbortSignal): Promise<BackendState | undefined> {
  const rows = await db.query<{
    state: string | null;
    wait_event_type: string | null;
    wait_event: string | null;
    blocked_by: number[];
    query: string | null;
  }>(
    `select state, wait_event_type, wait_event, pg_blocking_pids(pid) as blocked_by, query
       from pg_stat_activity where pid = $1 and datname = current_database()`,
    [pid],
    { signal },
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

/**
 * An application_name for a process under test that no other run uses at the same time:
 * `claimer-4f2a9c`. Hand it to the process in its URL (`?application_name=`), then find its backend
 * with `waitForBackend`.
 */
export function uniqueApplicationName(label: string): string {
  return `${label}-${randomBytes(3).toString('hex')}`;
}

/**
 * Pids of the test database's backends named `applicationName`, oldest first. Only this database's:
 * every worktree shares the server, and runs the same scenarios under the same names.
 */
export async function backendsNamed(db: TestDb, applicationName: string, signal?: AbortSignal): Promise<number[]> {
  const rows = await db.query<{ pid: number }>(
    `select pid from pg_stat_activity
      where datname = current_database() and application_name = $1
      order by backend_start, pid`,
    [applicationName],
    { signal },
  );
  return rows.map((row) => row.pid);
}

/**
 * Waits until exactly one backend of the test database is named `applicationName` (a worker
 * process's, say), and returns its pid. Two at once is an error: give each process its own name.
 */
export async function waitForBackend(db: TestDb, applicationName: string, options: { timeoutMs?: number } = {}): Promise<number> {
  let seen: number[] = [];
  return waitUntil(
    async (signal) => {
      seen = await backendsNamed(db, applicationName, signal);
      if (seen.length > 1) throw new Error(`${seen.length} backends are named ${JSON.stringify(applicationName)}: pids ${seen.join(', ')}`);
      return seen[0];
    },
    () => `no backend of ${db.name} is named ${JSON.stringify(applicationName)}`,
    { timeoutMs: options.timeoutMs ?? 10_000, intervalMs: 10 },
  );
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
    async (signal) => {
      last = await backendState(db, pid, signal);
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

export interface GateOptions {
  /**
   * Give up after this many milliseconds, counted from the call: the wait for an earlier open() or
   * close() counts too, and so do close()'s diagnostics; for Sessions.gate(), connecting, reserving
   * a key and naming the holder all count. Default 10 s.
   */
  readonly timeoutMs?: number;
}

const GATE_TIMEOUT_MS = 10_000;
/**
 * How long past its deadline open() or close() waits for the holder to answer, before it calls the
 * outcome unknown (a holder in a blackhole): the server's own lock timeout answers well within it.
 */
const ANSWER_MARGIN_MS = 500;
/** How long replacing a holder that gave no answer may take before the gate counts as broken. */
const REPLACE_TIMEOUT_MS = 10_000;
/**
 * The first key of each gate's reservation: a lock its holder keeps for the gate's whole life, open
 * or closed, so that no other gate (of another Sessions, or another process) takes its key.
 */
const GATE_RESERVATION = 15017;

/**
 * What the asking backend holds of gate $3: its reservation, and the gate itself (closed). The holder
 * is asked itself, so an answer also says that its backend is alive.
 */
const HOLDS_SQL = `select coalesce(bool_or(classid = $1::int::oid), false) as reserved,
                          coalesce(bool_or(classid = $2::int::oid), false) as closed
                     from pg_locks
                    where locktype = 'advisory' and pid = pg_backend_pid() and granted and mode = 'ExclusiveLock'
                      and objsubid = 2 and objid = $3::int::oid
                      and database = (select oid from pg_database where datname = current_database())`;

/** True when `error` says a connection is gone or unusable, rather than that its statement failed. */
function connectionGone(error: unknown): boolean {
  const code = (error as { code?: unknown } | undefined)?.code;
  // No SQLSTATE (pg's own "not queryable" or "Connection terminated"), a socket's errno code, a
  // connection exception (08), or an operator intervention (57P: terminated, shut down, dropped).
  return typeof code !== 'string' || code.startsWith('E') || code.startsWith('08') || code.startsWith('57P');
}

function messageOf(error: unknown): string {
  return (error as Error | undefined)?.message || String(error);
}

/** The backends past gate ($1, $2) and still inside the transaction that passed it. */
const INSIDE_SQL = `select pid from pg_locks
                     where locktype = 'advisory' and granted and mode = 'ShareLock' and objsubid = 2
                       and classid = $1::int::oid and objid = $2::int::oid
                       and database = (select oid from pg_database where datname = current_database())
                     order by pid`;

/**
 * Cuts off a gate holder whose statement's outcome is unknown (it missed its deadline): its socket
 * at once, and its backend, terminated in the background, so that no lock it took, or may still
 * take, outlives the call that gave up on it.
 */
function abandonHolder(db: TestDb, holder: pg.Client): void {
  const pid = backendPidOf(holder);
  destroySocket(holder);
  if (pid !== undefined) void signalBackend(db.directUrl, pid, 'terminate').catch(() => false);
}

/** A new connection for a gate's holder, by `deadline`; one that connects later is abandoned. */
async function connectHolder(db: TestDb, deadline: number, timeout: string): Promise<pg.Client> {
  const connecting = db.session();
  if (await settlesWithin(connecting, deadline - Date.now())) return connecting;
  void connecting.then(
    (late) => abandonHolder(db, late),
    () => {},
  );
  throw new Error(timeout);
}

/**
 * Runs one statement of a gate holder's setup, by `deadline`. A holder with no answer by then is
 * abandoned, since whether the statement took a lock is unknown, and this rejects with `timeout`.
 */
async function setUpHolder<R extends pg.QueryResultRow>(
  db: TestDb,
  holder: pg.Client,
  sql: string,
  params: unknown[],
  deadline: number,
  timeout: string,
): Promise<R[]> {
  const answer = holder.query<R>(sql, params);
  if (!(await settlesWithin(answer, deadline - Date.now()))) {
    abandonHolder(db, holder);
    throw new Error(timeout);
  }
  return (await answer).rows;
}

/** The last gate id handed out per database, shared by every Sessions of this process. */
const lastGateIds = new Map<string, number>();

function nextGateId(db: TestDb): number {
  const id = (lastGateIds.get(db.name) ?? 0) + 1;
  lastGateIds.set(db.name, id);
  return id;
}

/**
 * An advisory-lock barrier. The test's holder session takes it exclusively; a participant waits at
 * `gate.sql` (a shared, transaction-scoped lock) until `open()`. Shared, so every waiter passes at
 * once; transaction-scoped, so a waiter holds nothing once its transaction ends. Any process can
 * participate: hand it `gate.sql`, or the two keys.
 *
 * `open()` and `close()` are safe to repeat and to call at the same time: they run one at a time,
 * in call order, and opening an open gate (or closing a closed one) changes nothing. Each gives up
 * after its `timeoutMs` (default 10 s) counted from the call, and one that gives up while it waits
 * for an earlier call never runs. A holder that doesn't answer at all (its connection is in a
 * blackhole) leaves the outcome unknown: the call fails, and before the next one runs the holder is
 * replaced. The old holder's backend is terminated, which gives its locks up, so the gate is open
 * then, and isOpen says so.
 *
 * A holder whose connection ends or fails by itself (its backend was terminated, say) took its locks
 * with it, so the gate has been open since, and isOpen says so at once. The next call fails saying
 * so, even one with nothing to change (opening an open gate, closing a closed one), and the holder
 * is replaced the same way. A call with nothing to change still asks the holder what it holds, so
 * a holder that died unnoticed (behind a blackhole) gives no answer, and fails it too.
 */
export class Gate {
  readonly label: string;
  readonly id: number;
  #holder: pg.Client;
  readonly #db: TestDb;
  #open = false;
  #queue: Promise<unknown> = Promise.resolve();
  /** Settles once a holder that gave no answer has been replaced. Never rejects. */
  #replacing: Promise<void> = Promise.resolve();
  /** Why the gate is broken, when a holder couldn't be replaced: every later call fails with it. */
  #broken: Error | undefined;
  /** Why the holder is lost, once its connection ended or failed by itself: its locks are gone. */
  #lost: string | undefined;
  /** Holders this gate cut off itself: their connections ending is no loss. */
  readonly #retired = new WeakSet<pg.Client>();

  constructor(db: TestDb, label: string, id: number, holder: pg.Client) {
    this.#db = db;
    this.label = label;
    this.id = id;
    this.#holder = holder;
    this.#watch(holder);
  }

  /** The advisory lock keys, for `pg_advisory_xact_lock_shared(key[0], key[1])` elsewhere. */
  get key(): readonly [number, number] {
    return [GATE_NAMESPACE, this.id];
  }

  /** Waits for the gate to open. Run it first in the transaction to hold back, or on its own. */
  get sql(): string {
    return `select pg_advisory_xact_lock_shared(${GATE_NAMESPACE}, ${this.id})`;
  }

  /** True when the gate is open: opened, or left open by a holder that was lost (its locks went with it). */
  get isOpen(): boolean {
    return this.#open || this.#lost !== undefined;
  }

  /** Pids of the backends waiting at this gate. `signal` cancels the read. */
  async waiters(signal?: AbortSignal): Promise<number[]> {
    const rows = await this.#db.query<{ pid: number }>(
      `select pid from pg_locks
        where locktype = 'advisory' and not granted and objsubid = 2
          and classid = $1::int::oid and objid = $2::int::oid
          and database = (select oid from pg_database where datname = current_database())
        order by pid`,
      [GATE_NAMESPACE, this.id],
      { signal },
    );
    return rows.map((row) => row.pid);
  }

  /** Pids of the backends past the gate and still inside the transaction that passed it. `signal` cancels the read. */
  async inside(signal?: AbortSignal): Promise<number[]> {
    const rows = await this.#db.query<{ pid: number }>(INSIDE_SQL, [GATE_NAMESPACE, this.id], { signal });
    return rows.map((row) => row.pid);
  }

  /** Waits until at least `count` backends wait at the gate, and returns their pids. */
  async waitForWaiters(count: number, options: { timeoutMs?: number } = {}): Promise<number[]> {
    let last: number[] = [];
    return waitUntil(
      async (signal) => {
        last = await this.waiters(signal);
        return last.length >= count ? last : undefined;
      },
      () => `gate ${this.label} has ${last.length} waiter(s) (${last.join(', ') || 'none'}), waiting for ${count}`,
      { timeoutMs: options.timeoutMs ?? 5_000, intervalMs: 10 },
    );
  }

  /** Lets every waiter through, and every later arrival until `close()`. Changes nothing when open. */
  open(options: GateOptions = {}): Promise<void> {
    return this.#inTurn('opening', options, async (deadline) => {
      if (this.#open) return this.#check(deadline, 'opening');
      const { rows } = await this.#ask((holder) => holder.query<{ ok: boolean }>('select pg_advisory_unlock($1, $2) as ok', [...this.key]), deadline, 'opening');
      if (rows[0]?.ok !== true) throw new Error(`gate ${this.label}: the holder did not hold it`);
      this.#open = true;
    });
  }

  /**
   * Closes the gate again, so later arrivals wait. Waits for participants still inside a
   * transaction past it, for up to `timeoutMs`; then throws, naming them, and the gate stays open.
   * Changes nothing when closed.
   */
  close(options: GateOptions = {}): Promise<void> {
    const timeoutMs = options.timeoutMs ?? GATE_TIMEOUT_MS;
    return this.#inTurn('closing', options, async (deadline) => {
      if (!this.#open) return this.#check(deadline, 'closing');
      const ms = Math.max(1, Math.ceil(deadline - Date.now()));
      try {
        // One implicit transaction: SET LOCAL bounds this wait only, and on a lock timeout the lock
        // isn't taken, so the gate is still open and nothing is left behind.
        await this.#ask((holder) => holder.query(`set local lock_timeout = ${ms}; select pg_advisory_lock(${GATE_NAMESPACE}, ${this.id})`), deadline, 'closing');
      } catch (error) {
        if ((error as { code?: string }).code !== '55P03') throw error;
        // Who is still inside, asked of the holder, which just answered: no wait for a pool
        // connection keeps the call past its deadline (and the answer margin, at most).
        const inside = await this.#ask((holder) => holder.query<{ pid: number }>(INSIDE_SQL, [...this.key]), deadline, 'closing').then(
          ({ rows }) => (rows.length === 0 ? 'none left' : `pid ${rows.map((row) => row.pid).join(', ')}`),
          (failure: unknown) => `unknown (${messageOf(failure)})`,
        );
        throw new Error(`gate ${this.label} did not close within ${timeoutMs} ms: participants still inside a transaction past it: ${inside}`);
      }
      this.#open = false;
    });
  }

  /**
   * Runs open() and close() one at a time, in call order, so each sees the state the last one left
   * (and a holder replaced, if it gave no answer). A call still waiting for its turn at its deadline
   * gives up, and never runs.
   */
  #inTurn(what: string, options: GateOptions, step: (deadline: number) => Promise<void>): Promise<void> {
    const timeoutMs = options.timeoutMs ?? GATE_TIMEOUT_MS;
    const deadline = Date.now() + timeoutMs;
    let started = false;
    let gaveUp = false;
    const turn = this.#queue.then(async () => {
      await this.#replacing;
      if (gaveUp) return;
      started = true;
      if (this.#broken !== undefined) throw this.#broken;
      // Lost since the last call: whatever this one is for, the barrier wasn't what the test thought.
      if (this.#lost !== undefined) throw this.#loseHolder(this.#lost);
      await step(deadline);
    });
    this.#queue = turn.catch(() => {});
    let timer: NodeJS.Timeout | undefined;
    const inLine = new Promise<never>((_, reject) => {
      timer = setTimeout(() => {
        if (started) return;
        gaveUp = true;
        reject(new Error(`${what} gate ${this.label} did not get its turn within ${timeoutMs} ms: an earlier open() or close() was still running`));
      }, timeoutMs);
    });
    return Promise.race([turn, inLine]).finally(() => clearTimeout(timer));
  }

  /**
   * Runs `query` on the holder and waits for the answer until `deadline`, and ANSWER_MARGIN_MS more.
   * No answer by then and the outcome is unknown: the call fails, and the holder is replaced before
   * the next one runs, so that its statement can't take or give the lock later, behind isOpen's back.
   * An answer saying that the connection is gone means the holder is lost (#loseHolder).
   */
  async #ask<T>(query: (holder: pg.Client) => Promise<T>, deadline: number, what: string): Promise<T> {
    const old = this.#holder;
    const answer = query(old);
    const waitMs = Math.max(0, deadline - Date.now()) + ANSWER_MARGIN_MS;
    if (!(await settlesWithin(answer, waitMs))) {
      this.#replacing = this.#replace(old);
      throw new Error(
        `gate ${this.label}: no answer from its holder within ${waitMs} ms while ${what} it, so whether that happened is unknown; ` +
          'the holder is being replaced, which leaves the gate open',
      );
    }
    try {
      return await answer;
    } catch (error) {
      if (this.#lost === undefined && !connectionGone(error)) throw error;
      throw this.#loseHolder(this.#lost ?? messageOf(error));
    }
  }

  /** For a call with nothing to change: asks the holder whether it's alive and holds what isOpen says. */
  async #check(deadline: number, what: string): Promise<void> {
    const { rows } = await this.#ask(
      (holder) => holder.query<{ reserved: boolean; closed: boolean }>(HOLDS_SQL, [GATE_RESERVATION, GATE_NAMESPACE, this.id]),
      deadline,
      what,
    );
    const held = rows[0];
    if (held?.reserved === true && held.closed === !this.#open) return;
    const holds = `${held?.reserved === true ? 'its reservation' : 'no reservation'} and ${held?.closed === true ? 'the gate closed' : 'not the gate'}`;
    this.#broken = new Error(`gate ${this.label} is broken: its holder holds ${holds}, though the gate is ${this.#open ? 'open' : 'closed'}`);
    throw this.#broken;
  }

  /** A holder whose connection ends or fails by itself is lost, and so are its locks. */
  #watch(holder: pg.Client): void {
    const lost = (why: string): void => {
      if (holder === this.#holder && !this.#retired.has(holder)) this.#lost ??= why;
    };
    holder.on('error', (error: Error) => lost(messageOf(error)));
    holder.on('end', () => lost('its connection ended'));
  }

  /**
   * The holder's connection ended or failed, and its backend's locks went with it (or will, once it
   * notices). Replaces it, as one that gave no answer, and returns what the call that found out fails with.
   */
  #loseHolder(why: string): Error {
    const pid = backendPidOf(this.#holder);
    this.#replacing = this.#replace(this.#holder);
    return new Error(
      `gate ${this.label} lost its holder${pid === undefined ? '' : ` (pid ${pid})`}: ${why}. Its locks went with it, so the gate ` +
        'has been open since, whatever was asked of it; it is getting a new holder, and stays open',
    );
  }

  /** Cuts a holder that gave no answer, or was lost, off on both sides, and takes the gate's reservation on a new one. */
  async #replace(old: pg.Client): Promise<void> {
    this.#retired.add(old);
    // One deadline for all of it: ending the old holder, connecting a new one, reserving, naming.
    const deadline = Date.now() + REPLACE_TIMEOUT_MS;
    const late = (step: string): string => `${step} did not finish within ${REPLACE_TIMEOUT_MS} ms`;
    try {
      const pid = backendPidOf(old);
      destroySocket(old);
      if (pid !== undefined) {
        // Its statement may still be on its way: ending the backend gives up whatever it holds or takes.
        await signalBackend(this.#db.directUrl, pid, 'terminate').catch(() => false);
        await waitUntil(
          async (signal) =>
            (await this.#db.query('select 1 from pg_stat_activity where pid = $1 and datname = current_database()', [pid], { signal })).length === 0
              ? true
              : undefined,
          `the old holder of gate ${this.label} (pid ${pid}) should end`,
          { timeoutMs: Math.max(1, deadline - Date.now()) },
        );
      }
      // Its locks are gone: the gate is open.
      this.#open = true;
      this.#lost = undefined;
      const holder = await connectHolder(this.#db, deadline, late(`connecting a new holder for gate ${this.label}`));
      try {
        const rows = await setUpHolder<{ ok: boolean }>(
          this.#db,
          holder,
          'select pg_try_advisory_lock($1, $2) as ok',
          [GATE_RESERVATION, this.id],
          deadline,
          late(`reserving gate ${this.label} again`),
        );
        if (rows[0]?.ok !== true) throw new Error('its key is reserved by someone else now');
        await setUpHolder(this.#db, holder, "select set_config('application_name', $1, false)", [`gate:${this.label}`], deadline, late(`naming the new holder of gate ${this.label}`));
      } catch (error) {
        await closeConnection(holder);
        throw error;
      }
      this.#holder = holder;
      this.#watch(holder);
    } catch (error) {
      this.#broken = new Error(`gate ${this.label} is broken: its holder gave no answer or was lost, and replacing it failed: ${messageOf(error)}`);
    }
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

  /**
   * A closed gate, held by its own connection. Its id comes from a counter that every Sessions of
   * this process shares per database, taken before anything is awaited, so gates made at the same
   * time (`Promise.all`) get distinct keys; and the holder reserves its key on the server for the
   * gate's whole life, open or closed, so a key that another gate (of any Sessions or process) has,
   * or that anyone else holds, is skipped rather than shared or waited for. Gives up after
   * `timeoutMs` (default 10 s).
   */
  async gate(label?: string, options: GateOptions = {}): Promise<Gate> {
    let id = nextGateId(this.#db);
    const timeoutMs = options.timeoutMs ?? GATE_TIMEOUT_MS;
    // One deadline for all of it: connecting the holder, reserving a key, naming the holder. A step
    // that misses it abandons the holder (setUpHolder), since what it took is unknown.
    const deadline = Date.now() + timeoutMs;
    const what = `making gate ${label ?? `gate${id}`}`;
    const late = (step: string): string => `${what} did not finish within ${timeoutMs} ms (${step})`;
    const holder = await connectHolder(this.#db, deadline, late('connecting its holder'));
    try {
      // The reservation, then the gate itself, closed; a key reserved or held elsewhere is skipped.
      const take = async (key: number): Promise<boolean> => {
        const rows = await setUpHolder<{ ok: boolean }>(
          this.#db,
          holder,
          `select case when not pg_try_advisory_lock($1, $3) then false
                       when pg_try_advisory_lock($2, $3) then true
                       else not pg_advisory_unlock($1, $3) end as ok`,
          [GATE_RESERVATION, GATE_NAMESPACE, key],
          deadline,
          late(`taking key ${key}`),
        );
        return rows[0]?.ok === true;
      };
      for (let tries = 1; !(await take(id)); tries += 1) {
        if (tries >= 100) throw new Error(`${what}: the next 100 gate keys are all held by someone else`);
        id = nextGateId(this.#db);
      }
      const name = label ?? `gate${id}`;
      await setUpHolder(this.#db, holder, "select set_config('application_name', $1, false)", [`gate:${name}`], deadline, late('naming its holder'));
      const gate = new Gate(this.#db, name, id, holder);
      this.#gates.push(gate);
      return gate;
    } catch (error) {
      // A lock taken late on it goes with the connection (an abandoned holder's is cut off already).
      await closeConnection(holder);
      throw error;
    }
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
