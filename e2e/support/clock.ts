// Virtual time. The engine reads the time only from ripresa.now(), which returns the session's
// ripresa.fake_now setting when it holds a timestamp (docs/design/core-contract.md, section 1), so
// a test moves time by setting it: per session with SET, for a process with
// PGOPTIONS='-c ripresa.fake_now=...' or a URL's `options`, and for every new session of the test
// database with ALTER DATABASE ... SET.
//
// A process sees the value its connection started with. To move a running process's time, it has
// to SET it itself (the SDK testing kits will), or reconnect.

import type pg from 'pg';

import type { TestDb } from '../fixtures/db.ts';
import { EVIDENCE, type EvidenceSource } from './evidence.ts';

export const FAKE_NOW = 'ripresa.fake_now';

/** A Date, or a timestamp string. The session helpers accept any PostgreSQL syntax; the rest want ISO 8601. */
export type Instant = Date | string;

/** pg.Client, a pool client, or anything with the `client` of one (a sessions-fixture Session). */
export type SqlSession = pg.ClientBase | { readonly client: pg.ClientBase };

function clientOf(session: SqlSession): pg.ClientBase {
  return 'client' in session ? session.client : session;
}

// Virtual instants are UTC ISO 8601 with milliseconds, like a JS Date's toISOString(), whatever
// the session's TimeZone and DateStyle; finer digits are truncated.
const ISO = `'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"'`;

/** An Instant as an ISO 8601 UTC string, without a database round trip. */
export function isoInstant(at: Instant): string {
  const date = typeof at === 'string' ? new Date(at) : at;
  if (Number.isNaN(date.getTime())) throw new Error(`not an ISO 8601 timestamp: ${String(at)}`);
  return date.toISOString();
}

/** Sets the session's fake clock and returns the value stored. */
export async function setFakeNow(session: SqlSession, at: Instant): Promise<string> {
  const { rows } = await clientOf(session).query<{ value: string }>(
    `select set_config($1, to_char($2::timestamptz at time zone 'UTC', ${ISO}), false) as value`,
    [FAKE_NOW, at instanceof Date ? at.toISOString() : at],
  );
  return (rows[0] as { value: string }).value;
}

/**
 * Moves the session's fake clock by `ms` (negative jumps back) and returns the new value. An
 * unset clock starts from the real time of the statement.
 */
export async function advanceFakeNow(session: SqlSession, ms: number): Promise<string> {
  const { rows } = await clientOf(session).query<{ value: string }>(
    `select set_config($1, to_char(
        (coalesce(nullif(current_setting($1, true), '')::timestamptz, statement_timestamp())
          + $2::float8 * interval '1 millisecond') at time zone 'UTC', ${ISO}), false) as value`,
    [FAKE_NOW, ms],
  );
  return (rows[0] as { value: string }).value;
}

/** Back to real time for this session. */
export async function clearFakeNow(session: SqlSession): Promise<void> {
  await clientOf(session).query(`select set_config($1, '', false)`, [FAKE_NOW]);
}

/** The session's fake clock, or null when it runs on real time. */
export async function readFakeNow(session: SqlSession): Promise<string | null> {
  const { rows } = await clientOf(session).query<{ value: string | null }>(
    `select nullif(current_setting($1, true), '') as value`,
    [FAKE_NOW],
  );
  return rows[0]?.value ?? null;
}

/** The startup option that sets the fake clock: `-c ripresa.fake_now=...`. */
export function fakeNowOption(at: Instant): string {
  return `-c ${FAKE_NOW}=${isoInstant(at)}`;
}

/** PGOPTIONS for a child process (libpq and node-postgres read it), keeping any options already there. */
export function fakeNowEnv(at: Instant, current: string | undefined = process.env.PGOPTIONS): { PGOPTIONS: string } {
  return { PGOPTIONS: [current, fakeNowOption(at)].filter((part) => part !== undefined && part !== '').join(' ') };
}

/** `url` with the fake clock in its `options` parameter, which libpq and node-postgres both honour. */
export function fakeNowUrl(url: string, at: Instant): string {
  const withOptions = new URL(url);
  const current = withOptions.searchParams.get('options');
  withOptions.searchParams.set('options', [current, fakeNowOption(at)].filter((part) => part !== null && part !== '').join(' '));
  return withOptions.toString();
}

function quoteIdent(name: string): string {
  return `"${name.replaceAll('"', '""')}"`;
}

/**
 * Sets (or with null, removes) the fake clock for every session of the test database opened from
 * now on: worker processes, and pool connections not opened yet. Open sessions keep their value.
 */
export async function setDatabaseFakeNow(db: TestDb, at: Instant | null): Promise<void> {
  const target = quoteIdent(db.name);
  await db.query(at === null ? `alter database ${target} reset ${FAKE_NOW}` : `alter database ${target} set ${FAKE_NOW} = '${isoInstant(at)}'`);
}

/**
 * The `clock` fixture: one virtual instant for the test, kept in step on every session attached
 * to it, handed to processes through `env()` or `url()`, and, after `followDatabase()`, set as
 * the database default for sessions opened later.
 */
export class VirtualClock implements EvidenceSource {
  readonly #db: TestDb;
  readonly #sessions = new Set<pg.ClientBase>();
  #now: string | undefined;
  #database = false;
  readonly #history: string[] = [];

  constructor(db: TestDb) {
    this.#db = db;
  }

  /** The current virtual instant (ISO 8601, UTC), or undefined before `set`. */
  get now(): string | undefined {
    return this.#now;
  }

  /** Sets the virtual instant everywhere the clock reaches. */
  async set(at: Instant): Promise<string> {
    this.#now = isoInstant(at);
    this.#history.push(`set ${this.#now}`);
    await this.#apply();
    return this.#now;
  }

  /** Moves the virtual instant by `ms` (negative jumps back). Call `set` first. */
  async advance(ms: number): Promise<string> {
    if (this.#now === undefined) throw new Error('the virtual clock is not set: call clock.set() first');
    this.#now = new Date(Date.parse(this.#now) + ms).toISOString();
    this.#history.push(`${ms >= 0 ? '+' : ''}${ms} ms → ${this.#now}`);
    await this.#apply();
    return this.#now;
  }

  /** Keeps `session` on the virtual instant from now on (and sets it now, if the clock is set). */
  async attach(session: SqlSession): Promise<void> {
    const client = clientOf(session);
    this.#sessions.add(client);
    if (this.#now !== undefined) await setFakeNow(client, this.#now);
  }

  /** Stops updating `session`; it keeps its last value. */
  detach(session: SqlSession): void {
    this.#sessions.delete(clientOf(session));
  }

  /** A new dedicated session of the test database, attached. */
  async session(): Promise<pg.Client> {
    const client = await this.#db.session();
    await this.attach(client);
    return client;
  }

  /** PGOPTIONS for a process started now, at the current virtual instant. */
  env(current: string | undefined = process.env.PGOPTIONS): { PGOPTIONS: string } {
    return fakeNowEnv(this.#required(), current);
  }

  /** The test database URL (or `url`) with the current virtual instant in its options. */
  url(url: string = this.#db.url): string {
    return fakeNowUrl(url, this.#required());
  }

  /** Also sets the database default on every change, for sessions opened later. */
  async followDatabase(): Promise<void> {
    this.#database = true;
    if (this.#now !== undefined) await setDatabaseFakeNow(this.#db, this.#now);
  }

  [EVIDENCE](): string {
    if (this.#history.length === 0) return '';
    return `virtual clock: ${this.#now ?? 'unset'} (${this.#sessions.size} attached session(s)${this.#database ? ', database default' : ''}); ${this.#history.slice(-8).join('; ')}`;
  }

  #required(): string {
    if (this.#now === undefined) throw new Error('the virtual clock is not set: call clock.set() first');
    return this.#now;
  }

  async #apply(): Promise<void> {
    const now = this.#now as string;
    await Promise.all([...this.#sessions].map((client) => setFakeNow(client, now)));
    if (this.#database) await setDatabaseFakeNow(this.#db, now);
  }
}
