// A fresh database per test, cloned from a template that has the engine installed.
//
// The template is keyed by a hash of every file in sql/ripresa, so each branch and each edit gets
// its own, and parallel runs from different worktrees never share one by accident. Cloning a
// template takes tens of milliseconds, so every test can afford a clean database.
//
// RIPRESA_E2E_KEEP_DB=1 keeps each test's database after the test, for inspection; the stale
// cleanup drops it after STALE_AFTER_MS.
//
// RIPRESA_TEST_POOLER_URL, when set, points `db.url` (the URL handed to workers and other
// processes under test) at the test database through a connection pooler such as PgBouncer.
// Everything else connects directly: administration (template build and its locks, CREATE and
// DROP DATABASE) through RIPRESA_TEST_ADMIN_URL, and the test's own connections (db.query,
// db.one, db.session() and the fixtures built on them) through `db.directUrl`, so session
// semantics such as advisory locks keep working.

import { createHash, randomBytes } from 'node:crypto';
import { existsSync, readdirSync, readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

import type { FixtureDefinitions, TestFixtures } from 'e2e';
import pg from 'pg';

import { backendPidOf, closeConnection, signalBackend } from '../support/backends.ts';
import { settlesWithin } from '../support/wait.ts';

export const REPO_ROOT = join(dirname(fileURLToPath(import.meta.url)), '..', '..');
export const SQL_DIR = join(REPO_ROOT, 'sql', 'ripresa');
export const ADMIN_URL =
  process.env.RIPRESA_TEST_ADMIN_URL ?? 'postgresql://ripresa:ripresa@127.0.0.1:55440/postgres';
/** A pooler in front of the server, for the processes under test; undefined when they connect directly. */
export const POOLER_URL = process.env.RIPRESA_TEST_POOLER_URL || undefined;

const KEEP = process.env.RIPRESA_E2E_KEEP_DB === '1';
/** A test database or template unused for this long is stale, and the cleanup drops it. */
export const STALE_AFTER_MS = 6 * 60 * 60 * 1000;
const CONNECT_TIMEOUT_MS = 10_000;
/** How long teardown waits for the test's connections to close before it goes on without them. */
const TEARDOWN_GRACE_MS = 2_000;
/** The client-side deadline of the connection that cancels an aborted statement. */
const CANCEL_TIMEOUT_MS = 2_000;
/** How long an aborted statement gets to end after its cancel, before its connection is dropped. */
const CANCEL_GRACE_MS = 500;
/** How often a process marks the template it uses as used (in its database comment). */
const TOUCH_EVERY_MS = 60 * 60 * 1000;

export interface EngineSql {
  readonly files: readonly { readonly name: string; readonly text: string }[];
  readonly hash: string;
}

/** The engine's install script: every file in sql/ripresa, in lexical order. */
export function engineSql(): EngineSql {
  const names = existsSync(SQL_DIR)
    ? readdirSync(SQL_DIR)
        .filter((name) => name.endsWith('.sql'))
        .sort()
    : [];
  const files = names.map((name) => ({ name, text: readFileSync(join(SQL_DIR, name), 'utf8') }));
  const digest = createHash('sha256');
  for (const file of files) digest.update(`${file.name}\0${file.text}\0`);
  return { files, hash: digest.digest('hex').slice(0, 16) };
}

/** A direct URL for `database`, from RIPRESA_TEST_ADMIN_URL. */
export function urlFor(database: string): string {
  const url = new URL(ADMIN_URL);
  url.pathname = `/${database}`;
  return url.toString();
}

/**
 * The URL processes under test use for `database`: through RIPRESA_TEST_POOLER_URL when it's set
 * (the pooler must route any database name to the server, as PgBouncer's `* = host=...` does),
 * else the direct one.
 */
export function workerUrlFor(database: string): string {
  if (POOLER_URL === undefined) return urlFor(database);
  const url = new URL(POOLER_URL);
  url.pathname = `/${database}`;
  return url.toString();
}

function quoteIdent(name: string): string {
  return `"${name.replaceAll('"', '""')}"`;
}

/** `url` with its password hidden, for messages. */
export function redactUrl(url: string): string {
  try {
    const parsed = new URL(url);
    if (parsed.password !== '') parsed.password = '***';
    return parsed.toString();
  } catch {
    return '(an unparseable URL)';
  }
}

function reasonOf(error: unknown): string {
  const err = error as Error & { code?: string; errors?: Error[] };
  if (err.message) return err.message;
  // A dual-stack connect failure is an AggregateError with an empty message.
  if (Array.isArray(err.errors) && err.errors.length > 0) return err.errors.map((e) => e.message).join('; ');
  return err.code ?? String(error);
}

// Once the server has been found unreachable, every later test of this process fails at once with
// the same message instead of waiting for its own connect timeout. Only for failures that won't go
// away by themselves: a full server ("too many clients") is worth another try.
let unreachable: Error | undefined;

function isPermanent(error: unknown): boolean {
  const err = error as Error & { code?: string; errors?: { code?: string }[] };
  const code = err.code ?? err.errors?.[0]?.code ?? '';
  return /^E[A-Z]+$/.test(code) || /timeout/i.test(err.message ?? '') || ['28P01', '28000', '3D000'].includes(code);
}

async function connectAdmin(applicationName = 'ripresa-e2e'): Promise<pg.Client> {
  if (unreachable !== undefined) throw unreachable;
  const admin = new pg.Client({
    connectionString: ADMIN_URL,
    connectionTimeoutMillis: CONNECT_TIMEOUT_MS,
    application_name: applicationName,
  });
  admin.on('error', () => {});
  try {
    await admin.connect();
    return admin;
  } catch (error) {
    const hint =
      process.env.RIPRESA_TEST_ADMIN_URL === undefined
        ? 'scripts/e2e.sh starts it with scripts/dev-postgres.sh, which needs Docker running; ' +
          'or point RIPRESA_TEST_ADMIN_URL at another PostgreSQL 16+ server'
        : 'check RIPRESA_TEST_ADMIN_URL';
    const failure = new Error(`cannot reach the test PostgreSQL at ${redactUrl(ADMIN_URL)}: ${reasonOf(error)}. ${hint}.`);
    if (isPermanent(error)) unreachable = failure;
    throw failure;
  }
}

async function withAdmin<T>(fn: (admin: pg.Client) => Promise<T>): Promise<T> {
  const admin = await connectAdmin();
  try {
    return await fn(admin);
  } finally {
    await admin.end();
  }
}

/**
 * Connects to the server (and to the pooler, when there is one) and returns the server's version:
 * fails fast, with a clear message, when it can't.
 */
export async function checkServer(): Promise<{ version: string; url: string; pooler?: string }> {
  const server = await withAdmin(async (admin) => {
    const { rows } = await admin.query<{ version: string }>("select current_setting('server_version') as version");
    return { version: rows[0]?.version ?? 'unknown', url: redactUrl(ADMIN_URL) };
  });
  if (POOLER_URL === undefined) return server;
  const client = new pg.Client({ connectionString: POOLER_URL, connectionTimeoutMillis: CONNECT_TIMEOUT_MS });
  client.on('error', () => {});
  try {
    await client.connect();
    await client.query('select 1');
  } catch (error) {
    throw new Error(`cannot reach the pooler at ${redactUrl(POOLER_URL)}: ${reasonOf(error)}. Check RIPRESA_TEST_POOLER_URL.`);
  } finally {
    await client.end().catch(() => {});
  }
  return { ...server, pooler: redactUrl(POOLER_URL) };
}

/** Installs the engine into `database`, one file at a time, in one transaction. */
export async function installEngine(url: string, sql: EngineSql = engineSql()): Promise<void> {
  const client = new pg.Client({ connectionString: url });
  client.on('error', () => {});
  await client.connect();
  try {
    await client.query('begin');
    for (const file of sql.files) {
      try {
        await client.query(file.text);
      } catch (error) {
        const err = error as Error & { position?: string };
        const at = err.position ? ` at character ${err.position}` : '';
        throw new Error(`sql/ripresa/${file.name}${at}: ${err.message}`);
      }
    }
    await client.query('commit');
  } catch (error) {
    await client.query('rollback').catch(() => {});
    throw error;
  } finally {
    await client.end();
  }
}

// --- Leases ------------------------------------------------------------------------------------
//
// A database in use carries a lease: a shared, session-level advisory lock on the admin database,
// keyed by the database's name, held on this process's lease connection for as long as it uses
// the database. A test database is leased before it's created and until it's dropped (or kept);
// the template it's cloned from is leased from ensureTemplate's check through the clone, until the
// clone is dropped. The cleanup drops a database only when it can take that lock exclusively, so
// what counts is whether the run that owns it is alive, not whether anyone is connected right now:
// an idle test, or one whose sessions a fault cut, keeps its database. A run that dies loses its
// connection, and its leases with it. Leases are two-key locks (LEASE_NAMESPACE, hashtext(name)),
// apart from the single-key locks that guard a template's build, which harnesses from before
// leases take exclusively: they never wait for a lease.

const LEASE_NAMESPACE = 15016;

interface Lease {
  count: number;
  readonly taken: Promise<void>;
}

const leases = new Map<string, Lease>();
let leaseClient: Promise<pg.Client> | undefined;

function leaseConnection(): Promise<pg.Client> {
  if (leaseClient !== undefined) return leaseClient;
  const connecting: Promise<pg.Client> = connectAdmin('ripresa-e2e:leases').then((client) => {
    client.on('end', () => {
      if (leaseClient !== connecting) return; // closed on purpose
      leaseClient = undefined;
      if (leases.size > 0) void retakeLeases();
    });
    return client;
  });
  leaseClient = connecting;
  connecting.catch(() => {
    if (leaseClient === connecting) leaseClient = undefined;
  });
  return connecting;
}

/** After the lease connection was lost: takes the leases back on a new one, waiting for nobody. */
async function retakeLeases(): Promise<void> {
  const lost: string[] = [];
  try {
    const client = await leaseConnection();
    for (const name of leases.keys()) {
      const { rows } = await client.query<{ ok: boolean }>('select pg_try_advisory_lock_shared($1::int, hashtext($2)) as ok', [LEASE_NAMESPACE, name]);
      if (rows[0]?.ok !== true) lost.push(name);
    }
  } catch {
    lost.push(...leases.keys());
  }
  if (lost.length > 0) console.warn(`e2e: lost the lease on ${lost.join(', ')}; the stale cleanup may drop them once they are old enough`);
}

/**
 * Leases database `name` for this process (see above) and returns the release. Leases of one name
 * nest: the lock is taken once, and given back with the last release.
 */
export async function leaseDatabase(name: string): Promise<() => Promise<void>> {
  let lease = leases.get(name);
  if (lease === undefined) {
    const taken = leaseConnection().then(async (client) => {
      await client.query('select pg_advisory_lock_shared($1::int, hashtext($2))', [LEASE_NAMESPACE, name]);
    });
    lease = { count: 0, taken };
    leases.set(name, lease);
  }
  lease.count += 1;
  try {
    await lease.taken;
  } catch (error) {
    await giveBackLease(name);
    throw error;
  }
  let released = false;
  return async () => {
    if (released) return;
    released = true;
    await giveBackLease(name);
  };
}

function giveBackLease(name: string): Promise<void> {
  const lease = leases.get(name);
  if (lease === undefined) return Promise.resolve();
  lease.count -= 1;
  if (lease.count > 0) return Promise.resolve();
  leases.delete(name);
  const connection = leaseClient;
  if (connection === undefined) return Promise.resolve();
  if (leases.size === 0) {
    // Nothing left to hold: closing the connection gives everything back.
    leaseClient = undefined;
    return connection.then((client) => client.end()).catch(() => {});
  }
  return lease.taken
    .then(() => connection)
    .then((client) => client.query('select pg_advisory_unlock_shared($1::int, hashtext($2))', [LEASE_NAMESPACE, name]))
    .then(
      () => {},
      () => {},
    );
}

/** True when no run holds a lease on `name`; the caller then holds it exclusively, until `unholdLease`. */
async function holdIfUnleased(admin: pg.Client, name: string): Promise<boolean> {
  const { rows } = await admin.query<{ ok: boolean }>('select pg_try_advisory_lock($1::int, hashtext($2)) as ok', [LEASE_NAMESPACE, name]);
  return rows[0]?.ok === true;
}

async function unholdLease(admin: pg.Client, name: string): Promise<void> {
  await admin.query('select pg_advisory_unlock($1::int, hashtext($2))', [LEASE_NAMESPACE, name]).catch(() => {});
}

// --- Stale databases ---------------------------------------------------------------------------
//
// Every worktree shares one server, so a crashed run's test databases and the templates of old
// engine sources would pile up. A test database (t_<epoch ms>_<hex>) is stale once it is older
// than STALE_AFTER_MS and no live run holds its lease (above); one somebody is connected to stays
// too. A template is stale once no live run holds its lease and none has used it for
// STALE_AFTER_MS; runs mark use in the template's database comment.

const TEST_DB = /^t_(\d{13})_[0-9a-f]+$/;
const TEMPLATE_DB = /^ripresa_tpl_[0-9a-f]+$/;
const CLEANUP_LOCK = 'ripresa-e2e-cleanup';

export function templateName(sql: EngineSql = engineSql()): string {
  return `ripresa_tpl_${sql.hash}`;
}

function lastUsed(note: string | null): number | undefined {
  const stamp = /last used (\S+)$/.exec(note ?? '')?.[1];
  const at = stamp === undefined ? Number.NaN : Date.parse(stamp);
  return Number.isNaN(at) ? undefined : at;
}

async function touchTemplate(admin: pg.Client, name: string, at = new Date()): Promise<void> {
  await admin.query(`comment on database ${quoteIdent(name)} is 'ripresa e2e template; last used ${at.toISOString()}'`);
}

async function dropTemplate(admin: pg.Client, name: string, olderThanMs: number): Promise<boolean> {
  // The lock ensureTemplate holds while it checks, marks and leases a template: holding it, no run
  // can lease the template between the lease check below and the drop.
  const lock = await admin.query<{ ok: boolean }>('select pg_try_advisory_lock(hashtext($1)) as ok', [name]);
  if (lock.rows[0]?.ok !== true) return false;
  try {
    // A live run cloning from it, or holding clones of it, holds its lease: however old its mark.
    if (!(await holdIfUnleased(admin, name))) return false;
    try {
      const { rows } = await admin.query<{ note: string | null }>(
        "select shobj_description(oid, 'pg_database') as note from pg_database where datname = $1",
        [name],
      );
      const used = rows.length === 0 ? undefined : lastUsed(rows[0]?.note ?? null);
      if (used === undefined || Date.now() - used <= olderThanMs) return false;
      await admin.query(`alter database ${quoteIdent(name)} with is_template false`);
      try {
        await admin.query(`drop database ${quoteIdent(name)}`);
        return true;
      } catch {
        await admin.query(`alter database ${quoteIdent(name)} with is_template true`).catch(() => {});
        return false;
      }
    } finally {
      await unholdLease(admin, name);
    }
  } finally {
    await admin.query('select pg_advisory_unlock(hashtext($1))', [name]).catch(() => {});
  }
}

/** Drops test database `name` unless a live run holds its lease or somebody is connected to it. */
async function dropTestDb(admin: pg.Client, name: string): Promise<boolean> {
  if (!(await holdIfUnleased(admin, name))) return false;
  try {
    // No FORCE: if someone connected meanwhile, the drop fails and the database stays.
    return await admin.query(`drop database if exists ${quoteIdent(name)}`).then(
      () => true,
      () => false,
    );
  } finally {
    await unholdLease(admin, name);
  }
}

export interface CleanupOptions {
  /** Default STALE_AFTER_MS. */
  readonly olderThanMs?: number;
  /** Only consider the databases this accepts (the harness test keeps to its own). */
  readonly only?: (name: string) => boolean;
  /** Wait for a cleanup running elsewhere instead of skipping. */
  readonly wait?: boolean;
}

/**
 * Drops stale test databases and templates: never one a live run holds a lease on, never the
 * current template, and never a database someone is connected to. Returns the names dropped.
 * Skipped while another run is cleaning.
 */
export async function cleanupStaleDatabases(options: CleanupOptions = {}): Promise<string[]> {
  const olderThanMs = options.olderThanMs ?? STALE_AFTER_MS;
  const current = templateName();
  return withAdmin(async (admin) => {
    const lock = await admin.query<{ ok: boolean }>(
      options.wait === true ? 'select pg_advisory_lock(hashtext($1)), true as ok' : 'select pg_try_advisory_lock(hashtext($1)) as ok',
      [CLEANUP_LOCK],
    );
    if (lock.rows[0]?.ok !== true) return [];
    try {
      const { rows } = await admin.query<{ datname: string; note: string | null; busy: boolean }>(
        `select d.datname, shobj_description(d.oid, 'pg_database') as note,
                exists (select 1 from pg_stat_activity a where a.datid = d.oid) as busy
           from pg_database d
          where d.datname ~ '^(t_[0-9]{13}_[0-9a-f]+|ripresa_tpl_[0-9a-f]+)$'
          order by d.datname`,
      );
      const dropped: string[] = [];
      const now = Date.now();
      for (const { datname, note, busy } of rows) {
        if (options.only !== undefined && !options.only(datname)) continue;
        const stamp = TEST_DB.exec(datname)?.[1];
        if (stamp !== undefined) {
          if (busy || now - Number(stamp) <= olderThanMs) continue;
          if (await dropTestDb(admin, datname)) dropped.push(datname);
        } else if (TEMPLATE_DB.test(datname) && datname !== current) {
          if (lastUsed(note) === undefined) {
            // Made by a harness that didn't mark use: start its clock now.
            await touchTemplate(admin, datname).catch(() => {});
          } else if (await dropTemplate(admin, datname, olderThanMs)) {
            dropped.push(datname);
          }
        }
      }
      return dropped;
    } finally {
      await admin.query('select pg_advisory_unlock(hashtext($1))', [CLEANUP_LOCK]).catch(() => {});
    }
  });
}

// --- Templates and test databases --------------------------------------------------------------

const touched = new Map<string, number>();

/**
 * The template for the current engine source, built if needed, and leased until `release()`. The
 * lease is taken under the build lock, which dropTemplate holds while it checks the lease and
 * drops, so no cleanup can drop the template between this check and the clone.
 */
async function leaseTemplate(): Promise<{ name: string; release: () => Promise<void> }> {
  const sql = engineSql();
  const name = templateName(sql);
  let built = false;
  const release = await withAdmin(async (admin) => {
    await admin.query('select pg_advisory_lock(hashtext($1))', [name]);
    try {
      const ready = await admin.query('select 1 from pg_database where datname = $1 and datistemplate', [name]);
      if (ready.rowCount === 0) {
        await admin.query(`drop database if exists ${quoteIdent(name)} with (force)`);
        await admin.query(`create database ${quoteIdent(name)}`);
        await installEngine(urlFor(name), sql);
        await admin.query(`alter database ${quoteIdent(name)} with is_template true allow_connections false`);
        touched.delete(name);
        built = true;
      }
      if (Date.now() - (touched.get(name) ?? 0) > TOUCH_EVERY_MS) {
        await touchTemplate(admin, name);
        touched.set(name, Date.now());
      }
      return await leaseDatabase(name);
    } finally {
      await admin.query('select pg_advisory_unlock(hashtext($1))', [name]).catch(() => {});
    }
  });
  // A new engine source just made the previous templates obsolete; scripts/e2e.sh also cleans up
  // before every run.
  if (built) await cleanupStaleDatabases().catch(() => []);
  return { name, release };
}

/** Returns the template database for the current engine source, building it if needed. */
export async function ensureTemplate(): Promise<string> {
  const { name, release } = await leaseTemplate();
  await release();
  return name;
}

export interface QueryOptions {
  /**
   * Abandons the statement when aborted: it's cancelled on the server (pg_cancel_backend, from a
   * separate connection), its connection is dropped from the pool, and the call rejects. waitUntil
   * hands each probe one.
   */
  readonly signal?: AbortSignal | undefined;
}

/**
 * `promise`, or a rejection with `signal`'s reason as soon as it aborts; then `late` gets the value
 * should it come after all.
 */
function unlessAborted<T>(promise: Promise<T>, signal: AbortSignal, late: (value: T) => void): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const abort = (): void => {
      reject(signal.reason);
      promise.then(late, () => {});
    };
    if (signal.aborted) return abort();
    signal.addEventListener('abort', abort, { once: true });
    promise.then(
      (value) => {
        signal.removeEventListener('abort', abort);
        resolve(value);
      },
      (error: unknown) => {
        signal.removeEventListener('abort', abort);
        reject(error);
      },
    );
  });
}

export interface TestDb {
  /** The database name, unique to this test attempt. */
  readonly name: string;
  /**
   * A connection URL for this database, to hand to SDK workers and other processes under test:
   * through RIPRESA_TEST_POOLER_URL when it's set.
   */
  readonly url: string;
  /** A direct connection URL for this database, never through the pooler: what the test's own connections use. */
  readonly directUrl: string;
  /** A small pool for ordinary queries. */
  readonly pool: pg.Pool;
  /** Runs one statement on the pool and returns its rows. */
  query<R extends pg.QueryResultRow = Record<string, unknown>>(text: string, params?: unknown[], options?: QueryOptions): Promise<R[]>;
  /** Runs one statement and returns its single row, failing when there is not exactly one. */
  one<R extends pg.QueryResultRow = Record<string, unknown>>(text: string, params?: unknown[], options?: QueryOptions): Promise<R>;
  /**
   * A dedicated session, for tests that need their own transaction or lock state (interleavings,
   * LISTEN). Closed automatically at teardown.
   */
  session(): Promise<pg.Client>;
}

/** Creates a fresh database from the engine template. Call `drop` when done. */
export async function createTestDb(): Promise<TestDb & { drop(): Promise<void> }> {
  const template = await leaseTemplate();
  const name = `t_${Date.now()}_${randomBytes(4).toString('hex')}`;
  // Leased before it exists: at no moment could the cleanup take it for a crashed run's.
  const releaseDb = await leaseDatabase(name).catch(async (error: unknown) => {
    await template.release();
    throw error;
  });
  try {
    await withAdmin(async (admin) => {
      await admin.query(`create database ${quoteIdent(name)} template ${quoteIdent(template.name)}`);
      // The test role is named ripresa, so the default search path ("$user", public) would resolve
      // unqualified names to the engine's schema. A database's settings aren't copied from its
      // template, so each test database gets this one here, before anyone connects to it.
      await admin.query(`alter database ${quoteIdent(name)} set search_path = public`).catch(async (error: unknown) => {
        await admin.query(`drop database if exists ${quoteIdent(name)} with (force)`).catch(() => {});
        throw error;
      });
    });
  } catch (error) {
    await releaseDb();
    await template.release();
    throw error;
  }
  const directUrl = urlFor(name);
  const url = workerUrlFor(name);
  // The connect timeout also bounds waiting for a free pool client.
  const pool = new pg.Pool({ connectionString: directUrl, max: 8, connectionTimeoutMillis: CONNECT_TIMEOUT_MS });
  // A connection whose backend dies (a fault test terminated it, a reset proxy, the forced drop at
  // teardown) emits 'error', which would crash the e2e worker without a listener: pg-pool listens
  // only while the connection is idle in the pool, so every connection gets a listener of its own,
  // checked out or not. The next query on it fails instead, where the test can see it.
  pool.on('error', () => {});
  pool.on('connect', (client) => client.on('error', () => {}));
  // The connections checked out right now, so that teardown can close those the test kept.
  const checkedOut = new Set<pg.PoolClient>();
  pool.on('acquire', (client) => checkedOut.add(client));
  pool.on('release', (_error, client) => checkedOut.delete(client));
  pool.on('remove', (client) => checkedOut.delete(client as pg.PoolClient));
  const sessions = new Set<pg.Client>();

  const query = async <R extends pg.QueryResultRow>(text: string, params: unknown[] = [], options: QueryOptions = {}): Promise<R[]> => {
    const { signal } = options;
    if (signal === undefined) return (await pool.query<R>(text, params)).rows;
    signal.throwIfAborted();
    // Aborted while waiting for a connection: rejects at once, and a connection that comes later
    // goes straight back.
    const client = await unlessAborted(pool.connect(), signal, (late) => late.release());
    let outcome: { readonly rows: R[] } | { readonly error: unknown } | undefined;
    const done = client.query<R>(text, params).then(
      (result) => void (outcome = { rows: result.rows }),
      (error: unknown) => void (outcome = { error }),
    );
    let onAbort = (): void => {};
    const aborted = new Promise<void>((resolve) => (onAbort = resolve));
    signal.addEventListener('abort', onAbort, { once: true });
    if (signal.aborted) onAbort();
    try {
      await Promise.race([done, aborted]);
    } finally {
      signal.removeEventListener('abort', onAbort);
    }
    if (outcome === undefined) {
      // Aborted mid-statement: cancel it on the server, from a connection with a deadline of its
      // own, and give it a moment to end. Then the connection goes, whatever happened: never back
      // into the pool, where a cancel still on its way would hit the next statement, and never
      // kept waiting for a statement whose cancel failed.
      const pid = backendPidOf(client);
      if (pid !== undefined) {
        await Promise.race([signalBackend(directUrl, pid, 'cancel', { timeoutMs: CANCEL_TIMEOUT_MS }).catch(() => false), done]);
        await settlesWithin(done, CANCEL_GRACE_MS);
      }
      client.release(true);
      if (outcome === undefined) throw signal.reason;
    } else {
      client.release();
    }
    if ('error' in outcome) throw outcome.error;
    return outcome.rows;
  };

  return {
    name,
    url,
    directUrl,
    pool,
    query,
    async one<R extends pg.QueryResultRow>(text: string, params: unknown[] = [], options: QueryOptions = {}): Promise<R> {
      const rows = await query<R>(text, params, options);
      if (rows.length !== 1) throw new Error(`expected one row, got ${rows.length}: ${text}`);
      return rows[0] as R;
    },
    async session(): Promise<pg.Client> {
      const client = new pg.Client({ connectionString: directUrl, connectionTimeoutMillis: CONNECT_TIMEOUT_MS });
      client.on('error', () => {});
      await client.connect();
      sessions.add(client);
      return client;
    },
    async drop(): Promise<void> {
      try {
        // The test's own sessions first: they may hold the locks other connections wait on. pg's
        // end() drops the socket at once when a statement is in flight; a session that doesn't
        // close in time (one in a blackhole) has its socket destroyed.
        await Promise.allSettled([...sessions].map((client) => closeConnection(client, TEARDOWN_GRACE_MS)));
        // The pool ends once every connection is back. One the test still has checked out (leaked,
        // idle in a transaction, stuck on a statement) gets the same grace, and is then closed on
        // our side, before the forced drop below cuts its backend from under it.
        const poolEnded = pool.end().catch(() => {});
        if (!(await settlesWithin(poolEnded, TEARDOWN_GRACE_MS))) {
          await Promise.allSettled([...checkedOut].map((client) => closeConnection(client as unknown as pg.Client, TEARDOWN_GRACE_MS)));
        }
        if (KEEP) {
          console.log(`kept test database ${name} (RIPRESA_E2E_KEEP_DB=1): ${redactUrl(directUrl)}`);
        } else {
          await withAdmin((admin) => admin.query(`drop database if exists ${quoteIdent(name)} with (force)`));
        }
      } finally {
        // A kept database is given up too: the cleanup drops it once it's stale.
        await releaseDb();
        await template.release();
      }
    },
  };
}

export interface DbFixture {
  /** A fresh database with the engine installed, dropped after the test. */
  db: TestDb;
}

export const dbFixture: FixtureDefinitions<TestFixtures, DbFixture> = {
  db: async ({}, use) => {
    const db = await createTestDb();
    try {
      await use(db);
    } finally {
      await db.drop();
    }
  },
};
