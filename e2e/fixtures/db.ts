// A fresh database per test, cloned from a template that has the engine installed.
//
// The template is keyed by a hash of every file in sql/ripresa, so each branch and each edit gets
// its own, and parallel runs from different worktrees never share one by accident. Cloning a
// template takes tens of milliseconds, so every test can afford a clean database.
//
// RIPRESA_E2E_KEEP_DB=1 keeps each test's database after the test, for inspection; the stale
// cleanup drops it after STALE_AFTER_MS.
//

// Test-only views over both places of the history layout (E17, L2): ripresa_test.tasks (every task,
// live or finished, with its place: active, bucket or overflow) and one view per history member
// (ripresa_test.checkpoints, ...: live and finished rows), so tests and the invariant catalog read a
// finished task as before. Never read by the engine. Nothing on an engine without ripresa.finished.
export const TEST_VIEWS = `do $test_views$
declare
  v_cols text;
  v_m record;
begin
  if to_regclass('ripresa.finished') is null then
    return;
  end if;
  create schema if not exists ripresa_test;
  v_cols := (select string_agg(format('%I', a.attname), ', ' order by a.attnum) from pg_catalog.pg_attribute as a
             where a.attrelid = 'ripresa.tasks'::regclass and a.attnum > 0 and not a.attisdropped);
  execute format('create or replace view ripresa_test.tasks as select %1$s, ''active''::text as place from ripresa.tasks '
    || 'union all select %1$s, ''bucket'' from ripresa.finished union all select %1$s, ''overflow'' from ripresa.finished_overflow', v_cols);
  for v_m in select h.live, h.twin, c.relname from ripresa.history_tables as h join pg_catalog.pg_class as c on c.oid = h.live loop
    v_cols := (select string_agg(format('%I', a.attname), ', ' order by a.attnum) from pg_catalog.pg_attribute as a
               where a.attrelid = v_m.live and a.attnum > 0 and not a.attisdropped);
    execute format('create or replace view ripresa_test.%1$I as select %2$s, false as finished from %3$s union all select %2$s, true from %4$s',
      v_m.relname, v_cols, v_m.live, v_m.twin);
  end loop;
end $test_views$`;

// RIPRESA_E2E_ISOLATION='repeatable read' or 'serializable' sets each test database's
// default_transaction_isolation, so every connection to it, SDK workers' and the test's own, runs
// its transactions at that level unless it chooses one (contract section 3, "Snapshots": the
// engine is right at every level). Unset, or 'read committed': the server's default.
//
// RIPRESA_TEST_POOLER_URL, when set, points `db.url` (the URL handed to workers and other
// processes under test) at the test database through a connection pooler such as PgBouncer.
// Everything else connects directly: administration (template build and its locks, CREATE and
// DROP DATABASE) through RIPRESA_TEST_ADMIN_URL, and the test's own connections (db.query,
// db.one, db.session() and the fixtures built on them) through `db.directUrl`, so session
// semantics such as advisory locks keep working.

import { createHash, randomBytes } from 'node:crypto';
import { existsSync, readdirSync, readFileSync } from 'node:fs';
import { hostname } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

import type { FixtureDefinitions, TestFixtures } from 'e2e';
import pg from 'pg';

import { backendPidOf, closeConnection, destroySocket, signalBackend } from '../support/backends.ts';
import { settlesWithin, sleep, within } from '../support/wait.ts';

export const REPO_ROOT = join(dirname(fileURLToPath(import.meta.url)), '..', '..');
export const SQL_DIR = join(REPO_ROOT, 'sql', 'ripresa');
/** RIPRESA_TEST_ADMIN_URL, or the server scripts/dev-postgres.sh looks for: 127.0.0.1:55440 (RIPRESA_DEV_PG_PORT). */
export const ADMIN_URL =
  process.env.RIPRESA_TEST_ADMIN_URL ?? `postgresql://ripresa:ripresa@127.0.0.1:${process.env.RIPRESA_DEV_PG_PORT || '55440'}/postgres`;
/** A pooler in front of the server, for the processes under test; undefined when they connect directly. */
export const POOLER_URL = process.env.RIPRESA_TEST_POOLER_URL || undefined;

const KEEP = process.env.RIPRESA_E2E_KEEP_DB === '1';
const ISOLATIONS = ['read committed', 'repeatable read', 'serializable'];
/** RIPRESA_E2E_ISOLATION, checked: the isolation level test databases default to, or undefined. */
export const ISOLATION = ((): string | undefined => {
  const level = process.env.RIPRESA_E2E_ISOLATION?.trim().toLowerCase();
  if (!level) return undefined;
  if (!ISOLATIONS.includes(level)) {
    throw new Error(`RIPRESA_E2E_ISOLATION must be one of ${ISOLATIONS.join(', ')}, not ${JSON.stringify(level)}`);
  }
  return level;
})();
/** A test database or template unused for this long is stale, and the cleanup drops it. */
export const STALE_AFTER_MS = 6 * 60 * 60 * 1000;
const CONNECT_TIMEOUT_MS = 10_000;
/** How long teardown waits for the test's connections to close before it goes on without them. */
const TEARDOWN_GRACE_MS = 2_000;
/** The client-side deadline of the connection that cancels an aborted statement. */
const CANCEL_TIMEOUT_MS = 2_000;
/** How long an aborted statement gets to end after its cancel, before its connection is dropped. */
const CANCEL_GRACE_MS = 500;
/** How long stopping an aborted statement's backend from the admin database may take, all told. */
const STOP_TIMEOUT_MS = 5_000;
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
        ? 'scripts/e2e.sh uses whatever answers there, and starts the ripresa-dev-pg container only when nothing ' +
          'does and Docker is available; or point RIPRESA_TEST_ADMIN_URL at another PostgreSQL 16+ server'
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
    // A test install (ripresa.fake_now moves its clock), recording the source hash: contract §1.
    await client.query("select set_config('ripresa.install_test', 'on', true), set_config('ripresa.install_source_hash', $1, true)", [sql.hash]);
    for (const file of sql.files) {
      try {
        await client.query(file.text);
      } catch (error) {
        const err = error as Error & { position?: string };
        const at = err.position ? ` at character ${err.position}` : '';
        throw new Error(`sql/ripresa/${file.name}${at}: ${err.message}`);
      }
    }
    await client.query(TEST_VIEWS);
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
//
// A live run can lose its lease connection too (a fault, a terminated backend, a paused process),
// and with it every lease, so it fails closed. Until the leases are taken back on a new connection
// the handles on them wait (db.query, db.one, db.session, drop), and each database is then checked
// against what was leased: its oid, which a drop and re-create changes. A database that is gone,
// or is another one by now, loses its lease for good: every later use of its handle fails, loudly,
// its teardown included, and this run never drops that name. Each test database also names its
// owner in its comment (pid and host), and the cleanup leaves one alone whose owner is a live
// process on its own host, lease or not. Teardown checks the database and drops it on the lease
// connection itself (dropLeased), so no cleanup can take the lease between the check and the drop,
// and a lease connection lost in between can't send the drop.

const LEASE_NAMESPACE = 15016;
/** How long taking a lease back waits for a cleanup that holds it, before the lease counts as lost. */
const RETAKE_TIMEOUT_MS = 30_000;

interface Lease {
  readonly name: string;
  count: number;
  readonly taken: Promise<void>;
  /** The database's oid, once it exists: what a recovered lease is checked against. */
  oid?: number | undefined;
  /** Settles once the lease has been taken back after its connection was lost. */
  recovering?: Promise<void> | undefined;
  /** Why the lease is lost for good: whatever uses the database must fail with this. */
  lost?: Error;
  /** Called once, when the lease is lost for good: what fences the handles that can't await ensureLeased. */
  readonly onLost: Set<(lost: Error) => void>;
}

const leases = new Map<string, Lease>();
let leaseClient: Promise<pg.Client> | undefined;
/** Settles once a lease connection has ended, after its 'end' handler started any recovery. */
const leaseConnectionEnded = new WeakMap<pg.Client, Promise<void>>();

function leaseConnection(): Promise<pg.Client> {
  if (leaseClient !== undefined) return leaseClient;
  const connecting: Promise<pg.Client> = connectAdmin('ripresa-e2e:leases').then((client) => {
    client.on('end', () => {
      if (leaseClient !== connecting) return; // closed on purpose
      leaseClient = undefined;
      if (leases.size > 0) recoverLeases();
    });
    leaseConnectionEnded.set(client, new Promise((resolve) => client.once('end', () => resolve())));
    return client;
  });
  leaseClient = connecting;
  connecting.catch(() => {
    if (leaseClient === connecting) leaseClient = undefined;
  });
  return connecting;
}

/** After the lease connection was lost: holds the handles of every lease until it's taken back, or lost. */
function recoverLeases(): void {
  const affected = [...leases.values()];
  const recovery = retakeLeases(affected);
  for (const lease of affected) lease.recovering = recovery;
  void recovery.finally(() => {
    for (const lease of affected) if (lease.recovering === recovery) lease.recovering = undefined;
  });
}

async function retakeLeases(affected: readonly Lease[]): Promise<void> {
  let client: pg.Client;
  try {
    client = await leaseConnection();
  } catch (error) {
    for (const lease of affected) loseLease(lease, `could not take the lease back: ${reasonOf(error)}`);
    return;
  }
  for (const lease of affected) {
    if (leases.get(lease.name) !== lease) continue; // released meanwhile
    try {
      if (!(await retakeLease(client, lease.name))) {
        loseLease(lease, `could not take the lease back: a cleanup held it for ${RETAKE_TIMEOUT_MS} ms`);
        continue;
      }
      // Held again, so no cleanup can drop it now: is it still the database that was leased?
      const oid = await oidOf(client, lease.name);
      if (lease.oid !== undefined && oid !== lease.oid) {
        await client.query('select pg_advisory_unlock_shared($1::int, hashtext($2))', [LEASE_NAMESPACE, lease.name]).catch(() => {});
        loseLease(lease, oid === undefined ? 'the database was dropped meanwhile' : 'the database was dropped and another created under its name meanwhile');
      }
    } catch (error) {
      if (leases.get(lease.name) === lease) loseLease(lease, `could not take the lease back: ${reasonOf(error)}`);
    }
  }
}

/** Takes the lease on `name` back, waiting up to RETAKE_TIMEOUT_MS for a cleanup that holds it. */
async function retakeLease(client: pg.Client, name: string): Promise<boolean> {
  const deadline = Date.now() + RETAKE_TIMEOUT_MS;
  for (;;) {
    const { rows } = await client.query<{ ok: boolean }>('select pg_try_advisory_lock_shared($1::int, hashtext($2)) as ok', [LEASE_NAMESPACE, name]);
    if (rows[0]?.ok === true) return true;
    if (Date.now() >= deadline) return false;
    await sleep(100);
  }
}

function loseLease(lease: Lease, why: string): void {
  if (lease.lost !== undefined) return;
  lease.lost = new Error(
    `e2e: lost the lease on database ${lease.name} when its lease connection was cut, and ${why}: ` +
      'whatever used it can no longer be trusted, and this run will not drop that name',
  );
  if (leases.get(lease.name) === lease) leases.delete(lease.name);
  console.error(lease.lost.message);
  for (const fence of lease.onLost) {
    try {
      fence(lease.lost);
    } catch {
      // A fence that fails leaves the others to run.
    }
  }
}

/** The oid of database `name`, or undefined when there is none. */
async function oidOf(client: pg.ClientBase, name: string): Promise<number | undefined> {
  const { rows } = await client.query<{ oid: string }>('select oid::int8 as oid from pg_database where datname = $1', [name]);
  return rows[0] === undefined ? undefined : Number(rows[0].oid);
}

/**
 * Leases database `name` for this process (see above) and returns the release. Leases of one name
 * nest: the lock is taken once, and given back with the last release.
 */
export async function leaseDatabase(name: string): Promise<() => Promise<void>> {
  return releaserOf(await takeLease(name));
}

/** Gives one hold on `lease` back, the first time it's called. */
function releaserOf(lease: Lease): () => Promise<void> {
  let released = false;
  return async () => {
    if (released) return;
    released = true;
    await giveBackLease(lease);
  };
}

async function takeLease(name: string): Promise<Lease> {
  let lease = leases.get(name);
  if (lease === undefined) {
    const taken = leaseConnection().then(async (client) => {
      await client.query('select pg_advisory_lock_shared($1::int, hashtext($2))', [LEASE_NAMESPACE, name]);
    });
    lease = { name, count: 0, taken, onLost: new Set() };
    leases.set(name, lease);
  }
  lease.count += 1;
  try {
    await lease.taken;
  } catch (error) {
    await giveBackLease(lease);
    throw error;
  }
  return lease;
}

function giveBackLease(lease: Lease): Promise<void> {
  lease.count -= 1;
  if (lease.count > 0) return Promise.resolve();
  if (leases.get(lease.name) !== lease) return Promise.resolve(); // lost: nothing to give back
  leases.delete(lease.name);
  const connection = leaseClient;
  if (connection === undefined) return Promise.resolve();
  if (leases.size === 0) {
    // Nothing left to hold: closing the connection gives everything back.
    leaseClient = undefined;
    return connection.then((client) => client.end()).catch(() => {});
  }
  return lease.taken
    .then(() => connection)
    .then((client) => client.query('select pg_advisory_unlock_shared($1::int, hashtext($2))', [LEASE_NAMESPACE, lease.name]))
    .then(
      () => {},
      () => {},
    );
}

/** Waits while `lease` is being taken back, and throws if it's lost: before anything uses its database. */
async function ensureLeased(lease: Lease): Promise<void> {
  if (lease.recovering !== undefined) await lease.recovering;
  if (lease.lost !== undefined) throw lease.lost;
}

/** True when `error` says the connection is gone or unusable, rather than that its statement failed. */
function connectionGone(error: unknown): boolean {
  const code = (error as { code?: unknown } | undefined)?.code;
  return typeof code !== 'string' || code.startsWith('08') || code.startsWith('57P');
}

/** The oid of database $2, and whether this backend holds lease ($1, hashtext($2)) right now. */
const LEASE_CHECK_SQL = `select (select oid::int8 from pg_database where datname = $2) as oid,
         exists (select 1 from pg_locks
                  where locktype = 'advisory' and pid = pg_backend_pid() and granted and objsubid = 2
                    and classid = $1::int::oid and objid = hashtext($2)::oid
                    and database = (select oid from pg_database where datname = current_database())) as held`;

/**
 * Drops the test database `lease` is on, from the lease connection that holds the lease: there it
 * checks that this very backend holds the lease and that the database is still the one leased (its
 * oid), and sends the DROP. No cleanup can take the lease between the two, and a connection lost in
 * between can't send the DROP at all: no other connection ever sends it. A database dropped or
 * replaced meanwhile loses its lease, and this throws. A connection lost before the DROP is sent is
 * waited out (its leases are taken back) and the check made again; one lost after it throws, since
 * whether the DROP is still on its way is unknown, and the database is left to the stale cleanup.
 */
async function dropLeased(lease: Lease): Promise<void> {
  for (let attempt = 1; ; attempt += 1) {
    await ensureLeased(lease);
    const client = await leaseClient?.catch(() => undefined);
    let sent = false;
    try {
      if (client === undefined) throw new Error('no lease connection');
      const { rows } = await client.query<{ oid: string | null; held: boolean }>(LEASE_CHECK_SQL, [LEASE_NAMESPACE, lease.name]);
      const row = rows[0];
      if (row?.held === true) {
        if (row.oid === null || Number(row.oid) !== lease.oid) {
          loseLease(lease, 'the database was dropped, or replaced, meanwhile');
          throw lease.lost;
        }
        sent = true;
        await client.query(`drop database if exists ${quoteIdent(lease.name)} with (force)`);
        return;
      }
      // Not held on this connection: a new one, still taking the leases back.
    } catch (error) {
      if (lease.lost !== undefined) throw lease.lost;
      if (client !== undefined && !connectionGone(error)) throw error;
      // The connection went, and the lease with it: once it's taken back (or lost), we know whose
      // database this is.
      if (client !== undefined) {
        destroySocket(client);
        await settlesWithin(leaseConnectionEnded.get(client) ?? Promise.resolve(), TEARDOWN_GRACE_MS);
      }
      await ensureLeased(lease);
      if (sent) {
        throw new Error(
          `e2e: the lease connection was lost while dropping test database ${lease.name} (${reasonOf(error)}); its lease was taken back, ` +
            'but whether that DROP is still on its way is unknown, so it is not sent again: the stale cleanup will drop the database',
        );
      }
    }
    if (attempt >= 3) throw new Error(`e2e: could not drop test database ${lease.name}: its lease connection kept changing`);
  }
}

/** What a test database's comment says about who owns it. */
function ownerNote(): string {
  return `ripresa e2e test database; owner pid ${process.pid} on ${hostname().replace(/[^\w.-]/g, '_')}`;
}

/** True when `note` names an owner that is a live process on this host. */
function ownerAlive(note: string | null): boolean {
  const owner = /owner pid (\d+) on (\S+)/.exec(note ?? '');
  if (owner === null || owner[2] !== hostname().replace(/[^\w.-]/g, '_')) return false;
  try {
    process.kill(Number(owner[1]), 0);
    return true;
  } catch (error) {
    return (error as NodeJS.ErrnoException).code === 'EPERM';
  }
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
// too, and so does one whose owner (in its comment) is a live process on this host: that run may
// just have lost its lease connection, so its ownership is uncertain. A template is stale once no
// live run holds its lease and none has used it for STALE_AFTER_MS; runs mark use in the
// template's database comment.

const TEST_DB = /^t_(\d{13})_[0-9a-f]+$/;
const TEMPLATE_DB = /^ripresa_tpl_[0-9a-f]+$/;
const CLEANUP_LOCK = 'ripresa-e2e-cleanup';

/**
 * The template's name: the engine's source hash (sql/ripresa) together with the test views' SQL
 * (TEST_VIEWS, installed into every template), so a change to the views alone builds new templates.
 */
export function templateName(sql: EngineSql = engineSql(), views: string = TEST_VIEWS): string {
  const digest = createHash('sha256').update(`${sql.hash}\0${views}\0`).digest('hex').slice(0, 16);
  return `ripresa_tpl_${digest}`;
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
          // A run that is alive may only have lost its lease connection: not certainly abandoned.
          if (leases.has(datname) || ownerAlive(note)) continue;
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
      const lease = await takeLease(name);
      try {
        // The template as it is now, built or checked under the build lock: what a lease taken back
        // after its connection was lost is checked against.
        lease.oid = await oidOf(admin, name);
      } catch (error) {
        await giveBackLease(lease);
        throw error;
      }
      return releaserOf(lease);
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
   * Abandons the statement when aborted, best-effort: it's cancelled on the server
   * (pg_cancel_backend from a separate connection; when that can't get through, from the admin
   * database, terminating its backend if it must, until it's seen gone), and its connection is
   * dropped from the pool. What came back by then is the outcome: a result (the call can succeed),
   * or an error, such as the cancel's 57014. Nothing back, and the call rejects with an
   * OutcomeUnknownError: the statement may have run, or committed, anyway. An abort is never
   * evidence of rollback. Aborted while it waits for a pool connection, nothing was sent, and the
   * call rejects at once with the signal's reason. waitUntil hands each probe one.
   */
  readonly signal?: AbortSignal | undefined;
}

/**
 * How a statement abandoned when its signal aborted fails: its outcome never came back, so whether
 * it ran, or committed, is unknown; check its effects independently. `cause` is the signal's reason.
 */
export class OutcomeUnknownError extends Error {
  readonly outcomeUnknown = true;

  constructor(message: string, reason: unknown) {
    super(message, { cause: reason });
    this.name = 'OutcomeUnknownError';
  }
}

/**
 * Stops the backend of an aborted statement whose cancel didn't get through, from the admin
 * database, which takes connections when the test database doesn't (allow_connections false, its
 * connection limit). The backend is named by pid, database and start time, read while the caller's
 * connection to it is still open, so a backend that reused the pid is never signalled. Cancels its
 * statement, terminates it when `done` hasn't settled CANCEL_GRACE_MS later, cuts the caller's
 * connection (`cut`), and watches until the backend is gone, terminating it then if it must.
 * Returns undefined once it's gone, or why it may still be running.
 */
async function stopFromAdmin(database: string, pid: number, done: Promise<unknown>, cut: () => void): Promise<string | undefined> {
  const deadline = Date.now() + STOP_TIMEOUT_MS;
  const left = (): number => Math.max(1, deadline - Date.now());
  const connecting = connectAdmin('ripresa-e2e:stop');
  let admin: pg.Client | undefined;
  try {
    admin = await within(connecting, Math.min(CANCEL_TIMEOUT_MS, left()), 'connecting to the admin database');
    const connection = admin;
    const ask = async (sql: string, params: unknown[]): Promise<Record<string, unknown>[]> =>
      (await within(connection.query(sql, params), left(), 'a statement on the admin database')).rows;
    const [row] = await ask('select backend_start::text as started from pg_stat_activity where pid = $1 and datname = $2', [pid, database]);
    if (row === undefined) return undefined; // gone already
    const backend = [pid, database, row.started];
    const ours = 'pid = $1 and datname = $2 and backend_start::text = $3';
    const send = (fn: 'pg_cancel_backend' | 'pg_terminate_backend'): Promise<unknown> => ask(`select ${fn}(pid) from pg_stat_activity where ${ours}`, backend);
    const gone = async (): Promise<boolean> => (await ask(`select 1 from pg_stat_activity where ${ours}`, backend)).length === 0;
    await send('pg_cancel_backend');
    let terminated = !(await settlesWithin(done, CANCEL_GRACE_MS));
    if (terminated) await send('pg_terminate_backend');
    // Cancelled, the backend ends as soon as it reads that its connection closed.
    cut();
    const cutAt = Date.now();
    while (!(await gone())) {
      if (Date.now() >= deadline) return `its backend (pid ${pid}) was still there ${STOP_TIMEOUT_MS} ms later, ${terminated ? 'terminated' : 'cancelled'}`;
      if (!terminated && Date.now() - cutAt >= CANCEL_GRACE_MS) {
        await send('pg_terminate_backend');
        terminated = true;
      }
      await sleep(10);
    }
    return undefined;
  } catch (error) {
    if (admin === undefined) {
      void connecting.then(
        (late) => closeConnection(late),
        () => {},
      );
    }
    return reasonOf(error);
  } finally {
    cut();
    if (admin !== undefined) await closeConnection(admin);
  }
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
  /**
   * A small pool for ordinary queries, fenced like db.query: acquiring a connection (pool.query and
   * pool.connect) waits while a lost lease connection is being replaced, and fails once the lease is
   * lost for good; then the pool is ended, its checked-out connections are cut, and acquisitions
   * still waiting fail at once. Clients built from `url` or `directUrl` can't be fenced (below).
   */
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
  /**
   * Keeps this database after the test for inspection, renamed to `as` (a name the stale cleanup
   * never takes, so it stays until someone drops it): teardown renames it instead of dropping it,
   * once every connection to it is gone, or keeps it under its own name, saying so, if it can't.
   * The soak keeps the database of a run that found a violation.
   */
  keep(as: string): void;
}

/** Creates a fresh database from the engine template. Call `drop` when done. */
export async function createTestDb(): Promise<TestDb & { drop(): Promise<void> }> {
  const template = await leaseTemplate();
  const name = `t_${Date.now()}_${randomBytes(4).toString('hex')}`;
  // Leased before it exists: at no moment could the cleanup take it for a crashed run's.
  const lease = await takeLease(name).catch(async (error: unknown) => {
    await template.release();
    throw error;
  });
  const releaseDb = releaserOf(lease);
  try {
    await withAdmin(async (admin) => {
      await admin.query(`create database ${quoteIdent(name)} template ${quoteIdent(template.name)}`);
      // Which database it is: what a lease taken back later, and the drop, check.
      lease.oid = await oidOf(admin, name);
      try {
        if (lease.oid === undefined) throw new Error(`test database ${name} vanished as soon as it was created`);
        // The test role is named ripresa, so the default search path ("$user", public) would resolve
        // unqualified names to the engine's schema. A database's settings aren't copied from its
        // template, so each test database gets this one here, before anyone connects to it.
        await admin.query(`alter database ${quoteIdent(name)} set search_path = public`);
        if (ISOLATION !== undefined) {
          await admin.query(`alter database ${quoteIdent(name)} set default_transaction_isolation = '${ISOLATION}'`);
        }
        // Who owns it, for the cleanup.
        await admin.query(`comment on database ${quoteIdent(name)} is '${ownerNote()}'`);
      } catch (error) {
        // Dropped as at teardown: from the lease connection, once checked to be the one created.
        if (lease.oid !== undefined) await dropLeased(lease).catch(() => {});
        throw error;
      }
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
  // An aborted statement that may still be running on the server makes the database untrustworthy:
  // every later use fails with why, teardown included (after the drop, which ends that backend).
  let poisoned: Error | undefined;
  const usable = async (): Promise<void> => {
    await ensureLeased(lease);
    if (poisoned !== undefined) throw poisoned;
  };
  // The pool is fenced like the other handles. pg-pool's query() acquires through this.connect, so
  // fencing connect fences both: an acquisition waits while the lease is taken back and fails once
  // it's lost, and the lease lost while it waits for a connection fails it at once (a connection
  // that comes later is closed). A lost lease also ends the pool and cuts what is checked out.
  const acquire = pool.connect.bind(pool) as () => Promise<pg.PoolClient>;
  const waitingForPool = new Set<(lost: Error) => void>();
  const fencedConnect = async (): Promise<pg.PoolClient> => {
    await usable();
    const connecting = acquire();
    return new Promise<pg.PoolClient>((resolve, reject) => {
      const fail = (lost: Error): void => {
        reject(lost);
        connecting.then(
          (late) => late.release(true),
          () => {},
        );
      };
      waitingForPool.add(fail);
      void connecting.then(resolve, reject).finally(() => waitingForPool.delete(fail));
    });
  };
  type Done = (release?: unknown) => void;
  pool.connect = ((callback?: (error: Error | undefined, client: pg.PoolClient | undefined, done: Done) => void) => {
    const connected = fencedConnect();
    if (callback === undefined) return connected;
    connected.then(
      (client) => callback(undefined, client, (release?: unknown) => client.release(release as boolean | Error | undefined)),
      (error: Error) => callback(error, undefined, () => {}),
    );
    return undefined;
  }) as unknown as typeof pool.connect;
  lease.onLost.add(() => {
    for (const client of checkedOut) destroySocket(client);
    for (const fail of [...waitingForPool]) fail(lease.lost as Error);
    if (!(pool as unknown as { ending?: boolean }).ending) pool.end().catch(() => {});
  });
  const sessions = new Set<pg.Client>();

  const query = async <R extends pg.QueryResultRow>(text: string, params: unknown[] = [], options: QueryOptions = {}): Promise<R[]> => {
    await usable();
    const { signal } = options;
    if (signal === undefined) return (await pool.query<R>(text, params)).rows;
    signal.throwIfAborted();
    // Aborted while waiting for a connection: rejects at once, and a connection that comes later
    // goes straight back.
    const client = await unlessAborted(pool.connect(), signal, (late) => late.release());
    type Outcome = { readonly rows: R[] } | { readonly error: unknown };
    let outcome: Outcome | undefined;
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
      // kept waiting for a statement whose cancel failed. What came back by then is the outcome.
      let final = undefined as Outcome | undefined;
      let cutOff = false;
      const cut = (): void => {
        if (cutOff) return;
        cutOff = true;
        final = outcome;
        client.release(true);
      };
      const pid = backendPidOf(client);
      let unresolved: string | undefined;
      if (pid !== undefined) {
        await Promise.race([signalBackend(directUrl, pid, 'cancel', { timeoutMs: CANCEL_TIMEOUT_MS }).catch(() => false), done]);
        // A cancel that didn't get through (the database refuses connections, say), or didn't stop
        // the statement: a backend waiting on a lock doesn't notice its connection closing, so it's
        // stopped from the admin database, and must be seen gone.
        if (!(await settlesWithin(done, CANCEL_GRACE_MS))) unresolved = await stopFromAdmin(name, pid, done, cut);
      }
      cut();
      if (unresolved !== undefined) {
        poisoned ??= new Error(
          `e2e: an aborted statement on test database ${name} may still be running: its cancel didn't get through, and stopping ` +
            `its backend (pid ${pid}) from the admin database failed: ${unresolved}. Every later use of the database fails, its teardown included`,
        );
        throw new OutcomeUnknownError(poisoned.message, signal.reason);
      }
      if (final === undefined) {
        throw new OutcomeUnknownError(
          `${reasonOf(signal.reason)} (the statement was abandoned before its outcome came back: whether it ran, or committed, is unknown)`,
          signal.reason,
        );
      }
      if ('error' in final) throw final.error;
      return final.rows;
    } else {
      client.release();
    }
    if ('error' in outcome) throw outcome.error;
    return outcome.rows;
  };

  let keepAs: string | undefined;

  return {
    name,
    url,
    directUrl,
    pool,
    query,
    keep(as: string): void {
      keepAs = as;
    },
    async one<R extends pg.QueryResultRow>(text: string, params: unknown[] = [], options: QueryOptions = {}): Promise<R> {
      const rows = await query<R>(text, params, options);
      if (rows.length !== 1) throw new Error(`expected one row, got ${rows.length}: ${text}`);
      return rows[0] as R;
    },
    async session(): Promise<pg.Client> {
      await usable();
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
        // A lost lease fails the test here, at the latest, and its name is not dropped: it may be
        // somebody else's database by now.
        await ensureLeased(lease);
        if (KEEP) {
          console.log(`kept test database ${name} (RIPRESA_E2E_KEEP_DB=1): ${redactUrl(directUrl)}`);
        } else if (keepAs !== undefined) {
          await keepRenamed(name, keepAs);
        } else {
          await dropLeased(lease);
        }
        if (poisoned !== undefined) throw poisoned;
      } finally {
        // A kept database is given up too: the cleanup drops it once it's stale.
        await releaseDb();
        await template.release();
      }
    },
  };
}

/**
 * Renames a test database the test keeps (TestDb.keep), after ending what is still connected to it;
 * keeps it under its own name when the rename fails. Says which, on stdout.
 */
async function keepRenamed(name: string, as: string): Promise<void> {
  try {
    await withAdmin(async (admin) => {
      await admin.query('select pg_terminate_backend(pid) from pg_stat_activity where datname = $1 and pid <> pg_backend_pid()', [name]);
      await admin.query(`alter database ${quoteIdent(name)} rename to ${quoteIdent(as)}`);
      await admin.query(`comment on database ${quoteIdent(as)} is 'kept by the e2e test that made ${name}; drop it when done'`);
    });
    console.log(`kept test database ${name} as ${as}: ${redactUrl(urlFor(as))}`);
  } catch (error) {
    console.log(`kept test database ${name} under its own name (the rename to ${as} failed: ${(error as Error).message}): ${redactUrl(urlFor(name))}`);
  }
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
