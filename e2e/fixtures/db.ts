// A fresh database per test, cloned from a template that has the engine installed.
//
// The template is keyed by a hash of every file in sql/ripresa, so each branch and each edit gets
// its own, and parallel runs from different worktrees never share one by accident. Cloning a
// template takes tens of milliseconds, so every test can afford a clean database.

import { createHash, randomBytes } from 'node:crypto';
import { existsSync, readdirSync, readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

import pg from 'pg';

export const REPO_ROOT = join(dirname(fileURLToPath(import.meta.url)), '..', '..');
export const SQL_DIR = join(REPO_ROOT, 'sql', 'ripresa');
export const ADMIN_URL =
  process.env.RIPRESA_TEST_ADMIN_URL ?? 'postgresql://ripresa:ripresa@127.0.0.1:55440/postgres';

const KEEP = process.env.RIPRESA_E2E_KEEP_DB === '1';
const STALE_AFTER_MS = 6 * 60 * 60 * 1000;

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

export function urlFor(database: string): string {
  const url = new URL(ADMIN_URL);
  url.pathname = `/${database}`;
  return url.toString();
}

function quoteIdent(name: string): string {
  return `"${name.replaceAll('"', '""')}"`;
}

async function withAdmin<T>(fn: (admin: pg.Client) => Promise<T>): Promise<T> {
  const admin = new pg.Client({ connectionString: ADMIN_URL });
  try {
    await admin.connect();
  } catch (error) {
    throw new Error(
      `cannot reach the test PostgreSQL at ${ADMIN_URL}: ${(error as Error).message}. ` +
        'Start it with scripts/dev-postgres.sh, or set RIPRESA_TEST_ADMIN_URL.',
    );
  }
  try {
    return await fn(admin);
  } finally {
    await admin.end();
  }
}

/** Installs the engine into `database`, one file at a time, in one transaction. */
export async function installEngine(url: string, sql: EngineSql = engineSql()): Promise<void> {
  const client = new pg.Client({ connectionString: url });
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

async function dropStaleTestDatabases(admin: pg.Client): Promise<void> {
  const { rows } = await admin.query<{ datname: string }>(
    "select datname from pg_database where datname like 't\\_%' and not datistemplate",
  );
  const now = Date.now();
  for (const { datname } of rows) {
    const stamp = /^t_(\d{13})_/.exec(datname)?.[1];
    if (stamp && now - Number(stamp) > STALE_AFTER_MS) {
      await admin.query(`drop database if exists ${quoteIdent(datname)} with (force)`).catch(() => {});
    }
  }
}

/** Returns the template database for the current engine source, building it if needed. */
export async function ensureTemplate(): Promise<string> {
  const sql = engineSql();
  const name = `ripresa_tpl_${sql.hash}`;
  return withAdmin(async (admin) => {
    await admin.query('select pg_advisory_lock(hashtext($1))', [name]);
    try {
      const ready = await admin.query('select 1 from pg_database where datname = $1 and datistemplate', [name]);
      if (ready.rowCount === 0) {
        await dropStaleTestDatabases(admin);
        await admin.query(`drop database if exists ${quoteIdent(name)} with (force)`);
        await admin.query(`create database ${quoteIdent(name)}`);
        await installEngine(urlFor(name), sql);
        await admin.query(`alter database ${quoteIdent(name)} with is_template true allow_connections false`);
      }
      return name;
    } finally {
      await admin.query('select pg_advisory_unlock(hashtext($1))', [name]).catch(() => {});
    }
  });
}

export interface TestDb {
  /** The database name, unique to this test attempt. */
  readonly name: string;
  /** A connection URL for this database, to hand to SDK workers and other processes. */
  readonly url: string;
  /** A small pool for ordinary queries. */
  readonly pool: pg.Pool;
  /** Runs one statement on the pool and returns its rows. */
  query<R extends pg.QueryResultRow = Record<string, unknown>>(text: string, params?: unknown[]): Promise<R[]>;
  /** Runs one statement and returns its single row, failing when there is not exactly one. */
  one<R extends pg.QueryResultRow = Record<string, unknown>>(text: string, params?: unknown[]): Promise<R>;
  /**
   * A dedicated session, for tests that need their own transaction or lock state (interleavings,
   * LISTEN). Closed automatically at teardown.
   */
  session(): Promise<pg.Client>;
}

/** Creates a fresh database from the engine template. Call `drop` when done. */
export async function createTestDb(): Promise<TestDb & { drop(): Promise<void> }> {
  const template = await ensureTemplate();
  const name = `t_${Date.now()}_${randomBytes(4).toString('hex')}`;
  await withAdmin((admin) => admin.query(`create database ${quoteIdent(name)} template ${quoteIdent(template)}`));
  const url = urlFor(name);
  const pool = new pg.Pool({ connectionString: url, max: 8 });
  const sessions = new Set<pg.Client>();

  const query = async <R extends pg.QueryResultRow>(text: string, params: unknown[] = []): Promise<R[]> =>
    (await pool.query<R>(text, params)).rows;

  return {
    name,
    url,
    pool,
    query,
    async one<R extends pg.QueryResultRow>(text: string, params: unknown[] = []): Promise<R> {
      const rows = await query<R>(text, params);
      if (rows.length !== 1) throw new Error(`expected one row, got ${rows.length}: ${text}`);
      return rows[0] as R;
    },
    async session(): Promise<pg.Client> {
      const client = new pg.Client({ connectionString: url });
      await client.connect();
      sessions.add(client);
      return client;
    },
    async drop(): Promise<void> {
      await Promise.allSettled([...sessions].map((client) => client.end()));
      await pool.end().catch(() => {});
      if (!KEEP) {
        await withAdmin((admin) => admin.query(`drop database if exists ${quoteIdent(name)} with (force)`));
      }
    },
  };
}
