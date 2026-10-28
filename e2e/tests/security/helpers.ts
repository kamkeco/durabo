// Helpers for the security tests: deployment roles, and scratch databases where the engine is
// installed by a role of its own.
//
// Roles are cluster-wide and every worktree shares the server, so each role a test creates is
// named after its database (t_<ms>_<hex>_<suffix>) and dropped when the test ends, pass or fail.
// Roles left by a crashed run are dropped by the next test that creates roles, once their
// database is gone.

import { randomBytes } from 'node:crypto';

import pg from 'pg';

import { ADMIN_URL, engineSql, urlFor } from '../../fixtures/db.ts';
import type { TestDb } from '../../fixtures/index.ts';

export interface PgError {
  code?: string;
  message?: string;
  detail?: string;
  hint?: string;
  where?: string;
}

/** Resolves to the error a statement raised, or null when it succeeded. */
export async function sqlError(run: Promise<unknown>): Promise<PgError | null> {
  return run.then(
    () => null,
    (err: PgError) => err,
  );
}

export function quoteIdent(name: string): string {
  return `"${name.replaceAll('"', '""')}"`;
}

async function withAdmin<T>(fn: (admin: pg.Client) => Promise<T>): Promise<T> {
  const admin = new pg.Client({ connectionString: ADMIN_URL, application_name: 'ripresa-e2e-security' });
  admin.on('error', () => {});
  await admin.connect();
  try {
    return await fn(admin);
  } finally {
    await admin.end().catch(() => {});
  }
}

/** Drops roles of earlier runs whose database no longer exists. */
async function dropOrphanRoles(admin: pg.Client): Promise<void> {
  const { rows } = await admin.query<{ rolname: string }>(
    `select r.rolname from pg_roles r
      where r.rolname ~ '^t_[0-9]{13}_[0-9a-f]+_[a-z_]+$'
        and not exists (select 1 from pg_database d where starts_with(r.rolname, d.datname || '_'))
        and to_timestamp(substring(r.rolname from 3 for 13)::bigint / 1000.0) < now() - interval '10 minutes'`,
  );
  for (const { rolname } of rows) {
    await admin.query(`drop role if exists ${quoteIdent(rolname)}`).catch(() => {});
  }
}

/**
 * Creates NOLOGIN roles named `<database>_<suffix>`, runs `fn`, then drops them with whatever was
 * granted to them in `database` (DROP OWNED there first), even when `fn` fails.
 */
export async function withRoles<T>(
  database: { name: string; directUrl: string },
  suffixes: readonly string[],
  fn: (roles: Record<string, string>) => Promise<T>,
): Promise<T> {
  const roles = Object.fromEntries(suffixes.map((s) => [s, `${database.name}_${s}`]));
  await withAdmin(async (admin) => {
    await dropOrphanRoles(admin);
    for (const name of Object.values(roles)) await admin.query(`create role ${quoteIdent(name)} nologin`);
  });
  try {
    return await fn(roles);
  } finally {
    const client = new pg.Client({ connectionString: database.directUrl });
    client.on('error', () => {});
    await client.connect().catch(() => {});
    for (const name of Object.values(roles)) {
      await client.query(`drop owned by ${quoteIdent(name)}`).catch(() => {});
    }
    await client.end().catch(() => {});
    await withAdmin(async (admin) => {
      for (const name of Object.values(roles)) await admin.query(`drop role if exists ${quoteIdent(name)}`).catch(() => {});
    });
  }
}

/** A database of its own, owned by a new non-superuser role that installs the engine. */
export interface Scratch {
  readonly name: string;
  readonly directUrl: string;
  readonly owner: string;
  /** Installs sql/ripresa as the owner in one transaction, with these install settings. */
  install(settings?: Record<string, string>): Promise<void>;
  /** A session as the test role (a superuser); `asOwner` switches it to the owner role. */
  session(asOwner?: boolean): Promise<pg.Client>;
  drop(): Promise<void>;
}

export async function createScratch(): Promise<Scratch> {
  const name = `t_${Date.now()}_${randomBytes(4).toString('hex')}`;
  const owner = `${name}_owner`;
  const directUrl = urlFor(name);
  await withAdmin(async (admin) => {
    await dropOrphanRoles(admin);
    await admin.query(`create role ${quoteIdent(owner)} nologin`);
    await admin.query(`create database ${quoteIdent(name)} owner ${quoteIdent(owner)}`);
  });
  const clients: pg.Client[] = [];
  const session = async (asOwner = false): Promise<pg.Client> => {
    const client = new pg.Client({ connectionString: directUrl, application_name: 'ripresa-e2e-scratch' });
    client.on('error', () => {});
    await client.connect();
    clients.push(client);
    if (asOwner) await client.query(`set role ${quoteIdent(owner)}`);
    return client;
  };
  return {
    name,
    directUrl,
    owner,
    session,
    async install(settings = {}) {
      const client = await session(true);
      try {
        await client.query('begin');
        for (const [key, value] of Object.entries(settings)) {
          await client.query('select set_config($1, $2, true)', [key, value]);
        }
        for (const file of engineSql().files) {
          try {
            await client.query(file.text);
          } catch (error) {
            throw Object.assign(error as Error, { file: file.name });
          }
        }
        await client.query('commit');
      } catch (error) {
        await client.query('rollback').catch(() => {});
        throw error;
      }
    },
    async drop() {
      await Promise.allSettled(clients.map((c) => c.end()));
      await withAdmin(async (admin) => {
        await admin.query(`drop database if exists ${quoteIdent(name)} with (force)`);
        await admin.query(`drop role if exists ${quoteIdent(owner)}`);
      });
    },
  };
}

/** Runs `fn` with a scratch database, dropped afterwards (with its owner role) even on failure. */
export async function withScratch<T>(fn: (scratch: Scratch) => Promise<T>): Promise<T> {
  const scratch = await createScratch();
  try {
    return await fn(scratch);
  } finally {
    await scratch.drop();
  }
}

/** The database's notifications so far: channel and payload, in arrival order. */
export function collectNotifications(client: pg.Client): { channel: string; payload: string }[] {
  const seen: { channel: string; payload: string }[] = [];
  client.on('notification', (n) => seen.push({ channel: n.channel, payload: n.payload ?? '' }));
  return seen;
}

export type { TestDb };
