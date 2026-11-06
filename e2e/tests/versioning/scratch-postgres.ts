// A short-lived PostgreSQL primary of the test's own, for scripts/dev-standby.sh's tests (E11 engine
// round 1b review, B1): initdb into a directory under /tmp, user ripresa with password ripresa, a
// pg_hba.conf that takes ordinary and replication connections from 127.0.0.1 by SCRAM, started on a
// free port with pg_ctl, stopped and removed at the end. Its backup takes seconds, and nothing the
// script does to it reaches the shared servers.
//
// Modelled on ws/cli's e2e/tests/cli/tls-server.ts, which isn't in main yet: once both are, the two
// can share one helper. The binaries: RIPRESA_PG_BIN (as scripts/dev-standby.sh takes them), then
// RIPRESA_E2E_PG_BIN, then Homebrew's and Debian's places.

import { execFileSync } from 'node:child_process';
import { existsSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:net';
import { join } from 'node:path';

import pg from 'pg';

/** The binaries the script and the scratch primary need. */
const NEEDED = ['initdb', 'pg_ctl', 'pg_basebackup', 'psql'];

const hasPg = (d: string | undefined): d is string => d !== undefined && d !== '' && NEEDED.every((b) => existsSync(join(d, b)));

/**
 * A directory with initdb, pg_ctl, pg_basebackup and psql, or undefined: RIPRESA_PG_BIN when set,
 * else RIPRESA_E2E_PG_BIN when set (a directory given without them isn't replaced by another), else
 * Homebrew's and Debian's places, 17 first.
 */
export function pgBin(): string | undefined {
  for (const name of ['RIPRESA_PG_BIN', 'RIPRESA_E2E_PG_BIN']) {
    const given = process.env[name];
    if (given) return hasPg(given) ? given : undefined;
  }
  const candidates: string[] = [];
  for (const v of ['17', '18', '16', '15']) candidates.push(`/opt/homebrew/opt/postgresql@${v}/bin`, `/usr/local/opt/postgresql@${v}/bin`, `/usr/lib/postgresql/${v}/bin`);
  return candidates.find(hasPg);
}

export async function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const server = createServer();
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => {
      const port = (server.address() as { port: number }).port;
      server.close(() => resolve(port));
    });
  });
}

export interface ScratchPrimary {
  readonly port: number;
  /** Its directory under /tmp: the data directory is `data` in it, and its socket is here. */
  readonly dir: string;
  /** Runs SQL as ripresa, over the socket. */
  sql<R extends pg.QueryResultRow = Record<string, unknown>>(text: string, values?: unknown[]): Promise<R[]>;
  stop(): void;
}

export async function startScratchPrimary(bin: string): Promise<ScratchPrimary> {
  // Under /tmp: the socket's path must stay short.
  const dir = mkdtempSync('/tmp/ripresa-standby-');
  const data = join(dir, 'data');
  const port = await freePort();
  let started = false;
  const stop = (): void => {
    if (started) {
      try {
        execFileSync(join(bin, 'pg_ctl'), ['-D', data, '-m', 'immediate', '-w', 'stop'], { stdio: 'pipe' });
      } catch {
        // Already gone.
      }
      started = false;
    }
    rmSync(dir, { recursive: true, force: true });
  };
  try {
    writeFileSync(join(dir, 'password'), 'ripresa\n');
    execFileSync(join(bin, 'initdb'), ['-D', data, '-U', 'ripresa', `--pwfile=${join(dir, 'password')}`, '--auth-local=trust', '--auth-host=scram-sha-256', '-E', 'UTF8', '--no-sync'], { stdio: 'pipe' });
    writeFileSync(join(data, 'postgresql.auto.conf'), [
      `port = ${port}`, "listen_addresses = '127.0.0.1'", `unix_socket_directories = '${dir}'`,
      'fsync = off', 'shared_buffers = 16MB', 'max_connections = 20', 'max_wal_senders = 5', 'wal_level = replica', '',
    ].join('\n'));
    writeFileSync(join(data, 'pg_hba.conf'), [
      'local all all trust',
      'host all ripresa 127.0.0.1/32 scram-sha-256',
      'host replication ripresa 127.0.0.1/32 scram-sha-256', '',
    ].join('\n'));
    execFileSync(join(bin, 'pg_ctl'), ['-D', data, '-l', join(dir, 'server.log'), '-w', '-t', '60', 'start'], { stdio: 'pipe' });
    started = true;
    const sql = async <R extends pg.QueryResultRow>(text: string, values: unknown[] = []): Promise<R[]> => {
      const client = new pg.Client({ host: dir, port, user: 'ripresa', database: 'postgres' });
      await client.connect();
      try {
        return (await client.query<R>(text, values)).rows;
      } finally {
        await client.end();
      }
    };
    return { port, dir, sql, stop };
  } catch (err) {
    stop();
    throw err;
  }
}
