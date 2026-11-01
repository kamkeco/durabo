// Connections: settings from --url, RIPRESA_URL or the PG* variables, the TypeScript SDK's limits
// (connect, statement and query timeouts, keepalives), `hello` with the protocol this CLI speaks,
// and every statement run as an SDK-owned transaction: rerun after 40001 or 40P01, mapped to a
// CliError otherwise.

import { userInfo } from 'node:os';
import type { ConnectionOptions } from 'node:tls';

import pg from 'pg';
import { clientConfig, type Limits, owned, producerLimits, PROTOCOL } from 'ripresa/admin';

import { CliError, type Target, toCliError, usage } from './errors.ts';
import { type PassFileQuery, passwordFromFile } from './pgpass.ts';
import { fallsBack, tlsError, tlsSettings } from './tls.ts';

declare const __RIPRESA_CLI_VERSION__: string | undefined;

/** The CLI's version: package.json's, written into the bundle by build.mjs. */
export const CLI_VERSION = typeof __RIPRESA_CLI_VERSION__ === 'string' ? __RIPRESA_CLI_VERSION__ : '0.0.0-dev';

const PG_VARIABLES = ['PGHOST', 'PGHOSTADDR', 'PGPORT', 'PGDATABASE', 'PGUSER', 'PGPASSWORD', 'PGSSLMODE', 'PGSSLROOTCERT', 'PGSSLCERT', 'PGSSLKEY', 'PGOPTIONS'];

export interface Settings {
  /** Undefined: node-postgres reads the PG* variables, then its defaults. */
  readonly url: string | undefined;
  readonly source: string;
}

export function settingsFrom(flagUrl: string | undefined, env: NodeJS.ProcessEnv = process.env): Settings {
  if (flagUrl !== undefined) return { url: flagUrl, source: '--url' };
  if (env.RIPRESA_URL) return { url: env.RIPRESA_URL, source: 'RIPRESA_URL' };
  const set = PG_VARIABLES.filter((name) => env[name]);
  return { url: undefined, source: set.length > 0 ? `the PG* variables (${set.join(', ')})` : 'the defaults (no --url, RIPRESA_URL or PG* variable)' };
}

/** A URL's password, hidden, for messages. */
export function redact(text: string): string {
  return text.replace(/(postgres(?:ql)?:\/\/[^:/?#@\s]*:)[^@/?#\s]*@/gi, '$1***@').replace(/(password=)[^&\s]*/gi, '$1***');
}

export interface Hello {
  readonly min: number;
  readonly max: number;
  readonly source_hash: string | null;
  readonly test_install: boolean;
}

export class Db {
  readonly client: pg.Client;
  readonly target: Target;

  constructor(client: pg.Client, target: Target) {
    this.client = client;
    this.target = target;
  }

  /** One statement, its own transaction: rerun after 40001 or 40P01, mapped to a CliError. */
  async query<R extends pg.QueryResultRow = Record<string, unknown>>(text: string, params: unknown[] = []): Promise<R[]> {
    try {
      return (await owned(() => this.client.query<R>(text, params))).rows;
    } catch (err) {
      throw toCliError(err, this.target, 'command');
    }
  }

  async one<R extends pg.QueryResultRow = Record<string, unknown>>(text: string, params: unknown[] = []): Promise<R> {
    const rows = await this.query<R>(text, params);
    if (rows[0] === undefined) throw new CliError('internal', `expected one row from: ${text}`);
    return rows[0];
  }

  /** `hello`: the engine's protocol range, which must include this CLI's (RP002 otherwise). */
  async hello(): Promise<Hello> {
    const row = await this.one<Hello>('select min, max, source_hash, test_install from ripresa_v1.hello($1, $2::jsonb)', [
      PROTOCOL,
      JSON.stringify({ sdk: 'ripresa-cli', version: CLI_VERSION }),
    ]);
    return row;
  }

  /**
   * Ends the session: a statement in flight is cut off with the socket (node-postgres destroys it),
   * which the server notices at once when idle, or within client_connection_check_interval while
   * it runs. Returns what failed, if anything, for the caller to add to its own error.
   */
  async close(): Promise<unknown> {
    try {
      await this.client.end();
      return undefined;
    } catch (error) {
      return error;
    }
  }
}

export interface ConnectOptions {
  readonly limits?: Limits;
  readonly applicationName?: string;
}

/**
 * Every session the CLI opens runs at READ COMMITTED, whatever the role's or the database's default
 * (STATUS, "SDKs run their own engine connections at READ COMMITTED"): engine calls are designed and
 * proven there, and put_queue refuses changes to per-key settings at REPEATABLE READ and
 * SERIALIZABLE. It goes in the startup options after the URL's own `options` (or PGOPTIONS), so it
 * wins over them, as on the Python SDK's listener.
 */
export const READ_COMMITTED = '-c default_transaction_isolation=read\\ committed';

/**
 * node-postgres reads any other string as a path on host "base" (a keyword=value string becomes a
 * database name, password and all), so only URLs reach it. The value isn't shown: it may hold a
 * password.
 */
function checkUrl(settings: Settings): void {
  if (settings.url !== undefined && !/^postgres(?:ql)?:\/\//i.test(settings.url)) {
    throw usage(`${settings.source} isn't a PostgreSQL URL: it must start with postgresql:// or postgres://`,
      'write it as postgresql://user:password@host:5432/database (keyword=value connection strings aren\'t accepted)');
  }
}

/**
 * A pg.Client for the settings, not yet connected, encrypted with `ssl`'s TLS options or not at all;
 * `url` is the settings' URL without the TLS parameters (tls.ts). A URL node-postgres can't read is
 * a usage error.
 */
export function newClient(settings: Settings, options: ConnectOptions, ssl: false | ConnectionOptions, url: string | undefined): { client: pg.Client; target: Target } {
  checkUrl(settings);
  let client: pg.Client;
  try {
    client = new pg.Client({ ...clientConfig(url ?? '', options.limits ?? producerLimits(), options.applicationName ?? 'ripresa-cli'), ssl });
  } catch (err) {
    throw usage(`${settings.source}: not a PostgreSQL URL (${err instanceof Error ? err.message : String(err)})`,
      'write it as postgresql://user:password@host:5432/database');
  }
  // node-postgres resolved `options` from the URL, else PGOPTIONS; it sends them at connect.
  const params = (client as unknown as { connectionParameters: { options?: string } }).connectionParameters;
  params.options = params.options ? `${params.options} ${READ_COMMITTED}` : READ_COMMITTED;
  // A connection that fails later must not crash the process: the pending query reports it.
  client.on('error', () => undefined);
  // No password of its own (the URL's, or PGPASSWORD): the password file, read by pgpass.ts, which
  // reports its problems through the CLI's output, rather than by node-postgres's pgpass module.
  const auth = client as unknown as { password: unknown };
  if (auth.password === null || auth.password === undefined) auth.password = (params: PassFileQuery) => passwordFromFile(params);
  const host = String(client.host ?? 'localhost');
  const where = host.startsWith('/') ? `socket ${host}/.s.PGSQL.${client.port}` : `${host}:${client.port}`;
  const target: Target = {
    description: `${where}, database ${client.database ?? '?'}, user ${client.user ?? '?'}`,
    role: String(client.user ?? '?'),
    source: settings.source,
  };
  return { client, target };
}

/**
 * Connects with libpq's TLS semantics (tls.ts): the attempts the mode makes, in order, the next one
 * only when the one before failed as libpq would go on from; plaintext alone over a Unix-domain
 * socket. The last failure is reported, a failure of TLS itself with the mode that asked for it.
 */
export async function connect(settings: Settings, options: ConnectOptions = {}): Promise<Db> {
  checkUrl(settings);
  const tls = tlsSettings(settings.url, settings.source);
  let attempts = tls.attempts;
  let failure: { err: unknown; target: Target; host: string } | undefined;
  for (let i = 0; i < attempts.length; i++) {
    let encrypted = attempts[i] as boolean;
    let made = newClient(settings, options, encrypted ? { ...tls.options } : false, tls.url);
    const host = String(made.client.host ?? 'localhost');
    if (host.startsWith('/')) {
      // libpq uses no TLS over a Unix-domain socket.
      attempts = [false];
      if (encrypted) made = newClient(settings, options, false, tls.url);
      encrypted = false;
    } else if (encrypted && tls.verify === 'full') {
      // The name the certificate must carry; node-postgres gives SNI only a name, never an address.
      (made.client as unknown as { connectionParameters: { ssl: ConnectionOptions } }).connectionParameters.ssl.host = host;
    }
    try {
      await made.client.connect();
      return new Db(made.client, made.target);
    } catch (err) {
      await made.client.end().catch(() => undefined);
      failure = { err, target: made.target, host };
      if (!fallsBack(tls, encrypted, err)) break;
    }
  }
  const { err, target, host } = failure as { err: unknown; target: Target; host: string };
  throw tlsError(err, tls, ` at ${target.description}`, host) ?? toCliError(err, target, 'connect');
}

/** Who an administrative action is for, unless --on-behalf-of says: RIPRESA_ON_BEHALF_OF, else the OS user. */
export function defaultOnBehalfOf(env: NodeJS.ProcessEnv = process.env): string | undefined {
  if (env.RIPRESA_ON_BEHALF_OF) return env.RIPRESA_ON_BEHALF_OF;
  try {
    const name = userInfo().username;
    return name ? name : undefined;
  } catch {
    return undefined;
  }
}
