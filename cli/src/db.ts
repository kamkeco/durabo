// Connections: settings from --url, RIPRESA_URL or the PG* variables, the TypeScript SDK's limits
// (connect, statement and query timeouts, keepalives), `hello` with the protocol this CLI speaks,
// and every statement run as an SDK-owned transaction: rerun after 40001 or 40P01, mapped to a
// CliError otherwise.

import { userInfo } from 'node:os';
import type { ConnectionOptions } from 'node:tls';

import pg from 'pg';
import { clientConfig, type Limits, owned, producerLimits, PROTOCOL } from 'ripresa/admin';

import { CliError, type Target, toCliError, usage } from './errors.ts';
import { type ConnParams, connParams, showsValue } from './params.ts';
import { type PassFileQuery, passwordFromFile } from './pgpass.ts';
import { BINDING_REFUSED, BINDING_UNENFORCEABLE, fallsBack, type Tls, tlsError, tlsSettings } from './tls.ts';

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

/** A query parameter of a URL in a message, its value hidden unless `showsValue` allows it. */
function redactPair(pair: string): string {
  const i = pair.indexOf('=');
  return i < 0 || showsValue(pair.slice(0, i)) ? pair : `${pair.slice(0, i)}=***`;
}

/**
 * Secrets, hidden, for every message, warning and --json error the CLI prints (main.ts): a URL's
 * password; in a URL's query, every value but those of the parameters the CLI implements that aren't
 * secrets (params.ts, `showsValue`: libpq's secrets, and any parameter the CLI refuses or doesn't
 * know, whose value it can't judge); and any password, sslpassword, oauth_client_secret or SCRAM key
 * written as keyword=value. A defence in depth: no message is built with an option's value.
 */
export function redact(text: string): string {
  return text
    .replace(/(postgres(?:ql)?:\/\/[^:/?#@\s]*:)[^@/?#\s]*@/gi, '$1***@')
    .replace(/(postgres(?:ql)?:\/\/[^?#\s]*\?)([^#\s]*)/gi, (_, head: string, query: string) => `${head}${query.split('&').map(redactPair).join('&')}`)
    .replace(/((?:password|oauth_client_secret|scram_client_key|scram_server_key)=)[^&\s]*/gi, '$1***');
}

export interface Hello {
  readonly min: number;
  readonly max: number;
  readonly source_hash: string | null;
  readonly test_install: boolean;
}

/** What a stop (stop.ts) gets from a session it halts. */
export interface Halted {
  /** The session's backend pid, from the server's BackendKeyData. */
  readonly pid: number | null;
  /** The program's calls in flight when it was halted, settled; undefined when none was. */
  readonly inFlight: Promise<unknown> | undefined;
}

export class Db {
  readonly client: pg.Client;
  readonly target: Target;
  /** What a stop runs on this session after ROLLBACK: migrate_unlock() on a migration's. */
  readonly onStop: string | undefined;
  readonly #raw: (text: string, values?: unknown[]) => Promise<pg.QueryResult>;
  readonly #pending = new Set<Promise<unknown>>();
  #halted = false;

  constructor(client: pg.Client, target: Target, onStop?: string) {
    this.client = client;
    this.target = target;
    this.onStop = onStop;
    const raw = client.query.bind(client) as (...args: unknown[]) => unknown;
    this.#raw = (text, values) => raw(text, values ?? []) as Promise<pg.QueryResult>;
    // Every call of the program goes through here: tracked while in flight, so a signal knows
    // whether a statement runs, and refused once a signal has halted the session, so nothing the
    // program does after it (a step's report, a retry) reaches the server.
    (client as unknown as { query: (...args: unknown[]) => unknown }).query = (...args: unknown[]) => {
      if (this.#halted) return Promise.reject(new CliError('interrupted', 'the command was stopped by a signal'));
      const result = raw(...args);
      if (result instanceof Promise) {
        this.#pending.add(result);
        const settle = (): void => {
          this.#pending.delete(result);
        };
        result.then(settle, settle);
      }
      return result;
    };
  }

  /** For a stop: the program's calls are refused from now on; the pid, and what was in flight. */
  halt(): Halted {
    this.#halted = true;
    const pending = [...this.#pending];
    const pid = (this.client as unknown as { processID: number | null }).processID;
    return { pid: typeof pid === 'number' ? pid : null, inFlight: pending.length === 0 ? undefined : Promise.allSettled(pending) };
  }

  /** A stop's own statement, on a halted session. */
  stopQuery(text: string, values: unknown[] = []): Promise<pg.QueryResult> {
    return this.#raw(text, values);
  }

  /** Ends the connection, for a stop: once the server has ended the session when idle, at once otherwise. */
  async end(): Promise<void> {
    await this.client.end().catch(() => undefined);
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
   * Ends the session. On an idle session the close is synchronous: the server closes the socket
   * once the backend has exited, its locks released. A statement in flight is cut off with the
   * socket (node-postgres destroys it), which the server notices only within
   * client_connection_check_interval; a signal's stop (stop.ts) cancels it first instead, and once
   * a stop has halted the session, closing it is the stop's alone. Returns what failed, if
   * anything, for the caller to add to its own error.
   */
  async close(): Promise<unknown> {
    if (this.#halted) return undefined;
    try {
      await this.client.end();
      return undefined;
    } catch (error) {
      return error;
    }
  }

  /**
   * Statements in one transaction, BEGIN to COMMIT, rolled back on any error (a CliError the
   * statements' caller throws included); rerun whole after 40001 or 40P01, mapped to a CliError.
   */
  async transaction<T>(run: (q: TxQuery) => Promise<T>): Promise<T> {
    const q: TxQuery = async (text, params = []) => (await this.client.query(text, params)).rows;
    try {
      return await owned(async () => {
        await this.client.query('begin');
        try {
          const result = await run(q);
          await this.client.query('commit');
          return result;
        } catch (err) {
          await this.client.query('rollback').catch(() => undefined);
          throw err;
        }
      });
    } catch (err) {
      throw toCliError(err, this.target, 'command');
    }
  }
}

/** A statement inside Db.transaction: its rows. */
export type TxQuery = <R extends pg.QueryResultRow = Record<string, unknown>>(text: string, params?: unknown[]) => Promise<R[]>;

export interface ConnectOptions {
  readonly limits?: Limits;
  readonly applicationName?: string;
  /** What a signal's stop runs on the session after ROLLBACK (Db.onStop). */
  readonly onStop?: string;
  /** limits.connectMs is a bound the URL's connect_timeout may shorten, never lengthen (a stop's). */
  readonly connectBound?: boolean;
}

/**
 * Every session the CLI opens runs at READ COMMITTED, whatever the role's or the database's default
 * (STATUS, "SDKs run their own engine connections at READ COMMITTED"): engine calls are designed and
 * proven there, and put_queue refuses changes to per-key settings at REPEATABLE READ and
 * SERIALIZABLE. It goes in the startup options after the URL's own `options` (or PGOPTIONS), so it
 * wins over them, as on the Python SDK's listener.
 */
export const READ_COMMITTED = '-c default_transaction_isolation=read\\ committed';

/** node-postgres decodes text as UTF-8 and never sends client_encoding: the CLI asks for UTF8 in the startup options. */
export const CLIENT_ENCODING = '-c client_encoding=UTF8';

/** libpq's connect_timeout, in ms: 0 for none (zero or negative), at least 2 s; undefined when not given. */
function connectTimeout(params: ConnParams): number | undefined {
  const got = params.get('connect_timeout');
  if (got === undefined) return undefined;
  if (!/^\s*[-+]?\d+\s*$/.test(got.value)) throw usage(`${got.from}: the connect_timeout given isn't an integer number of seconds`, 'give connect_timeout in whole seconds (0 for no limit)');
  const seconds = Number.parseInt(got.value, 10);
  return seconds <= 0 ? 0 : Math.max(2, seconds) * 1000;
}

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
export function newClient(settings: Settings, options: ConnectOptions, ssl: false | ConnectionOptions, conn: ConnParams, binding: Tls['channelBinding'] = 'prefer'): { client: pg.Client; target: Target } {
  checkUrl(settings);
  const limits = options.limits ?? producerLimits();
  const timeout = connectTimeout(conn);
  const connectMs = timeout === undefined ? limits.connectMs : !options.connectBound ? timeout : timeout === 0 ? limits.connectMs : Math.min(timeout, limits.connectMs);
  let client: pg.Client;
  try {
    // Channel binding over TLS unless disabled, as libpq's prefer (B2); over plaintext there is nothing to bind to.
    client = new pg.Client({ ...clientConfig(conn.url ?? '', { ...limits, connectMs }, options.applicationName ?? 'ripresa-cli'), ssl, enableChannelBinding: ssl !== false && binding !== 'disable' });
  } catch (err) {
    throw usage(`${settings.source}: not a PostgreSQL URL (${err instanceof Error ? err.message : String(err)})`,
      'write it as postgresql://user:password@host:5432/database');
  }
  // What node-postgres can't resolve as libpq does, set here (params.ts): the options, from the
  // URL's last `options` (an empty one is none), else PGOPTIONS, sent at connect with the CLI's own
  // after them, so those win; the URL's dbname over its path; application_name, from the URL, else
  // PGAPPNAME, else the CLI's own name, its fallback as psql's is (an empty one sends none, the
  // fallback included, as in libpq: CLI Astra review 3, B4).
  const params = (client as unknown as { connectionParameters: { options?: string; database?: string; user?: string; application_name?: string; fallback_application_name?: string | undefined } }).connectionParameters;
  const app = conn.get('application_name');
  params.application_name = app === undefined ? options.applicationName ?? 'ripresa-cli' : app.value;
  params.fallback_application_name = undefined;
  const own = conn.get('options')?.value;
  params.options = `${own ? `${own} ` : ''}${READ_COMMITTED} ${CLIENT_ENCODING}`;
  const dbname = conn.query.get('dbname');
  if (dbname !== undefined) {
    // An empty one is libpq's default, the user's name.
    const database = dbname === '' ? String(params.user ?? '') : dbname;
    params.database = database;
    (client as unknown as { database: string }).database = database;
  }
  // A connection that fails later must not crash the process: the pending query reports it.
  client.on('error', () => undefined);
  // No password of its own (the URL's, or PGPASSWORD): the password file, read by pgpass.ts, which
  // reports its problems through the CLI's output, rather than by node-postgres's pgpass module.
  // An empty password parameter is libpq's none, so the file's, PGPASSWORD and the URL's user
  // information unread; an empty passfile parameter libpq's default file, PGPASSFILE unread (B4).
  const auth = client as unknown as { password: unknown };
  const noPassword = conn.query.get('password') === '';
  const fileEnv: NodeJS.ProcessEnv = { ...process.env, ...(noPassword ? { PGPASSWORD: undefined } : {}), ...(conn.query.get('passfile') === '' ? { PGPASSFILE: undefined } : {}) };
  if (noPassword || auth.password === null || auth.password === undefined) auth.password = (params: PassFileQuery) => passwordFromFile(params, fileEnv);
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
 * The private node-postgres handlers channel_binding=require replaces, each with the connection
 * event pg's Client._attachListeners binds it to when connect() starts. A node-postgres upgrade must
 * never leave one of these requests to a handler no longer replaced (CLI Astra review 3, S13): each
 * name must be a function before it is replaced, and its event's one listener, bound, once
 * connect() attached them, or the connection fails before anything is sent.
 */
const HOOKS = {
  _handleAuthCleartextPassword: 'authenticationCleartextPassword',
  _handleAuthMD5Password: 'authenticationMD5Password',
  _handleAuthSASL: 'authenticationSASL',
  _handleAuthSASLFinal: 'authenticationSASLFinal',
} as const;
type Hook = keyof typeof HOOKS;

/** A replacement's name, which the listener bound to it carries as "bound <name>". */
const hookName = (name: Hook): string => `ripresa channel_binding=require ${name}`;

interface BindingGuard {
  /** Fails the connection unless each event's listener is its replacement: right after connect() is called. */
  attached(): void;
  /** Whether a SCRAM-SHA-256-PLUS exchange finished, its server signature verified. */
  bound(): boolean;
}

/**
 * channel_binding=require, as libpq's check_expected_areq (CLI Astra review 2, B2): a password
 * request (cleartext or MD5) is refused before any password is sent, SASL without
 * SCRAM-SHA-256-PLUS on a TLS connection before the exchange starts, and AuthenticationOk unless a
 * SCRAM-SHA-256-PLUS exchange finished first, its server signature verified (trust, cert, ...).
 * Each refusal fails the connection before the CLI runs anything on it; connect() checks bound()
 * again once connected. A handler to replace that is missing throws here (BINDING_UNENFORCEABLE).
 */
function requireBinding(client: pg.Client, encrypted: boolean): BindingGuard {
  type Handler = (msg: { mechanisms?: string[] }) => void;
  const c = client as unknown as Record<Hook, Handler | undefined> & {
    saslSession: { mechanism: string } | null;
    connection: {
      emit(event: 'error', err: Error): void;
      once(event: 'authenticationOk', fn: () => void): void;
      listeners(event: string): Array<{ readonly name: string }>;
      stream: { destroy(): void };
    };
  };
  const unenforceable = (message: string): Error => Object.assign(new Error(message), { code: BINDING_UNENFORCEABLE });
  // Each handler replaced must be there, a function, before it is replaced (S13).
  const absent = (Object.keys(HOOKS) as Hook[]).filter((name) => typeof c[name] !== 'function');
  if (absent.length > 0) throw unenforceable(`node-postgres has no ${absent.map((name) => `${name} function`).join(', ')} to replace`);
  const original = (name: Hook): Handler => (c[name] as Handler).bind(client);
  const hook = (name: Hook, fn: Handler): void => {
    c[name] = Object.defineProperty(fn, 'name', { value: hookName(name) });
  };
  const refuse = (message: string): void => {
    c.connection.emit('error', Object.assign(new Error(message), { code: BINDING_REFUSED }));
  };
  const unsupported = (): void => refuse('channel binding required but not supported by the server\'s authentication request');
  hook('_handleAuthCleartextPassword', () => unsupported());
  hook('_handleAuthMD5Password', () => unsupported());
  const sasl = original('_handleAuthSASL');
  hook('_handleAuthSASL', (msg) => {
    if (encrypted && (msg.mechanisms ?? []).includes('SCRAM-SHA-256-PLUS')) sasl(msg);
    else refuse('channel binding is required, but the server did not offer an authentication method that supports channel binding');
  });
  let bound = false;
  const final = original('_handleAuthSASLFinal');
  hook('_handleAuthSASLFinal', (msg) => {
    const plus = c.saslSession?.mechanism === 'SCRAM-SHA-256-PLUS';
    final(msg);
    // finalizeSession verified the server's signature when it cleared the session.
    bound = plus && c.saslSession === null;
  });
  c.connection.once('authenticationOk', () => {
    if (!bound) refuse('channel binding required, but the server authenticated the client without channel binding');
  });
  return {
    attached: () => {
      // Each event's one listener must be its replacement, bound: what pg calls for that request (S13).
      const unheard = (Object.entries(HOOKS) as Array<[Hook, string]>).filter(([name, event]) => {
        const heard = c.connection.listeners(event);
        return heard.length !== 1 || heard[0]?.name !== `bound ${hookName(name)}`;
      });
      if (unheard.length === 0) return;
      // The socket is still connecting: closed now, it carries nothing.
      c.connection.stream.destroy();
      c.connection.emit('error', unenforceable(`node-postgres's connection doesn't call the CLI's replacement for ${unheard.map(([name, event]) => `${event} (${name})`).join(', ')}`));
    },
    bound: () => bound,
  };
}

/**
 * Connects with libpq's TLS semantics (tls.ts): the attempts the mode makes, in order, the next one
 * only when the one before failed as libpq would go on from; plaintext alone over a Unix-domain
 * socket. The last failure is reported, a failure of TLS itself with the mode that asked for it.
 */
export async function connect(settings: Settings, options: ConnectOptions = {}): Promise<Db> {
  checkUrl(settings);
  const conn = connParams(settings.url, settings.source);
  const tls = tlsSettings(conn);
  let attempts = tls.attempts;
  let failure: { err: unknown; target: Target; host: string } | undefined;
  for (let i = 0; i < attempts.length; i++) {
    let encrypted = attempts[i] as boolean;
    let made = newClient(settings, options, encrypted ? { ...tls.options } : false, conn, tls.channelBinding);
    const host = String(made.client.host ?? 'localhost');
    if (host.startsWith('/')) {
      // libpq uses no TLS over a Unix-domain socket.
      attempts = [false];
      if (encrypted) made = newClient(settings, options, false, conn, tls.channelBinding);
      encrypted = false;
    } else if (encrypted && tls.verify === 'full') {
      // The name the certificate must carry; node-postgres gives SNI only a name, never an address.
      (made.client as unknown as { connectionParameters: { ssl: ConnectionOptions } }).connectionParameters.ssl.host = host;
    }
    try {
      const guard = tls.channelBinding === 'require' ? requireBinding(made.client, encrypted) : undefined;
      const connecting = made.client.connect();
      // Awaited below; should a check fail first, never an unhandled rejection.
      connecting.catch(() => undefined);
      // connect() attached node-postgres's listeners and nothing was read yet: they must call the replacements.
      guard?.attached();
      await connecting;
      // Authenticated without a verified SCRAM-SHA-256-PLUS exchange, should AuthenticationOk's refusal not have come.
      if (guard !== undefined && !guard.bound()) {
        throw Object.assign(new Error('channel binding required, but the server authenticated the client without channel binding'), { code: BINDING_REFUSED });
      }
      return new Db(made.client, made.target, options.onStop);
    } catch (err) {
      await made.client.end().catch(() => undefined);
      failure = { err, target: made.target, host };
      if (!fallsBack(tls, encrypted, err)) break;
    }
  }
  const { err, target, host } = failure as { err: unknown; target: Target; host: string };
  if ((err as { code?: unknown }).code === BINDING_REFUSED) {
    throw new CliError('connection', `${(err as Error).message} at ${target.description}, and channel_binding=require (${tls.bindingSource}) refuses that`,
      'have the server authenticate this role with scram-sha-256 over TLS (pg_hba.conf, a SCRAM password), which binds the session to its certificate; or connect with channel_binding=prefer');
  }
  if ((err as { code?: unknown }).code === BINDING_UNENFORCEABLE) {
    throw new CliError('connection', `channel_binding=require (${tls.bindingSource}) can't be enforced by this CLI: ${(err as Error).message}; nothing was sent to ${target.description}`,
      'this CLI was built with a node-postgres whose authentication handlers it doesn\'t know: use a released ripresa CLI (`ripresa version` names this one), or connect with channel_binding=prefer, which needs none of them');
  }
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
