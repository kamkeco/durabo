// Connection parameters with libpq's meaning (CLI Astra review 2, B1; STATUS, "Connection
// parameters resolve as libpq resolves them"). The URL's query is read as libpq reads a URI's: split
// on '&', each parameter exactly one key=value pair, %XX decoded and '+' kept as it is, ssl=true read
// as sslmode=require (libpq's JDBC compatibility), and a repeated parameter taking its last value.
// A parameter comes from the URL, else its libpq environment variable, else the default.
//
// An empty value is a value, as in libpq (CLI Astra review 3, B4): the URL's hides the variable, and
// an empty variable counts as set. What libpq then makes of it is each keyword's `empty` rule, as
// fe-connect.c and fe-secure-openssl.c read it (checked against psql 17 and 18): most mean the
// default, as if not given (an empty sslrootcert is ~/.postgresql/root.crt, an empty host libpq's
// default host, not PGHOST); some are refused (sslmode, channel_binding, connect_timeout, ...); and
// a few mean something of their own the CLI doesn't implement (sslsni, sslcompression,
// ssl_min_protocol_version, require_auth), refused like any value it doesn't implement.
//
// Every keyword libpq knows is passed to node-postgres where node-postgres resolves it the same way,
// read by the CLI itself (here, tls.ts, db.ts), without effect (GSSAPI's, which the CLI doesn't
// implement: a server asking for GSSAPI fails the connection), or refused (exit 2) unless at a
// value that is what the CLI does anyway; a keyword libpq doesn't know is refused, as libpq refuses
// it. node-postgres gets a URL holding only the parameters it resolves as libpq does, each once, at
// its last value, encoded so that it reads that value; never a repeated parameter, nor one the CLI
// reads itself, nor one of its own that libpq doesn't know (statement_timeout, ssl, ...). The
// variables node-postgres reads that aren't libpq's (PGBINARY, PGCLIENT_ENCODING, PGREPLICATION) are
// hidden from it, as libpq ignores them.

import { userInfo } from 'node:os';

import pg from 'pg';

import { usage } from './errors.ts';

/** How a keyword is handled: see the file's comment. */
type Handling = 'pass' | 'own' | 'inert' | 'refuse';

interface Keyword {
  readonly env?: string;
  readonly handling: Handling;
  /**
   * What libpq makes of an empty value: 'unset', the default, as if not given (but the URL's still
   * hides the variable); 'invalid', refused as libpq refuses it; none, a value like any other.
   */
  readonly empty?: 'unset' | 'invalid';
  /** The values accepted (refused otherwise), as what the CLI does anyway or what node-postgres can do. */
  readonly accept?: (value: string) => boolean;
  readonly accepts?: string;
  readonly fix?: string;
}

const exact = (...values: string[]): Pick<Keyword, 'accept' | 'accepts'> => ({ accept: (v) => values.includes(v), accepts: values.join(' or ') });
const UTF8 = { accept: (v: string) => ['utf8', 'unicode'].includes(v.toLowerCase().replace(/[-_]/g, '')), accepts: 'UTF8' };
const GSS = 'GSSAPI isn\'t implemented by the CLI: a server asking for it fails the connection';

/**
 * libpq's keywords (PostgreSQL 18), how the CLI handles each, and what libpq makes of an empty value
 * (psql 17 and 18: an empty keepalives, connect_timeout or SCRAM key is an invalid integer or key, an
 * empty service a service that isn't defined, an empty require_auth a requirement no method meets).
 */
const KEYWORDS: ReadonlyMap<string, Keyword> = new Map<string, Keyword>([
  ['host', { env: 'PGHOST', handling: 'pass', empty: 'unset' }],
  ['hostaddr', { env: 'PGHOSTADDR', handling: 'refuse', empty: 'unset', fix: 'give the address as host' }],
  ['port', { env: 'PGPORT', handling: 'pass', empty: 'unset' }],
  ['dbname', { env: 'PGDATABASE', handling: 'own', empty: 'unset' }],
  ['user', { env: 'PGUSER', handling: 'pass', empty: 'unset' }],
  ['password', { env: 'PGPASSWORD', handling: 'pass', empty: 'unset' }],
  ['passfile', { handling: 'refuse', empty: 'unset', fix: 'name the password file with PGPASSFILE' }],
  ['require_auth', { env: 'PGREQUIREAUTH', handling: 'refuse' }],
  ['channel_binding', { env: 'PGCHANNELBINDING', handling: 'own', empty: 'invalid' }],
  ['connect_timeout', { env: 'PGCONNECT_TIMEOUT', handling: 'own', empty: 'invalid' }],
  ['client_encoding', { env: 'PGCLIENTENCODING', handling: 'own', empty: 'unset', ...UTF8 }],
  ['options', { env: 'PGOPTIONS', handling: 'own', empty: 'unset' }],
  // An empty application_name sends none, the fallback included (db.ts). The CLI's own name is its
  // fallback, as psql's is, so the URL's fallback_application_name has no effect, as in psql.
  ['application_name', { env: 'PGAPPNAME', handling: 'own' }],
  ['fallback_application_name', { handling: 'inert' }],
  ['keepalives', { handling: 'refuse', empty: 'invalid', ...exact('1') }],
  ['keepalives_idle', { handling: 'refuse', empty: 'invalid' }],
  ['keepalives_interval', { handling: 'refuse', empty: 'invalid' }],
  ['keepalives_count', { handling: 'refuse', empty: 'invalid' }],
  ['tcp_user_timeout', { handling: 'refuse', empty: 'invalid' }],
  ['replication', { handling: 'refuse', empty: 'unset', accept: (v) => ['0', 'false', 'off', 'no'].includes(v.toLowerCase()), accepts: 'false' }],
  ['gssencmode', { env: 'PGGSSENCMODE', handling: 'refuse', empty: 'invalid', ...exact('disable') }],
  ['sslmode', { env: 'PGSSLMODE', handling: 'own', empty: 'invalid' }],
  ['sslnegotiation', { env: 'PGSSLNEGOTIATION', handling: 'refuse', empty: 'invalid', ...exact('postgres') }],
  // Empty: compression not turned off (libpq's default is 0).
  ['sslcompression', { env: 'PGSSLCOMPRESSION', handling: 'refuse', ...exact('0') }],
  ['sslcert', { env: 'PGSSLCERT', handling: 'own', empty: 'unset' }],
  ['sslkey', { env: 'PGSSLKEY', handling: 'own', empty: 'unset' }],
  ['sslkeylogfile', { handling: 'refuse', empty: 'unset' }],
  ['sslpassword', { handling: 'own', empty: 'unset' }],
  ['sslcertmode', { env: 'PGSSLCERTMODE', handling: 'refuse', empty: 'invalid', ...exact('allow') }],
  ['sslrootcert', { env: 'PGSSLROOTCERT', handling: 'own', empty: 'unset' }],
  ['sslcrl', { env: 'PGSSLCRL', handling: 'own', empty: 'unset' }],
  ['sslcrldir', { env: 'PGSSLCRLDIR', handling: 'refuse', empty: 'unset' }],
  // Empty: no SNI (libpq's default is 1).
  ['sslsni', { env: 'PGSSLSNI', handling: 'refuse', ...exact('1') }],
  ['requirepeer', { env: 'PGREQUIREPEER', handling: 'refuse', empty: 'unset' }],
  // Empty: no minimum at all (libpq's default is TLSv1.2).
  ['ssl_min_protocol_version', { env: 'PGSSLMINPROTOCOLVERSION', handling: 'refuse' }],
  ['ssl_max_protocol_version', { env: 'PGSSLMAXPROTOCOLVERSION', handling: 'refuse', empty: 'unset' }],
  ['min_protocol_version', { env: 'PGMINPROTOCOLVERSION', handling: 'refuse', empty: 'invalid', ...exact('3.0') }],
  ['max_protocol_version', { env: 'PGMAXPROTOCOLVERSION', handling: 'refuse', empty: 'invalid', ...exact('3.0', '3.2', 'latest') }],
  ['krbsrvname', { env: 'PGKRBSRVNAME', handling: 'inert', fix: GSS }],
  ['gsslib', { env: 'PGGSSLIB', handling: 'inert', fix: GSS }],
  ['gssdelegation', { env: 'PGGSSDELEGATION', handling: 'refuse', empty: 'unset', ...exact('0') }],
  ['service', { env: 'PGSERVICE', handling: 'refuse', empty: 'invalid', fix: 'put the service\'s settings in the URL' }],
  ['target_session_attrs', { env: 'PGTARGETSESSIONATTRS', handling: 'refuse', empty: 'invalid', ...exact('any') }],
  ['load_balance_hosts', { env: 'PGLOADBALANCEHOSTS', handling: 'refuse', empty: 'invalid', ...exact('disable') }],
  ['scram_client_key', { handling: 'refuse', empty: 'invalid' }],
  ['scram_server_key', { handling: 'refuse', empty: 'invalid' }],
  ['oauth_issuer', { handling: 'refuse', empty: 'unset' }],
  ['oauth_client_id', { handling: 'refuse', empty: 'unset' }],
  ['oauth_client_secret', { handling: 'refuse', empty: 'unset' }],
  ['oauth_scope', { handling: 'refuse', empty: 'unset' }],
]);

/**
 * What an empty host, port or user is: libpq's default, the variable unread, which for the CLI is
 * node-postgres's default (docs/cli.md, Connecting), given to it explicitly so that it reads neither
 * the variable nor the URL's user information. An empty password is the password file's (db.ts).
 */
function emptyDefault(keyword: string): string | undefined {
  if (keyword === 'host') return String(pg.defaults.host ?? 'localhost');
  if (keyword === 'port') return String(pg.defaults.port ?? 5432);
  if (keyword === 'user') return pg.defaults.user ?? userInfo().username;
  return undefined;
}

/** libpq's variables that are startup settings rather than keywords: the CLI doesn't send them. */
const STARTUP_VARIABLES = ['PGDATESTYLE', 'PGTZ', 'PGGEQO'];
/** node-postgres's variables that aren't libpq's. */
const NODE_POSTGRES_VARIABLES = ['PGBINARY', 'PGCLIENT_ENCODING', 'PGREPLICATION'];

const FIX = 'use the settings the CLI implements (docs/cli.md, Connecting)';

export interface Resolved {
  readonly value: string;
  /** Where it came from: "sslmode in --url", "PGSSLMODE". */
  readonly from: string;
}

export interface ConnParams {
  readonly source: string;
  /**
   * The parameter's value: the URL's last occurrence, else its variable (even empty); undefined for
   * the default, which is also what an empty value means where libpq says so (KEYWORDS' `empty`).
   */
  get(keyword: string): Resolved | undefined;
  /** The URL's parameters, each at its last value (an empty one too). */
  readonly query: ReadonlyMap<string, string>;
  /** The URL node-postgres gets; undefined without a URL (node-postgres reads the PG* variables it shares with libpq). */
  readonly url: string | undefined;
}

const UTF8_STRICT = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });

/**
 * libpq's %XX decoding, which works on bytes: an escape is its byte, and unescaped text keeps its
 * own bytes, UTF-8 as the command line gave it (CLI Astra review 3, S9: `café` is sent as caf\xc3\xa9,
 * as psql sends it, where a Latin-1 round trip made it caf\xef\xbf\xbd). '+' stays, a bad or NUL
 * escape is refused, and so are bytes that aren't UTF-8 (a %E9 alone, say), which libpq would send
 * byte for byte and node-postgres can't. Messages never show the value: it may be a password.
 */
function decode(text: string, source: string): string {
  if (/%(?![0-9a-f]{2})/i.test(text)) throw usage(`${source}: a malformed %-escape in the URL's query`, 'escape a % as %25');
  if (/%00/.test(text)) throw usage(`${source}: %00 in the URL's query, which libpq refuses`, 'remove it');
  const bytes: number[] = [];
  for (const part of text.split(/(%[0-9a-f]{2})/i)) {
    if (/^%[0-9a-f]{2}$/i.test(part)) bytes.push(Number.parseInt(part.slice(1), 16));
    else for (const byte of Buffer.from(part, 'utf8')) bytes.push(byte);
  }
  try {
    return UTF8_STRICT.decode(Uint8Array.from(bytes));
  } catch {
    throw usage(`${source}: a URL query parameter isn't UTF-8 once %-decoded: libpq would send its bytes as they are, which the CLI can't`,
      'write non-ASCII characters as they are, or escape each as the %XX of its UTF-8 bytes (é is %C3%A9)');
  }
}

/** Where the query starts, as libpq finds it: the first '?' after the user information, if any. */
function queryStart(url: string): number {
  const start = url.indexOf('://') + 3;
  let i = start;
  while (i < url.length && url[i] !== '@' && url[i] !== '/') i++;
  return url.indexOf('?', url[i] === '@' ? i + 1 : start);
}

/** The URL's query parameters, in order, as libpq reads them. */
export function queryOf(url: string, source: string): Array<[string, string]> {
  const q = queryStart(url);
  if (q < 0) return [];
  const pairs: Array<[string, string]> = [];
  const query = url.slice(q + 1);
  if (query === '') return pairs;
  for (const segment of query.replace(/&$/, '').split('&')) {
    const parts = segment.split('=');
    if (parts.length !== 2) {
      throw usage(`${source}: ${parts.length < 2 ? 'a URL query parameter without "="' : `an extra "=" in the URL query parameter ${decode(parts[0] ?? '', source)}`}, which libpq refuses`,
        'write each parameter as key=value, with a = in a value escaped as %3D');
    }
    const key = decode(parts[0] as string, source);
    const value = decode(parts[1] as string, source);
    pairs.push(key === 'ssl' && value === 'true' ? ['sslmode', 'require'] : [key, value]);
  }
  return pairs;
}

function check(keyword: string, spec: Keyword | undefined, got: Resolved): void {
  if (spec === undefined) {
    throw usage(`${got.from}: ${keyword} isn't a libpq connection parameter${keyword === 'ssl' || keyword === 'uselibpqcompat' ? ' (it is node-postgres\'s; the CLI reads libpq\'s sslmode)' : ''}, and libpq refuses it`, FIX);
  }
  if (got.value === '' && spec.empty === 'unset') return;
  if (got.value === '' && spec.empty === 'invalid') {
    throw usage(`${got.from}: ${keyword} is empty, which libpq refuses too: it reads an empty ${keyword} as given, not as the default`,
      `give ${keyword} a value, or leave it out${spec.env !== undefined ? ` (unset ${spec.env} rather than setting it empty)` : ''}`);
  }
  if (spec.accept !== undefined ? spec.accept(got.value) : spec.handling !== 'refuse') return;
  // Named, never shown: the value may be a secret (a SCRAM key, an OAuth client secret: final
  // review B3), and the CLI can't judge one it doesn't implement.
  const which = spec.accepts ? ` at the value given (it accepts ${spec.accepts})` : '';
  throw usage(`${got.from}: ${keyword} isn't implemented by the CLI${which}, and it won't connect other than as asked`, spec.fix ? `${spec.fix}; or ${FIX}` : FIX);
}

/** libpq's parameters whose values are secrets. */
const SECRET_KEYWORDS = new Set(['password', 'sslpassword', 'oauth_client_secret', 'scram_client_key', 'scram_server_key']);

/**
 * Whether a message may show `keyword`'s value (db.ts, `redact`): only for a parameter the CLI
 * implements (passed on or read itself) that isn't a secret. Not for a secret, one it refuses or
 * ignores, or one libpq doesn't know: the CLI can't judge what those hold.
 */
export function showsValue(keyword: string): boolean {
  let key = keyword;
  try {
    key = decodeURIComponent(keyword);
  } catch {
    return false;
  }
  const handling = KEYWORDS.get(key)?.handling;
  return (handling === 'pass' || handling === 'own') && !SECRET_KEYWORDS.has(key);
}

/**
 * The parameters of `url` (or of the variables alone), refused with exit 2 where libpq's meaning
 * can't be kept. Hides node-postgres's own variables from it.
 */
export function connParams(url: string | undefined, source: string, env: NodeJS.ProcessEnv = process.env): ConnParams {
  const last = new Map<string, string>();
  for (const [key, value] of url === undefined ? [] : queryOf(url, source)) {
    last.delete(key);
    last.set(key, value);
  }
  const get = (keyword: string): Resolved | undefined => {
    const spec = KEYWORDS.get(keyword);
    const value = last.get(keyword);
    const name = spec?.env;
    const got = value !== undefined ? { value, from: `${keyword} in ${source}` }
      : name !== undefined && env[name] !== undefined ? { value: env[name] as string, from: name } : undefined;
    return got?.value === '' && spec?.empty === 'unset' ? undefined : got;
  };
  for (const [keyword, value] of last) check(keyword, KEYWORDS.get(keyword), { value, from: `${keyword} in ${source}` });
  for (const [keyword, spec] of KEYWORDS) {
    const name = spec.env;
    if (name !== undefined && !last.has(keyword) && env[name] !== undefined) check(keyword, spec, { value: env[name] as string, from: name });
  }
  for (const name of STARTUP_VARIABLES) {
    if (env[name]) throw usage(`${name} is set: libpq sends it as a session setting, which the CLI doesn't`, `unset ${name}; or ${FIX}`);
  }
  for (const name of NODE_POSTGRES_VARIABLES) delete process.env[name];
  const host = get('host')?.value ?? '';
  if (host.includes(',') || (get('port')?.value ?? '').includes(',')) {
    throw usage(`${source}: several hosts or ports, which the CLI doesn't implement (it connects to one)`, 'give one host and one port');
  }
  let pgUrl: string | undefined;
  if (url !== undefined) {
    const q = queryStart(url);
    const base = q < 0 ? url : url.slice(0, q);
    const kept: string[] = [];
    for (const [keyword, value] of last) {
      if (KEYWORDS.get(keyword)?.handling !== 'pass') continue;
      const given = value === '' ? emptyDefault(keyword) : value;
      if (given !== undefined) kept.push(`${encodeURIComponent(keyword)}=${encodeURIComponent(given)}`);
    }
    pgUrl = kept.length > 0 ? `${base}?${kept.join('&')}` : base;
  }
  return { source, get, query: last, url: pgUrl };
}
