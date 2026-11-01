// Connection parameters with libpq's meaning (CLI Astra review 2, B1; STATUS, "Connection
// parameters resolve as libpq resolves them"). The URL's query is read as libpq reads a URI's: split
// on '&', each parameter exactly one key=value pair, %XX decoded and '+' kept as it is, ssl=true read
// as sslmode=require (libpq's JDBC compatibility), and a repeated parameter taking its last value.
// A parameter comes from the URL, else its libpq environment variable, else the default.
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

import { usage } from './errors.ts';

/** How a keyword is handled: see the file's comment. */
type Handling = 'pass' | 'own' | 'inert' | 'refuse';

interface Keyword {
  readonly env?: string;
  readonly handling: Handling;
  /** The values accepted (refused otherwise), as what the CLI does anyway or what node-postgres can do. */
  readonly accept?: (value: string) => boolean;
  readonly accepts?: string;
  readonly fix?: string;
}

const exact = (...values: string[]): Pick<Keyword, 'accept' | 'accepts'> => ({ accept: (v) => values.includes(v), accepts: values.join(' or ') });
const UTF8 = { accept: (v: string) => ['utf8', 'unicode'].includes(v.toLowerCase().replace(/[-_]/g, '')), accepts: 'UTF8' };
const GSS = 'GSSAPI isn\'t implemented by the CLI: a server asking for it fails the connection';

/** libpq's keywords (PostgreSQL 18), and how the CLI handles each. */
const KEYWORDS: ReadonlyMap<string, Keyword> = new Map<string, Keyword>([
  ['host', { env: 'PGHOST', handling: 'pass' }],
  ['hostaddr', { env: 'PGHOSTADDR', handling: 'refuse', fix: 'give the address as host' }],
  ['port', { env: 'PGPORT', handling: 'pass' }],
  ['dbname', { env: 'PGDATABASE', handling: 'own' }],
  ['user', { env: 'PGUSER', handling: 'pass' }],
  ['password', { env: 'PGPASSWORD', handling: 'pass' }],
  ['passfile', { handling: 'refuse', fix: 'name the password file with PGPASSFILE' }],
  ['require_auth', { env: 'PGREQUIREAUTH', handling: 'refuse' }],
  ['channel_binding', { env: 'PGCHANNELBINDING', handling: 'own' }],
  ['connect_timeout', { env: 'PGCONNECT_TIMEOUT', handling: 'own' }],
  ['client_encoding', { env: 'PGCLIENTENCODING', handling: 'own', ...UTF8 }],
  ['options', { env: 'PGOPTIONS', handling: 'own' }],
  ['application_name', { handling: 'pass' }],
  ['fallback_application_name', { handling: 'pass' }],
  ['keepalives', { handling: 'refuse', ...exact('1') }],
  ['keepalives_idle', { handling: 'refuse' }],
  ['keepalives_interval', { handling: 'refuse' }],
  ['keepalives_count', { handling: 'refuse' }],
  ['tcp_user_timeout', { handling: 'refuse' }],
  ['replication', { handling: 'refuse', accept: (v) => ['0', 'false', 'off', 'no'].includes(v.toLowerCase()), accepts: 'false' }],
  ['gssencmode', { env: 'PGGSSENCMODE', handling: 'refuse', ...exact('disable') }],
  ['sslmode', { env: 'PGSSLMODE', handling: 'own' }],
  ['sslnegotiation', { env: 'PGSSLNEGOTIATION', handling: 'refuse', ...exact('postgres') }],
  ['sslcompression', { env: 'PGSSLCOMPRESSION', handling: 'refuse', ...exact('0') }],
  ['sslcert', { env: 'PGSSLCERT', handling: 'own' }],
  ['sslkey', { env: 'PGSSLKEY', handling: 'own' }],
  ['sslkeylogfile', { handling: 'refuse' }],
  ['sslpassword', { handling: 'own' }],
  ['sslcertmode', { env: 'PGSSLCERTMODE', handling: 'refuse', ...exact('allow') }],
  ['sslrootcert', { env: 'PGSSLROOTCERT', handling: 'own' }],
  ['sslcrl', { env: 'PGSSLCRL', handling: 'refuse' }],
  ['sslcrldir', { env: 'PGSSLCRLDIR', handling: 'refuse' }],
  ['sslsni', { env: 'PGSSLSNI', handling: 'refuse', ...exact('1') }],
  ['requirepeer', { env: 'PGREQUIREPEER', handling: 'refuse' }],
  ['ssl_min_protocol_version', { env: 'PGSSLMINPROTOCOLVERSION', handling: 'refuse' }],
  ['ssl_max_protocol_version', { env: 'PGSSLMAXPROTOCOLVERSION', handling: 'refuse' }],
  ['min_protocol_version', { env: 'PGMINPROTOCOLVERSION', handling: 'refuse', ...exact('3.0') }],
  ['max_protocol_version', { env: 'PGMAXPROTOCOLVERSION', handling: 'refuse', ...exact('3.0', '3.2', 'latest') }],
  ['krbsrvname', { env: 'PGKRBSRVNAME', handling: 'inert', fix: GSS }],
  ['gsslib', { env: 'PGGSSLIB', handling: 'inert', fix: GSS }],
  ['gssdelegation', { env: 'PGGSSDELEGATION', handling: 'refuse', ...exact('0') }],
  ['service', { env: 'PGSERVICE', handling: 'refuse', fix: 'put the service\'s settings in the URL' }],
  ['target_session_attrs', { env: 'PGTARGETSESSIONATTRS', handling: 'refuse', ...exact('any') }],
  ['load_balance_hosts', { env: 'PGLOADBALANCEHOSTS', handling: 'refuse', ...exact('disable') }],
  ['scram_client_key', { handling: 'refuse' }],
  ['scram_server_key', { handling: 'refuse' }],
  ['oauth_issuer', { handling: 'refuse' }],
  ['oauth_client_id', { handling: 'refuse' }],
  ['oauth_client_secret', { handling: 'refuse' }],
  ['oauth_scope', { handling: 'refuse' }],
]);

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
  /** The parameter's value: the URL's last occurrence, else its variable; undefined for the default. */
  get(keyword: string): Resolved | undefined;
  /** The URL's parameters, each at its last value. */
  readonly query: ReadonlyMap<string, string>;
  /** The URL node-postgres gets; undefined without a URL (node-postgres reads the PG* variables it shares with libpq). */
  readonly url: string | undefined;
}

/** libpq's %XX decoding: '+' stays, a bad or NUL escape is refused. */
function decode(text: string, source: string): string {
  if (/%(?![0-9a-f]{2})/i.test(text)) throw usage(`${source}: a malformed %-escape in the URL's query`, 'escape a % as %25');
  if (/%00/.test(text)) throw usage(`${source}: %00 in the URL's query, which libpq refuses`, 'remove it');
  return Buffer.from(text.replace(/%([0-9a-f]{2})/gi, (_, hex: string) => String.fromCharCode(Number.parseInt(hex, 16))), 'latin1').toString('utf8');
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
  if (spec.accept !== undefined ? spec.accept(got.value) : spec.handling !== 'refuse') return;
  throw usage(`${got.from}: ${keyword}=${got.value} isn't implemented by the CLI${spec.accepts ? ` (it accepts ${spec.accepts})` : ''}, and it won't connect other than as asked`, spec.fix ? `${spec.fix}; or ${FIX}` : FIX);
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
    const value = last.get(keyword);
    if (value !== undefined) return { value, from: `${keyword} in ${source}` };
    const name = KEYWORDS.get(keyword)?.env;
    const fromEnv = name === undefined ? undefined : env[name];
    return fromEnv === undefined || fromEnv === '' ? undefined : { value: fromEnv, from: name as string };
  };
  for (const [keyword, value] of last) {
    const spec = KEYWORDS.get(keyword);
    check(keyword, spec, { value, from: `${keyword} in ${source}` });
    if (spec?.handling === 'pass' && value === '' && keyword !== 'application_name' && keyword !== 'fallback_application_name') {
      throw usage(`${keyword} in ${source} is empty, which libpq reads as given and node-postgres as missing`, `give ${keyword} a value, or leave it out`);
    }
  }
  for (const [keyword, spec] of KEYWORDS) {
    const name = spec.env;
    if (name !== undefined && !last.has(keyword) && env[name]) check(keyword, spec, { value: env[name] as string, from: name });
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
      if (KEYWORDS.get(keyword)?.handling === 'pass') kept.push(`${encodeURIComponent(keyword)}=${encodeURIComponent(value)}`);
    }
    pgUrl = kept.length > 0 ? `${base}?${kept.join('&')}` : base;
  }
  return { source, get, query: last, url: pgUrl };
}
