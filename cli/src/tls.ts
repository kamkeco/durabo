// TLS with libpq's meaning (CLI Astra review 1, S1). sslmode, sslrootcert, sslcert, sslkey and
// sslpassword come from the URL's parameters, else PGSSLMODE, PGSSLROOTCERT, PGSSLCERT and
// PGSSLKEY, else libpq's defaults: sslmode=prefer, and ~/.postgresql/root.crt, postgresql.crt and
// postgresql.key when they exist. node-postgres never sees them: it would read them its own way
// (prefer, require and verify-ca as verify-full, no fallback), so they leave the URL here and each
// attempt gets its TLS options explicitly.
//
// As in libpq: disable never encrypts; allow tries plaintext, then TLS when the server refused the
// plaintext connection; prefer tries TLS, then plaintext when TLS failed short of the network;
// require encrypts; verify-ca also checks the server's certificate against the root certificate;
// verify-full also checks that it names the host. A root certificate file that exists makes any
// encrypted attempt check the CA (so require behaves as verify-ca, and prefer falls back to
// plaintext when the check fails, as libpq's does). sslrootcert=system takes the system's CAs and
// implies verify-full, as libpq 16's does. No TLS over a Unix-domain socket. Every other security
// setting of libpq, and every value this doesn't implement, is refused before connecting (exit 2):
// the CLI never connects with weaker security than was asked.

import { readFileSync, statSync } from 'node:fs';
import { homedir } from 'node:os';
import { join } from 'node:path';
import type { ConnectionOptions } from 'node:tls';

import { CliError, usage } from './errors.ts';

export type SslMode = 'disable' | 'allow' | 'prefer' | 'require' | 'verify-ca' | 'verify-full';
const MODES: readonly string[] = ['disable', 'allow', 'prefer', 'require', 'verify-ca', 'verify-full'];

/** The URL parameters read here, which leave the URL before node-postgres gets it. */
const OWN = ['sslmode', 'sslrootcert', 'sslcert', 'sslkey', 'sslpassword'];

/** libpq's other security settings: refused unless at a value that is what the CLI does anyway. */
const UNSUPPORTED: ReadonlyArray<{ readonly param: string; readonly env?: string; readonly accept?: readonly string[] }> = [
  { param: 'sslnegotiation', env: 'PGSSLNEGOTIATION', accept: ['postgres'] },
  { param: 'gssencmode', env: 'PGGSSENCMODE', accept: ['disable'] },
  { param: 'sslcrl', env: 'PGSSLCRL' },
  { param: 'sslcrldir', env: 'PGSSLCRLDIR' },
  { param: 'sslsni', env: 'PGSSLSNI', accept: ['1'] },
  { param: 'sslcertmode', env: 'PGSSLCERTMODE', accept: ['allow'] },
  { param: 'ssl_min_protocol_version', env: 'PGSSLMINPROTOCOLVERSION' },
  { param: 'ssl_max_protocol_version', env: 'PGSSLMAXPROTOCOLVERSION' },
  { param: 'sslcompression', env: 'PGSSLCOMPRESSION', accept: ['0'] },
  { param: 'sslkeylogfile' },
  { param: 'channel_binding', env: 'PGCHANNELBINDING', accept: ['disable', 'prefer'] },
  { param: 'require_auth', env: 'PGREQUIREAUTH' },
  { param: 'requirepeer', env: 'PGREQUIREPEER' },
  // node-postgres's own, which aren't libpq's.
  { param: 'ssl' },
  { param: 'uselibpqcompat' },
];

const FIX = 'use libpq\'s settings the CLI implements: sslmode (disable, allow, prefer, require, verify-ca, verify-full), sslrootcert (a file, or system), sslcert, sslkey and sslpassword, or PGSSLMODE, PGSSLROOTCERT, PGSSLCERT and PGSSLKEY (docs/cli.md, Connecting)';

export interface Tls {
  readonly mode: SslMode;
  /** Where sslmode came from: "sslmode in --url", "PGSSLMODE", "the default". */
  readonly modeSource: string;
  /** Encrypted (true) or plaintext (false) attempts, in order: libpq's for the mode. */
  readonly attempts: readonly boolean[];
  /** What an encrypted attempt checks: nothing, the CA, or the CA and the host name. */
  readonly verify: 'none' | 'ca' | 'full';
  /** The root certificates checked against: a file, the system's, or none. */
  readonly roots: string;
  /** node's TLS options for an encrypted attempt (verify-full adds the host). */
  readonly options: ConnectionOptions;
  /** The URL without the parameters read here. */
  readonly url: string | undefined;
}

/** The URL's query parameters, read as node-postgres reads them (pg-connection-string). */
function urlParams(url: string): URLSearchParams {
  const text = /( |%[^a-f0-9]|%[a-f0-9][^a-f0-9])/i.test(url) ? encodeURI(url).replace(/%25(\d\d)/g, '%$1') : url;
  for (const candidate of [text, text.replace('@/', '@___DUMMY___/')]) {
    try {
      return new URL(candidate, 'postgres://base').searchParams;
    } catch {
      // node-postgres tries the same two, and reports a URL it can't read.
    }
  }
  return new URLSearchParams();
}

/** The URL without the query parameters named, the rest of it byte for byte. */
function withoutParams(url: string, names: ReadonlySet<string>): string {
  const q = url.indexOf('?');
  if (q < 0) return url;
  const hash = url.indexOf('#', q);
  const query = url.slice(q + 1, hash < 0 ? undefined : hash);
  const kept = query.split('&').filter((pair) => {
    const raw = (pair.split('=')[0] ?? '').replace(/\+/g, ' ');
    let key = raw;
    try {
      key = decodeURIComponent(raw);
    } catch {
      // Kept as written: node-postgres will report it.
    }
    return !names.has(key);
  });
  return `${url.slice(0, q)}${kept.length > 0 ? `?${kept.join('&')}` : ''}${hash < 0 ? '' : url.slice(hash)}`;
}

function read(path: string, what: string, from: string): string {
  try {
    return readFileSync(path, 'utf8');
  } catch (err) {
    throw usage(`can't read the ${what} ${path} (${from}): ${err instanceof Error ? err.message : String(err)}`, 'check the path and its permissions');
  }
}

/** A plain file at `path`, or undefined when there is none (libpq goes on without it). */
function present(path: string): boolean {
  const s = statSync(path, { throwIfNoEntry: false });
  return s !== undefined && s.isFile();
}

/** The TLS settings for `url` (or the PG* variables alone), refused with exit 2 when libpq's meaning can't be kept. */
export function tlsSettings(url: string | undefined, source: string, env: NodeJS.ProcessEnv = process.env, home: string = homedir()): Tls {
  const params = url === undefined ? new URLSearchParams() : urlParams(url);
  const get = (param: string, envName?: string): { value: string; from: string } | undefined => {
    const value = params.get(param);
    if (value !== null) return { value, from: `${param} in ${source}` };
    const fromEnv = envName === undefined ? undefined : env[envName];
    return fromEnv === undefined || fromEnv === '' ? undefined : { value: fromEnv, from: envName as string };
  };
  for (const u of UNSUPPORTED) {
    const got = get(u.param, u.env);
    if (got === undefined || (u.accept ?? []).includes(got.value)) continue;
    const own = u.param === 'ssl' || u.param === 'uselibpqcompat';
    throw usage(own
      ? `${got.from}: ${u.param}=${got.value} is node-postgres's setting, not libpq's, and the CLI reads libpq's sslmode`
      : `${got.from}: ${u.param}=${got.value} isn't implemented by the CLI${u.accept ? ` (it accepts ${u.accept.join(' or ')})` : ''}, and it won't connect with weaker security than was asked`, FIX);
  }
  const rootGiven = get('sslrootcert', 'PGSSLROOTCERT');
  const system = rootGiven?.value === 'system';
  const modeGiven = get('sslmode', 'PGSSLMODE');
  if (modeGiven !== undefined && !MODES.includes(modeGiven.value)) {
    throw usage(`${modeGiven.from}: sslmode=${modeGiven.value} isn't one of libpq's modes (disable, allow, prefer, require, verify-ca, verify-full)`, FIX);
  }
  const mode = (modeGiven?.value ?? (system ? 'verify-full' : 'prefer')) as SslMode;
  const modeSource = modeGiven?.from ?? (system ? `the default with sslrootcert=system (${rootGiven?.from})` : 'the default');
  if (system && mode !== 'verify-full') {
    throw usage(`sslrootcert=system (${rootGiven?.from}) needs sslmode=verify-full, as in libpq 16, but ${modeGiven?.from} says ${mode}`,
      'drop sslmode (sslrootcert=system implies verify-full) or set it to verify-full; or point sslrootcert at a CA file');
  }
  const stripped = url === undefined ? undefined : withoutParams(url, new Set(OWN));
  if (mode === 'disable') return { mode, modeSource, attempts: [false], verify: 'none', roots: 'none', options: {}, url: stripped };

  // The root certificates: system's, a file given, or ~/.postgresql/root.crt when it exists.
  const rootPath = rootGiven !== undefined && !system ? rootGiven.value : join(home, '.postgresql', 'root.crt');
  let ca: string | undefined;
  if (!system && present(rootPath)) ca = read(rootPath, 'root certificate file', rootGiven?.from ?? 'the default');
  if (mode.startsWith('verify-') && !system && ca === undefined) {
    throw usage(`root certificate file ${rootPath} (${rootGiven?.from ?? 'the default'}) does not exist, and sslmode=${mode} (${modeSource}) checks the server's certificate against it`,
      'point sslrootcert (or PGSSLROOTCERT) at the CA that signed the server\'s certificate, use sslrootcert=system for the system\'s CAs (with verify-full), or choose an sslmode that doesn\'t check certificates');
  }
  const verify = mode === 'verify-full' ? 'full' : ca !== undefined ? 'ca' : 'none';
  // libpq would also check ~/.postgresql/root.crl; this doesn't read revocation lists, so it won't verify without it.
  const crl = join(home, '.postgresql', 'root.crl');
  if (verify !== 'none' && present(crl)) {
    throw usage(`${crl} exists, and libpq would check the server's certificate against that revocation list, which the CLI doesn't read`,
      'move the file away to connect without revocation checks, or connect with psql, which reads it');
  }

  // The client certificate, sent when its file exists; then its key must exist and be private.
  const certGiven = get('sslcert', 'PGSSLCERT');
  const certPath = certGiven?.value ?? join(home, '.postgresql', 'postgresql.crt');
  let client: Pick<ConnectionOptions, 'cert' | 'key' | 'passphrase'> = {};
  if (present(certPath)) {
    const keyGiven = get('sslkey', 'PGSSLKEY');
    const keyPath = keyGiven?.value ?? join(home, '.postgresql', 'postgresql.key');
    const key = statSync(keyPath, { throwIfNoEntry: false });
    if (key === undefined) throw usage(`certificate ${certPath} (${certGiven?.from ?? 'the default'}) is present, but not its private key ${keyPath} (${keyGiven?.from ?? 'the default'})`, 'point sslkey (or PGSSLKEY) at the certificate\'s private key');
    if (!key.isFile()) throw usage(`private key ${keyPath} is not a regular file`, 'point sslkey (or PGSSLKEY) at the certificate\'s private key');
    if (process.platform !== 'win32' && (key.uid === 0 ? key.mode & 0o037 : key.mode & 0o077) !== 0) {
      throw usage(`private key ${keyPath} has group or world access, which libpq refuses too`,
        'chmod 0600 it (or 0640, owned by root): it must have permissions u=rw or less if owned by you, u=rw,g=r or less if owned by root');
    }
    const passphrase = get('sslpassword')?.value;
    client = { cert: read(certPath, 'client certificate', certGiven?.from ?? 'the default'), key: read(keyPath, 'private key', keyGiven?.from ?? 'the default'), ...(passphrase === undefined ? {} : { passphrase }) };
  }
  const options: ConnectionOptions = {
    rejectUnauthorized: verify !== 'none',
    ...(ca === undefined ? {} : { ca }),
    ...(verify === 'full' ? {} : { checkServerIdentity: () => undefined }),
    ...client,
  };
  const attempts = mode === 'allow' ? [false, true] : mode === 'prefer' ? [true, false] : [true];
  const roots = system ? 'the system\'s root certificates (sslrootcert=system)' : ca !== undefined ? `root certificate file ${rootPath}` : 'none';
  return { mode, modeSource, attempts, verify, roots, options, url: stripped };
}

/** Failures that never reached TLS: the next attempt would fail the same way. */
const NO_RETRY = new Set(['ECONNREFUSED', 'ENOTFOUND', 'EAI_AGAIN', 'EHOSTUNREACH', 'ENETUNREACH', 'ENOENT']);

function networkOnly(err: unknown): boolean {
  if (err instanceof AggregateError) return err.errors.length > 0 && err.errors.every(networkOnly);
  if (!(err instanceof Error)) return false;
  const code = (err as { code?: unknown }).code;
  return (typeof code === 'string' && NO_RETRY.has(code)) || /timeout expired/i.test(err.message);
}

/** libpq's fallback: whether the attempt that failed goes on to the next one. */
export function fallsBack(tls: Tls, encrypted: boolean, err: unknown): boolean {
  // prefer: TLS failed (refused, a handshake or a check that failed, the server's error on it): plaintext.
  if (tls.mode === 'prefer' && encrypted) return !networkOnly(err);
  // allow: the server refused the plaintext connection (an error it sent): TLS.
  if (tls.mode === 'allow' && !encrypted) return typeof (err as { code?: unknown }).code === 'string' && /^[0-9A-Z]{5}$/.test((err as { code: string }).code);
  return false;
}

const CERT_CODES = /^(SELF_SIGNED_CERT_IN_CHAIN|DEPTH_ZERO_SELF_SIGNED_CERT|UNABLE_TO_VERIFY_LEAF_SIGNATURE|UNABLE_TO_GET_ISSUER_CERT(_LOCALLY)?|CERT_[A-Z_]+|ERR_TLS_CERT_ALTNAME_INVALID)$/;

/** A failure of TLS itself, explained with the mode and where it came from; undefined for any other. */
export function tlsError(err: unknown, tls: Tls, where: string, host: string): CliError | undefined {
  if (!(err instanceof Error)) return undefined;
  const code = (err as { code?: unknown }).code;
  const asked = `sslmode=${tls.mode} (${tls.modeSource})`;
  if (/server does not support SSL/i.test(err.message)) {
    return new CliError('connection', `the server${where} doesn't support TLS, and ${asked} needs it`,
      'turn TLS on in the server (ssl = on, with a certificate and its key), or connect with sslmode=prefer, which uses TLS when the server has it');
  }
  if (code === 'ERR_TLS_CERT_ALTNAME_INVALID') {
    return new CliError('connection', `the server's certificate${where} doesn't name the host ${host}, and ${asked} checks that it does: ${err.message}`,
      'connect with a host name the certificate names (its subject alternative names), or have the certificate name this one; sslmode=verify-ca checks the CA alone');
  }
  if (typeof code === 'string' && CERT_CODES.test(code)) {
    return new CliError('connection', `the server's certificate${where} failed the check against ${tls.roots}, which ${asked} makes: ${err.message} (${code})`,
      'point sslrootcert (or PGSSLROOTCERT) at the CA that signed the server\'s certificate; sslmode=require without a root certificate file encrypts without checking it');
  }
  return undefined;
}
