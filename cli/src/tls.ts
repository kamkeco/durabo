// TLS with libpq's meaning (CLI Astra review 1, S1). sslmode, sslrootcert, sslcert, sslkey and
// sslpassword come from the URL's parameters (the last occurrence of each, params.ts), else
// PGSSLMODE, PGSSLROOTCERT, PGSSLCERT and PGSSLKEY, else libpq's defaults: sslmode=prefer, and
// ~/.postgresql/root.crt, postgresql.crt and postgresql.key when they exist. node-postgres never
// sees them: it would read them its own way (prefer, require and verify-ca as verify-full, no
// fallback), so its URL goes without them (params.ts) and each attempt gets its TLS options
// explicitly.
//
// As in libpq: disable never encrypts; allow tries plaintext, then TLS when the server refused the
// plaintext connection; prefer tries TLS, then plaintext when TLS failed short of the network;
// require encrypts; verify-ca also checks the server's certificate against the root certificate;
// verify-full also checks that it names the host. A root certificate file that exists makes any
// encrypted attempt check the CA (so require behaves as verify-ca, and prefer falls back to
// plaintext when the check fails, as libpq's does). sslrootcert=system takes the system's CAs and
// implies verify-full, as libpq 16's does. With a root certificate file, sslcrl (else PGSSLCRL,
// else ~/.postgresql/root.crl) is the revocation list the whole chain is checked against, as in
// libpq (CLI slice 5, item 6). No TLS over a Unix-domain socket. Every other security setting of
// libpq (sslcrldir among them), and every value this doesn't implement, is refused before
// connecting (exit 2): the CLI never connects with weaker security than was asked.

import { readFileSync, statSync } from 'node:fs';
import { homedir } from 'node:os';
import { join } from 'node:path';
import { type ConnectionOptions, createSecureContext } from 'node:tls';

import { CliError, usage } from './errors.ts';
import type { ConnParams } from './params.ts';
import { warn } from './warnings.ts';

export type SslMode = 'disable' | 'allow' | 'prefer' | 'require' | 'verify-ca' | 'verify-full';
const MODES: readonly string[] = ['disable', 'allow', 'prefer', 'require', 'verify-ca', 'verify-full'];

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
  /** The revocation list the chain is checked against: a file, or none. */
  readonly revocation: string;
  /** node's TLS options for an encrypted attempt (verify-full adds the host). */
  readonly options: ConnectionOptions;
  /**
   * channel_binding, libpq's prefer by default (CLI Astra review 2, B2): prefer and require use
   * SCRAM-SHA-256-PLUS whenever the server offers it over TLS; require refuses any other
   * authentication (db.ts); disable never binds.
   */
  readonly channelBinding: 'disable' | 'prefer' | 'require';
  /** Where channel_binding came from. */
  readonly bindingSource: string;
}

/** An error's code when channel_binding=require refused the server's authentication (db.ts). */
export const BINDING_REFUSED = 'RIPRESA_CHANNEL_BINDING';
/**
 * An error's code when channel_binding=require couldn't be enforced: a node-postgres handler it
 * replaces is missing, or isn't what the connection calls (db.ts; CLI Astra review 3, S13).
 */
export const BINDING_UNENFORCEABLE = 'RIPRESA_CHANNEL_BINDING_HOOKS';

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

/** The TLS settings for the parameters (params.ts), refused with exit 2 when libpq's meaning can't be kept. */
export function tlsSettings(params: ConnParams, home: string = homedir()): Tls {
  const get = (keyword: string): { value: string; from: string } | undefined => params.get(keyword);
  const binding = get('channel_binding');
  if (binding !== undefined && binding.value !== 'disable' && binding.value !== 'prefer' && binding.value !== 'require') {
    throw usage(`${binding.from}: channel_binding=${binding.value} isn't one of libpq's values (disable, prefer, require)`, FIX);
  }
  const channelBinding = (binding?.value ?? 'prefer') as Tls['channelBinding'];
  const bindingSource = binding?.from ?? 'the default';
  const rootGiven = get('sslrootcert');
  const system = rootGiven?.value === 'system';
  const modeGiven = get('sslmode');
  if (modeGiven !== undefined && !MODES.includes(modeGiven.value)) {
    throw usage(`${modeGiven.from}: sslmode=${modeGiven.value} isn't one of libpq's modes (disable, allow, prefer, require, verify-ca, verify-full)`, FIX);
  }
  const mode = (modeGiven?.value ?? (system ? 'verify-full' : 'prefer')) as SslMode;
  const modeSource = modeGiven?.from ?? (system ? `the default with sslrootcert=system (${rootGiven?.from})` : 'the default');
  if (system && mode !== 'verify-full') {
    throw usage(`sslrootcert=system (${rootGiven?.from}) needs sslmode=verify-full, as in libpq 16, but ${modeGiven?.from} says ${mode}`,
      'drop sslmode (sslrootcert=system implies verify-full) or set it to verify-full; or point sslrootcert at a CA file');
  }
  if (mode === 'disable') return { mode, modeSource, attempts: [false], verify: 'none', roots: 'none', revocation: 'none', options: {}, channelBinding, bindingSource };

  // The root certificates: system's, a file given, or ~/.postgresql/root.crt when it exists. An
  // empty sslrootcert is that default, as in libpq, even after a file and over PGSSLROOTCERT: an
  // empty value is never a file name (params.ts; CLI Astra review 3, B4), nor are sslcrl's, sslcert's
  // and sslkey's.
  const rootPath = rootGiven !== undefined && !system ? rootGiven.value : join(home, '.postgresql', 'root.crt');
  let ca: string | undefined;
  if (!system && present(rootPath)) ca = read(rootPath, 'root certificate file', rootGiven?.from ?? 'the default');
  if (mode.startsWith('verify-') && !system && ca === undefined) {
    throw usage(`root certificate file ${rootPath} (${rootGiven?.from ?? 'the default'}) does not exist, and sslmode=${mode} (${modeSource}) checks the server's certificate against it`,
      'point sslrootcert (or PGSSLROOTCERT) at the CA that signed the server\'s certificate, use sslrootcert=system for the system\'s CAs (with verify-full), or choose an sslmode that doesn\'t check certificates');
  }
  const verify = mode === 'verify-full' ? 'full' : ca !== undefined ? 'ca' : 'none';
  // Revocation as libpq's (fe-secure-openssl.c): only with a root certificate file, never with
  // sslrootcert=system or without one: sslcrl (an empty one is the default, as in libpq), else
  // ~/.postgresql/root.crl. A file that doesn't exist is no revocation check, as in libpq (a
  // warning when sslcrl named it). One that exists is checked for the whole chain, each certificate
  // against its issuer's list: node's crl sets OpenSSL's CRL_CHECK and CRL_CHECK_ALL, as libpq
  // does. One that isn't a PEM revocation list is refused, where libpq would check nothing.
  const crlNamed = get('sslcrl');
  let crl: string | undefined;
  let revocation = 'none';
  if (ca !== undefined) {
    const crlPath = crlNamed?.value ?? join(home, '.postgresql', 'root.crl');
    const crlFrom = crlNamed?.from ?? 'the default';
    if (present(crlPath)) {
      crl = read(crlPath, 'certificate revocation list', crlFrom);
      try {
        createSecureContext({ crl });
      } catch (err) {
        throw usage(`${crlPath} (${crlFrom}) isn't a PEM certificate revocation list: ${err instanceof Error ? err.message : String(err)}`,
          'point sslcrl (or PGSSLCRL) at the revocation lists, in PEM, of the CAs in the server\'s chain (libpq would check nothing against this file)');
      }
      revocation = `revocation list ${crlPath} (${crlFrom})`;
    } else if (crlNamed !== undefined) {
      warn(`${crlNamed.from}: sslcrl=${crlPath} doesn't exist, so the server's certificate isn't checked for revocation (libpq goes on without it too)`);
    }
  }

  // The client certificate, sent when its file exists; then its key must exist and be private.
  const certGiven = get('sslcert');
  const certPath = certGiven?.value ?? join(home, '.postgresql', 'postgresql.crt');
  let client: Pick<ConnectionOptions, 'cert' | 'key' | 'passphrase'> = {};
  if (present(certPath)) {
    const keyGiven = get('sslkey');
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
    ...(crl === undefined ? {} : { crl }),
    ...(verify === 'full' ? {} : { checkServerIdentity: () => undefined }),
    ...client,
  };
  const attempts = mode === 'allow' ? [false, true] : mode === 'prefer' ? [true, false] : [true];
  const roots = system ? 'the system\'s root certificates (sslrootcert=system)' : ca !== undefined ? `root certificate file ${rootPath}` : 'none';
  return { mode, modeSource, attempts, verify, roots, revocation, options, channelBinding, bindingSource };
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
  // channel_binding=require refused the authentication, or can't be enforced: no other attempt can bind either.
  const code = (err as { code?: unknown } | undefined)?.code;
  if (code === BINDING_REFUSED || code === BINDING_UNENFORCEABLE) return false;
  // prefer: TLS failed (refused, a handshake or a check that failed, the server's error on it): plaintext.
  if (tls.mode === 'prefer' && encrypted) return !networkOnly(err);
  // allow: the server refused the plaintext connection (an error it sent): TLS.
  if (tls.mode === 'allow' && !encrypted) return typeof (err as { code?: unknown }).code === 'string' && /^[0-9A-Z]{5}$/.test((err as { code: string }).code);
  return false;
}

/** OpenSSL's codes for a revocation list that couldn't be used: missing for a certificate of the chain, expired, badly signed. */
const CRL_CODES = /^(UNABLE_TO_GET_CRL(_ISSUER)?|CRL_[A-Z_]+|UNABLE_TO_DECRYPT_CRL_SIGNATURE|ERROR_IN_CRL_[A-Z_]+_FIELD)$/;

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
  if (code === 'CERT_REVOKED') {
    return new CliError('connection', `the server's certificate${where} is revoked by ${tls.revocation}, which ${asked} checks it against: ${err.message} (${code})`,
      'the server needs a certificate that isn\'t revoked; if the list is out of date, point sslcrl (or PGSSLCRL) at the current one');
  }
  if (typeof code === 'string' && CRL_CODES.test(code)) {
    return new CliError('connection', `the server's certificate chain${where} couldn't be checked against ${tls.revocation}, which ${asked} makes for every certificate of the chain, as libpq does: ${err.message} (${code})`,
      'the file must hold a current revocation list, in PEM, from each CA of the server\'s chain, its root included; or point sslcrl (or PGSSLCRL) at one that does');
  }
  if (typeof code === 'string' && CERT_CODES.test(code)) {
    return new CliError('connection', `the server's certificate${where} failed the check against ${tls.roots}, which ${asked} makes: ${err.message} (${code})`,
      'point sslrootcert (or PGSSLROOTCERT) at the CA that signed the server\'s certificate; sslmode=require without a root certificate file encrypts without checking it');
  }
  return undefined;
}
