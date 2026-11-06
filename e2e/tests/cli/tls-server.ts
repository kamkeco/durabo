// A short-lived PostgreSQL with TLS for the CLI's TLS tests (CLI Astra review 1, S1): initdb into
// a directory under /tmp, certificates made with openssl, ssl = on, started on a free port with
// pg_ctl, stopped and removed at the end. Its server certificate is self-signed for the name
// localhost alone (no address), so it is its own CA; another self-signed certificate is the wrong
// CA; a client CA signs a certificate for the role certuser, whose key also exists encrypted.
// pg_hba: certuser by certificate over TLS, sslonly refused without TLS, scramuser by SCRAM and
// pwuser by a cleartext password (both PASSWORD; CLI Astra review 2, B2), md5user by an MD5
// password, stored as MD5 (PASSWORD; CLI Astra review 3, S13), everyone else trusted.
// With `signedByCa` (CLI slice 5, item 6) the server's certificate is signed by a test CA instead,
// which issues two revocation lists: one revoking nothing, one revoking the server's certificate.
//
// ripresa_v1.hello is a stub that records pg_stat_ssl for the session calling it, so `ripresa
// version --url` proves which connections were encrypted, with no engine installed. The binaries:
// RIPRESA_E2E_PG_BIN, else pg_config's bindir, else the usual Homebrew and Debian places.

import { execFile, execFileSync } from 'node:child_process';
import { chmodSync, existsSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:net';
import { join } from 'node:path';

import pg from 'pg';

export interface TlsServer {
  readonly port: number;
  readonly dir: string;
  /** The server's self-signed certificate for localhost: the right root certificate. */
  readonly serverCert: string;
  /** Its private key (for a recorder that presents the same certificate). */
  readonly serverKey: string;
  /** Another self-signed certificate: the wrong root certificate. */
  readonly otherCert: string;
  /** certuser's certificate, its key (0600), and the same key encrypted with `passphrase`. */
  readonly clientCert: string;
  readonly clientKey: string;
  readonly clientKeyEncrypted: string;
  readonly passphrase: string;
  /** With signedByCa: the CA that signed the server's certificate, and its revocation lists, PEM. */
  readonly ca: { readonly cert: string; readonly clean: string; readonly revoked: string } | undefined;
  url(user?: string, host?: string, params?: Record<string, string>): string;
  /** Runs SQL as the superuser, on a plaintext connection over the socket. */
  sql<R extends pg.QueryResultRow = Record<string, unknown>>(text: string, values?: unknown[]): Promise<R[]>;
  stop(): void;
}

const hasPg = (d: string | undefined): d is string => d !== undefined && d !== '' && existsSync(join(d, 'initdb')) && existsSync(join(d, 'pg_ctl'));

/**
 * A directory with initdb and pg_ctl, or undefined: RIPRESA_E2E_PG_BIN when it is set (alone: a
 * directory without them isn't replaced by another), else pg_config's bindir, else the usual
 * Homebrew and Debian places.
 */
export function pgBin(): string | undefined {
  const given = process.env.RIPRESA_E2E_PG_BIN;
  if (given) return hasPg(given) ? given : undefined;
  const candidates: string[] = [];
  try {
    candidates.push(execFileSync('pg_config', ['--bindir'], { encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'] }).trim());
  } catch {
    // No pg_config on the PATH.
  }
  for (const v of ['17', '18', '16', '15']) candidates.push(`/opt/homebrew/opt/postgresql@${v}/bin`, `/usr/local/opt/postgresql@${v}/bin`, `/usr/lib/postgresql/${v}/bin`);
  return candidates.find(hasPg);
}

/**
 * Why a test that needs initdb and pg_ctl skips, or false. Without them it skips, but not with CI
 * set: there it runs and fails, startTlsServer saying why, so CI never passes a TLS test it didn't
 * run (CLI slice 5, item 7; CI's CLI job provides them through RIPRESA_E2E_PG_BIN).
 */
export function skipWithoutPg(bin: string | undefined): string | false {
  return bin === undefined && !process.env.CI ? 'no initdb and pg_ctl found: set RIPRESA_E2E_PG_BIN' : false;
}

/** scramuser's and pwuser's password. */
export const PASSWORD = 'e2e-tls-secret';

/**
 * psql (from `bin`) on the URL, never prompting, with HOME and `env` and no other PG* variable: its
 * exit and output, for a test that compares the CLI with libpq.
 */
export function psql(bin: string, url: string, home: string, env: Record<string, string> = {}, sql = 'show application_name'): Promise<{ code: number; stdout: string; stderr: string }> {
  const clean = Object.fromEntries(Object.entries(process.env).filter(([k]) => !k.startsWith('PG')));
  return new Promise((resolve) => {
    execFile(join(bin, 'psql'), [url, '-wXAtc', sql], { env: { ...clean, HOME: home, ...env }, timeout: 30_000 }, (err, stdout, stderr) => {
      resolve({ code: err === null ? 0 : typeof err.code === 'number' ? err.code : -1, stdout: stdout.trim(), stderr: stderr.trim() });
    });
  });
}

async function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const server = createServer();
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => {
      const port = (server.address() as { port: number }).port;
      server.close(() => resolve(port));
    });
  });
}

const openssl = (dir: string, args: string[]): void => {
  execFileSync('openssl', args, { cwd: dir, stdio: 'pipe' });
};

/** A self-signed EC certificate and key in `dir`, named `name`.crt and `name`.key. */
function selfSigned(dir: string, name: string, cn: string, extra: string[] = []): void {
  openssl(dir, ['req', '-x509', '-newkey', 'ec', '-pkeyopt', 'ec_paramgen_curve:prime256v1', '-nodes', '-keyout', `${name}.key`, '-out', `${name}.crt`, '-days', '2', '-subj', `/CN=${cn}`, ...extra]);
  chmodSync(join(dir, `${name}.key`), 0o600);
}

/** The server's key and a certificate for localhost signed by a CA, and the CA's two revocation lists (`openssl ca`). */
function signedByCa(dir: string): void {
  selfSigned(dir, 'ca', 'ripresa-test-ca');
  openssl(dir, ['req', '-newkey', 'ec', '-pkeyopt', 'ec_paramgen_curve:prime256v1', '-nodes', '-keyout', 'server.key', '-out', 'server.csr', '-subj', '/CN=localhost']);
  chmodSync(join(dir, 'server.key'), 0o600);
  writeFileSync(join(dir, 'server.ext'), 'subjectAltName=DNS:localhost\n');
  openssl(dir, ['x509', '-req', '-in', 'server.csr', '-CA', 'ca.crt', '-CAkey', 'ca.key', '-CAcreateserial', '-out', 'server.crt', '-days', '2', '-extfile', 'server.ext']);
  writeFileSync(join(dir, 'ca.cnf'), '[ca]\ndefault_ca = test\n[test]\ndatabase = index.txt\ncrlnumber = crlnumber\ndefault_md = sha256\ndefault_crl_days = 2\n');
  writeFileSync(join(dir, 'index.txt'), '');
  writeFileSync(join(dir, 'crlnumber'), '01\n');
  const ca = ['ca', '-config', 'ca.cnf', '-keyfile', 'ca.key', '-cert', 'ca.crt'];
  openssl(dir, [...ca, '-gencrl', '-out', 'clean.crl']);
  openssl(dir, [...ca, '-revoke', 'server.crt']);
  openssl(dir, [...ca, '-gencrl', '-out', 'revoked.crl']);
}

export async function startTlsServer(bin: string | undefined, options: { signedByCa?: boolean } = {}): Promise<TlsServer> {
  if (bin === undefined) {
    const given = process.env.RIPRESA_E2E_PG_BIN;
    throw new Error(`no initdb and pg_ctl ${given ? `in RIPRESA_E2E_PG_BIN (${given})` : 'found'}, and CI is set, so this TLS test must run, not skip: point RIPRESA_E2E_PG_BIN at the directory of a PostgreSQL server's binaries`);
  }
  // Under /tmp: the socket's path must stay short.
  const dir = mkdtempSync('/tmp/ripresa-tls-');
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
    execFileSync(join(bin, 'initdb'), ['-D', data, '-U', 'ripresa', '-A', 'trust', '-E', 'UTF8', '--no-sync', '--no-instructions'], { stdio: 'pipe' });
    if (options.signedByCa) signedByCa(dir);
    else selfSigned(dir, 'server', 'localhost', ['-addext', 'subjectAltName=DNS:localhost']);
    selfSigned(dir, 'other', 'ripresa-other-ca');
    selfSigned(dir, 'clientca', 'ripresa-client-ca');
    openssl(dir, ['req', '-newkey', 'ec', '-pkeyopt', 'ec_paramgen_curve:prime256v1', '-nodes', '-keyout', 'client.key', '-out', 'client.csr', '-subj', '/CN=certuser']);
    openssl(dir, ['x509', '-req', '-in', 'client.csr', '-CA', 'clientca.crt', '-CAkey', 'clientca.key', '-CAcreateserial', '-out', 'client.crt', '-days', '2']);
    const passphrase = 'tls-e2e-passphrase';
    openssl(dir, ['pkey', '-in', 'client.key', '-out', 'client-encrypted.key', '-aes256', '-passout', `pass:${passphrase}`]);
    chmodSync(join(dir, 'client.key'), 0o600);
    chmodSync(join(dir, 'client-encrypted.key'), 0o600);
    writeFileSync(join(data, 'postgresql.auto.conf'), [
      `port = ${port}`, "listen_addresses = 'localhost'", `unix_socket_directories = '${dir}'`,
      'ssl = on', `ssl_cert_file = '${join(dir, 'server.crt')}'`, `ssl_key_file = '${join(dir, 'server.key')}'`, `ssl_ca_file = '${join(dir, 'clientca.crt')}'`,
      'fsync = off', 'shared_buffers = 16MB', 'max_connections = 20', '',
    ].join('\n'));
    writeFileSync(join(data, 'pg_hba.conf'), [
      'local all all trust',
      'hostssl all certuser all cert',
      'hostnossl all certuser all reject',
      'hostnossl all sslonly all reject',
      'host all scramuser all scram-sha-256',
      'host all pwuser all password',
      'host all md5user all md5',
      'host all all all trust', '',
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
    await sql(`create role certuser login; create role sslonly login;
      create role scramuser login password '${PASSWORD}'; create role pwuser login password '${PASSWORD}';
      set password_encryption = 'md5'; create role md5user login password '${PASSWORD}'; reset password_encryption;
      create schema ripresa_v1; grant usage on schema ripresa_v1 to public;
      create table public.seen (app text, ssl boolean, version text, client_dn text);
      grant insert on public.seen to public;
      create function ripresa_v1.hello(p_protocol int, p_client jsonb default '{}')
        returns table (min int, max int, source_hash text, test_install boolean) language sql volatile
        as $$ insert into public.seen select current_setting('application_name'), s.ssl, s.version, s.client_dn from pg_stat_ssl as s where s.pid = pg_backend_pid();
              select 1, 1, null::text, false $$`);
    return {
      port, dir, passphrase,
      serverCert: join(dir, 'server.crt'), serverKey: join(dir, 'server.key'), otherCert: join(dir, 'other.crt'),
      clientCert: join(dir, 'client.crt'), clientKey: join(dir, 'client.key'), clientKeyEncrypted: join(dir, 'client-encrypted.key'),
      ca: options.signedByCa ? { cert: join(dir, 'ca.crt'), clean: join(dir, 'clean.crl'), revoked: join(dir, 'revoked.crl') } : undefined,
      url: (user = 'ripresa', host = 'localhost', params = {}) => {
        const query = new URLSearchParams(params).toString();
        return `postgresql://${user}@${host}:${port}/postgres${query ? `?${query}` : ''}`;
      },
      sql,
      stop,
    };
  } catch (err) {
    stop();
    throw err;
  }
}
