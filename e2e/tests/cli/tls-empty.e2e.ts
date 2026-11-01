// CLI Astra review 3, B4: an empty parameter means what it means to libpq. With a default
// ~/.postgresql/root.crt that rejects the server, libpq reads sslrootcert= as that default, so
// sslmode=require checks the server against it and refuses; at e1099db the CLI took the empty value
// for a file name, found none, checked nothing and connected, and so after a right CA too. Each case
// runs the CLI and psql against a real TLS server (tls-server.ts) and asserts that the CLI connects
// exactly where psql connects: the file parameters empty alone, after a file and over their
// variables, the variables set empty, then every other parameter the CLI reads (the default without
// its variable, or refused, as libpq reads an empty one).

import { execFile } from 'node:child_process';
import { chmodSync, copyFileSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { userInfo } from 'node:os';
import { join } from 'node:path';

import { expect, test } from '../../fixtures/index.ts';
import type { Processes } from '../../fixtures/index.ts';
import { quoteIdent } from '../security/helpers.ts';
import { cli } from './helpers.ts';
import { PASSWORD, pgBin, skipWithoutPg, startTlsServer, type TlsServer } from './tls-server.ts';

const BIN = pgBin();

/** The variables these tests set, unset unless a case sets them. */
const UNSET = Object.fromEntries(['PGSSLROOTCERT', 'PGSSLCRL', 'PGSSLCERT', 'PGSSLKEY', 'PGSSLMODE', 'PGCHANNELBINDING', 'PGCONNECT_TIMEOUT', 'PGAPPNAME', 'PGOPTIONS', 'PGUSER', 'PGPASSWORD', 'PGPASSFILE', 'PGHOST', 'PGCLIENTENCODING'].map((k) => [k, undefined]));

/** psql on the URL, never prompting, with HOME and `env` and no other PG* variable: its exit and output. */
function psql(url: string, home: string, env: Record<string, string>): Promise<{ code: number; stdout: string; stderr: string }> {
  const clean = Object.fromEntries(Object.entries(process.env).filter(([k]) => !k.startsWith('PG')));
  return new Promise((resolve) => {
    execFile(join(BIN as string, 'psql'), [url, '-wXAtc', 'show application_name'], { env: { ...clean, HOME: home, ...env }, timeout: 30_000 }, (err, stdout, stderr) => {
      resolve({ code: err === null ? 0 : typeof err.code === 'number' ? err.code : -1, stdout: stdout.trim(), stderr: stderr.trim() });
    });
  });
}

interface Both { cli: boolean; psql: boolean; code: number | null; message: string | null; app: string | null; psqlApp: string | null; psqlSaid: string }

/** The CLI (`version --json`, whose stub hello records its session) and psql on the same URL and variables. */
async function both(procs: Processes, server: TlsServer, home: string, params: string, env: Record<string, string> = {}, auth = 'ripresa', host = 'localhost'): Promise<Both> {
  const url = `postgresql://${auth}@${host}:${server.port}/postgres?${params}`;
  await server.sql('delete from public.seen');
  const r = await cli(procs, null, ['version', '--json'], { url, env: { ...UNSET, HOME: home, ...env } });
  const seen = await server.sql<{ app: string }>('select app from public.seen');
  const p = await psql(url, home, env);
  return {
    cli: r.code === 0, psql: p.code === 0, code: r.code,
    message: r.code === 0 ? null : (JSON.parse(r.stderr) as { error: { message: string } }).error.message,
    app: seen[0]?.app ?? null, psqlApp: p.code === 0 ? p.stdout : null, psqlSaid: p.stderr,
  };
}

test('CLI Astra review 3, B4: an empty sslrootcert, sslcrl, sslcert or sslkey is libpq\'s default file, alone, after a file and over its variable, and so is an empty variable: against a default root certificate that rejects the server and a default list that revokes it, the CLI connects exactly where psql does', { timeout: 300_000, skip: skipWithoutPg(BIN) }, async ({ procs }) => {
  const server = await startTlsServer(BIN, { signedByCa: true });
  const ca = server.ca as NonNullable<typeof server.ca>;
  const home = mkdtempSync('/tmp/ripresa-empty-home-');
  const dot = join(home, '.postgresql');
  const at = (params: string, env: Record<string, string> = {}, auth = 'ripresa') => both(procs, server, home, params, env, auth);
  const e = encodeURIComponent;
  try {
    mkdirSync(dot);
    // The default root certificate is the wrong CA: require checks against it, and both refuse.
    copyFileSync(server.otherCert, join(dot, 'root.crt'));
    const byRoot = { cli: false, psql: false, code: 3, message: expect.stringContaining(`failed the check against root certificate file ${join(dot, 'root.crt')}, which sslmode=require (sslmode in --url) makes`) };
    expect(await at('sslmode=require')).toMatchObject(byRoot);
    expect(await at('sslmode=require&sslrootcert=')).toMatchObject(byRoot);
    expect(await at(`sslmode=require&sslrootcert=${e(ca.cert)}&sslrootcert=`)).toMatchObject(byRoot);
    expect(await at('sslmode=require&sslrootcert=', { PGSSLROOTCERT: ca.cert })).toMatchObject(byRoot);
    expect(await at('sslmode=require', { PGSSLROOTCERT: '' })).toMatchObject(byRoot);
    // The right CA, named last, connects with both.
    expect(await at(`sslmode=require&sslrootcert=&sslrootcert=${e(ca.cert)}`)).toMatchObject({ cli: true, psql: true });

    // The right CA by default, and a default list that revokes the server's certificate.
    copyFileSync(ca.cert, join(dot, 'root.crt'));
    copyFileSync(ca.revoked, join(dot, 'root.crl'));
    const revoked = { cli: false, psql: false, code: 3, message: expect.stringContaining(`is revoked by revocation list ${join(dot, 'root.crl')} (the default)`) };
    expect(await at('sslmode=verify-ca&sslcrl=')).toMatchObject(revoked);
    expect(await at(`sslmode=verify-ca&sslcrl=${e(ca.clean)}&sslcrl=`)).toMatchObject(revoked);
    expect(await at('sslmode=verify-ca&sslcrl=', { PGSSLCRL: ca.clean })).toMatchObject(revoked);
    expect(await at('sslmode=verify-ca', { PGSSLCRL: '' })).toMatchObject(revoked);
    expect(await at(`sslmode=verify-ca&sslcrl=${e(ca.clean)}`)).toMatchObject({ cli: true, psql: true });
    rmSync(join(dot, 'root.crl'));

    // certuser logs in by certificate alone: the default certificate and key are its own, so an
    // empty sslcert or sslkey (alone, after a file, over its variable, or the variable empty) sends them.
    copyFileSync(server.clientCert, join(dot, 'postgresql.crt'));
    copyFileSync(server.clientKey, join(dot, 'postgresql.key'));
    chmodSync(join(dot, 'postgresql.key'), 0o600);
    const missing = join(home, 'missing');
    for (const [params, env] of [
      ['sslmode=require&sslcert=&sslkey=', {}],
      [`sslmode=require&sslcert=${e(server.clientCert)}&sslkey=`, {}],
      [`sslmode=require&sslcert=${e(missing)}&sslcert=`, {}],
      ['sslmode=require&sslcert=&sslkey=', { PGSSLCERT: missing, PGSSLKEY: missing }],
      ['sslmode=require', { PGSSLCERT: '', PGSSLKEY: '' }],
    ] as Array<[string, Record<string, string>]>) {
      expect({ params, env, ...(await at(params, env, 'certuser')) }).toMatchObject({ params, env, cli: true, psql: true });
    }
    // A default key others can read: both refuse it.
    chmodSync(join(dot, 'postgresql.key'), 0o644);
    expect(await at(`sslmode=require&sslcert=${e(server.clientCert)}&sslkey=`, {}, 'certuser')).toMatchObject({
      cli: false, psql: false, code: 2, message: expect.stringContaining(`private key ${join(dot, 'postgresql.key')} has group or world access`),
    });
  } finally {
    server.stop();
    rmSync(home, { recursive: true, force: true });
  }
});

test('CLI Astra review 3, B4: every other parameter the CLI reads takes libpq\'s empty-value rule, from the URL or an empty variable: the default with its variable unread (application_name, options, user, password, passfile, client_encoding, hostaddr, host), or refused (sslmode, channel_binding, connect_timeout), as psql does', { timeout: 300_000, skip: skipWithoutPg(BIN) }, async ({ procs }) => {
  const server = await startTlsServer(BIN);
  const home = mkdtempSync('/tmp/ripresa-empty-params-');
  const at = (params: string, env: Record<string, string> = {}, auth = 'ripresa', host = 'localhost') => both(procs, server, home, params, env, auth, host);
  try {
    // The operating system's user may log in; the password file knows pwuser's password, another file a wrong one.
    await server.sql(`do $$ begin create role ${quoteIdent(userInfo().username)} login; exception when duplicate_object then null; end $$`);
    writeFileSync(join(home, '.pgpass'), `*:*:*:pwuser:${PASSWORD}\n`, { mode: 0o600 });
    const wrongFile = join(home, 'wrong.pgpass');
    writeFileSync(wrongFile, '*:*:*:pwuser:wrong\n', { mode: 0o600 });

    // application_name: empty sends none, over PGAPPNAME and the CLI's own name; PGAPPNAME, when the URL doesn't say.
    expect(await at('sslmode=disable&application_name=', { PGAPPNAME: 'from-env' })).toMatchObject({ cli: true, psql: true, app: '', psqlApp: '' });
    expect(await at('sslmode=disable', { PGAPPNAME: '' })).toMatchObject({ cli: true, psql: true, app: '', psqlApp: '' });
    expect(await at('sslmode=disable', { PGAPPNAME: 'from-env' })).toMatchObject({ cli: true, psql: true, app: 'from-env', psqlApp: 'from-env' });
    // options: empty is none, PGOPTIONS (a setting the server doesn't know) unread.
    expect(await at('sslmode=disable&options=', { PGOPTIONS: '-c no_such_setting=1' })).toMatchObject({ cli: true, psql: true });
    // user: empty is the operating system's user, the URL's own (sslonly, refused without TLS) and PGUSER unread.
    expect(await at('sslmode=disable&user=', { PGUSER: 'sslonly' }, 'sslonly')).toMatchObject({ cli: true, psql: true });
    // password: empty is none, so the password file's, the URL's own and PGPASSWORD unread.
    expect(await at('sslmode=disable&password=', { PGPASSWORD: 'wrong' }, 'pwuser:wrong')).toMatchObject({ cli: true, psql: true });
    // passfile: empty is the default file, PGPASSFILE unread.
    expect(await at('sslmode=disable&passfile=', { PGPASSFILE: wrongFile }, 'pwuser')).toMatchObject({ cli: true, psql: true });
    // client_encoding and hostaddr: empty is the default, from the URL or the variable.
    expect(await at('sslmode=disable&client_encoding=&hostaddr=')).toMatchObject({ cli: true, psql: true });
    expect(await at('sslmode=disable', { PGCLIENTENCODING: '' })).toMatchObject({ cli: true, psql: true });
    // Refused, as libpq refuses an empty one, from the URL or the variable.
    for (const [params, env] of [
      ['sslmode=', {}], ['connect_timeout=10', { PGSSLMODE: '' }],
      ['sslmode=disable&channel_binding=', {}], ['sslmode=disable', { PGCHANNELBINDING: '' }],
      ['sslmode=disable&connect_timeout=', {}], ['sslmode=disable', { PGCONNECT_TIMEOUT: '' }],
    ] as Array<[string, Record<string, string>]>) {
      expect({ params, env, ...(await at(params, env)) }).toMatchObject({ params, env, cli: false, psql: false, code: 2, message: expect.stringContaining('is empty, which libpq refuses too') });
    }
    // host: empty is the default host, the URL's own and PGHOST unread. The CLI's default is
    // node-postgres's localhost, not libpq's socket directory (docs/cli.md, Connecting), so psql,
    // which looks in /tmp, isn't compared.
    expect(await at('sslmode=disable&host=', { PGHOST: 'nowhere.invalid' }, 'ripresa', 'nowhere.invalid')).toMatchObject({ cli: true });
  } finally {
    server.stop();
    rmSync(home, { recursive: true, force: true });
  }
});
