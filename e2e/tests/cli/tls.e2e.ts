// TLS with libpq's meaning (CLI Astra review 1, S1): sslmode's six modes with libpq's fallbacks,
// sslrootcert (system too), sslcert, sslkey and sslpassword, from the URL or PGSSLMODE,
// PGSSLROOTCERT, PGSSLCERT and PGSSLKEY, against a short-lived PostgreSQL with ssl = on, then off
// (tls-server.ts). pg_stat_ssl, recorded by a stub hello on the CLI's own session, proves which
// connections were encrypted. Every other security setting, and every value the CLI doesn't
// implement, is refused before connecting, exit 2. At 1887f27 node-postgres treated prefer, require
// and verify-ca as verify-full, never fell back, and read none of the PGSSL* variables but PGSSLMODE.

import { copyFileSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';

import { expect, test } from '../../fixtures/index.ts';
import type { Processes } from '../../fixtures/index.ts';
import { waitUntil } from '../../support/wait.ts';
import { cli } from './helpers.ts';
import { pgBin, skipWithoutPg, startTlsServer, type TlsServer } from './tls-server.ts';

const BIN = pgBin();

interface Outcome { code: number | null; ssl: boolean | null; dn: string | null; message: string | null }

/** `ripresa version --json` (whose stub hello records its session's pg_stat_ssl row): its exit, whether it was encrypted, and its error. */
async function run(procs: Processes, server: TlsServer, home: string, url: string, env: Record<string, string> = {}): Promise<Outcome> {
  await server.sql('delete from public.seen');
  const r = await cli(procs, null, ['version', '--json'], { url, env: { HOME: home, ...env } });
  const seen = await server.sql<{ ssl: boolean; client_dn: string | null }>('select ssl, client_dn from public.seen');
  return { code: r.code, ssl: seen[0]?.ssl ?? null, dn: seen[0]?.client_dn ?? null, message: r.code === 0 ? null : (JSON.parse(r.stderr) as { error: { message: string } }).error.message };
}

const encrypted = (ssl: boolean) => ({ code: 0, ssl, message: null });

test('TLS has libpq\'s meaning against a server with TLS on, then off: each mode, its fallback, the root certificate, the host name, client certificates and the PGSSL* variables, proven by pg_stat_ssl (CLI Astra review 1, S1)', { timeout: 180_000, skip: skipWithoutPg(BIN) }, async ({ procs }) => {
  const server = await startTlsServer(BIN);
  const home = mkdtempSync('/tmp/ripresa-tls-home-');
  const at = (url: string, env: Record<string, string> = {}) => run(procs, server, home, url, env);
  const u = (params: Record<string, string> = {}, user = 'ripresa', host = 'localhost') => server.url(user, host, params);
  try {
    // prefer, the default, encrypts when the server has TLS; disable never does.
    expect(await at(u())).toMatchObject(encrypted(true));
    expect(await at(u({ sslmode: 'disable' }))).toMatchObject(encrypted(false));
    // require encrypts without checking a self-signed certificate, unless a root certificate is given: then it checks the CA.
    expect(await at(u({ sslmode: 'require' }))).toMatchObject(encrypted(true));
    expect(await at(u({ sslmode: 'require', sslrootcert: server.otherCert }))).toMatchObject({
      code: 3, ssl: null, message: expect.stringMatching(new RegExp(`^the server's certificate at localhost:\\d+, database postgres, user ripresa failed the check against root certificate file ${server.otherCert}, which sslmode=require \\(sslmode in --url\\) makes: `)),
    });
    expect(await at(u({ sslmode: 'require', sslrootcert: server.serverCert }))).toMatchObject(encrypted(true));
    // verify-ca: the wrong CA is refused, the right one accepted, whatever the host name.
    expect(await at(u({ sslmode: 'verify-ca', sslrootcert: server.otherCert }))).toMatchObject({ code: 3, ssl: null, message: expect.stringContaining('failed the check against root certificate file') });
    expect(await at(u({ sslmode: 'verify-ca', sslrootcert: server.serverCert }, 'ripresa', '127.0.0.1'))).toMatchObject(encrypted(true));
    // verify-full: the certificate names localhost alone, so 127.0.0.1 is refused.
    expect(await at(u({ sslmode: 'verify-full', sslrootcert: server.serverCert }, 'ripresa', '127.0.0.1'))).toMatchObject({
      code: 3, ssl: null, message: expect.stringContaining("doesn't name the host 127.0.0.1, and sslmode=verify-full (sslmode in --url) checks that it does"),
    });
    expect(await at(u({ sslmode: 'verify-full', sslrootcert: server.serverCert }))).toMatchObject(encrypted(true));
    // sslrootcert=system implies verify-full against the system's CAs, which don't know this certificate.
    expect(await at(u({ sslrootcert: 'system' }))).toMatchObject({ code: 3, ssl: null, message: expect.stringContaining("failed the check against the system's root certificates (sslrootcert=system), which sslmode=verify-full (the default with sslrootcert=system") });
    // The variables, when the URL doesn't say.
    expect(await at(u(), { PGSSLMODE: 'verify-ca', PGSSLROOTCERT: server.serverCert })).toMatchObject(encrypted(true));
    expect(await at(u(), { PGSSLMODE: 'verify-ca', PGSSLROOTCERT: server.otherCert })).toMatchObject({ code: 3, message: expect.stringContaining('which sslmode=verify-ca (PGSSLMODE) makes') });
    // Client certificates: certuser logs in by certificate alone, from the variables or from the URL with an encrypted key.
    expect(await at(u({}, 'certuser'), { PGSSLMODE: 'require', PGSSLCERT: server.clientCert, PGSSLKEY: server.clientKey })).toMatchObject({ code: 0, ssl: true, dn: '/CN=certuser' });
    expect(await at(u({ sslmode: 'require', sslcert: server.clientCert, sslkey: server.clientKeyEncrypted, sslpassword: server.passphrase }, 'certuser'))).toMatchObject({ code: 0, ssl: true, dn: '/CN=certuser' });
    expect(await at(u({ sslmode: 'require' }, 'certuser'))).toMatchObject({ code: 3, ssl: null });
    // allow tries plaintext first, then TLS when the server refuses plaintext (sslonly, by pg_hba).
    expect(await at(u({ sslmode: 'allow' }))).toMatchObject(encrypted(false));
    expect(await at(u({ sslmode: 'allow' }, 'sslonly'))).toMatchObject(encrypted(true));
    expect(await at(u({ sslmode: 'disable' }, 'sslonly'))).toMatchObject({ code: 3, ssl: null });
    // ~/.postgresql/root.crt, when it exists, is checked too: require then refuses the wrong CA, and
    // prefer falls back to plaintext, as libpq's do.
    mkdirSync(join(home, '.postgresql'));
    copyFileSync(server.otherCert, join(home, '.postgresql', 'root.crt'));
    expect(await at(u({ sslmode: 'require' }))).toMatchObject({ code: 3, message: expect.stringContaining(`root certificate file ${join(home, '.postgresql', 'root.crt')}`) });
    expect(await at(u())).toMatchObject(encrypted(false));
    copyFileSync(server.serverCert, join(home, '.postgresql', 'root.crt'));
    expect(await at(u({ sslmode: 'verify-ca' }))).toMatchObject(encrypted(true));
    rmSync(join(home, '.postgresql'), { recursive: true, force: true });

    // TLS off: prefer and allow connect in plaintext, require refuses.
    await server.sql('alter system set ssl = off');
    await server.sql('select pg_reload_conf()');
    await waitUntil(async () => ((await server.sql<{ ssl: string }>('show ssl'))[0]?.ssl === 'off' ? true : undefined), 'ssl never turned off', { timeoutMs: 30_000, intervalMs: 100 });
    expect(await at(u())).toMatchObject(encrypted(false));
    expect(await at(u({ sslmode: 'allow' }))).toMatchObject(encrypted(false));
    expect(await at(u({ sslmode: 'require' }))).toMatchObject({
      code: 3, ssl: null, message: expect.stringMatching(/^the server at localhost:\d+, database postgres, user ripresa doesn't support TLS, and sslmode=require \(sslmode in --url\) needs it$/),
    });
    expect(await at(u(), { PGSSLMODE: 'verify-full', PGSSLROOTCERT: server.serverCert })).toMatchObject({ code: 3, message: expect.stringContaining("doesn't support TLS, and sslmode=verify-full (PGSSLMODE) needs it") });
  } finally {
    server.stop();
    rmSync(home, { recursive: true, force: true });
  }
});

test('CLI Astra review 2, B1: a repeated URL parameter takes its last value, as libpq\'s does, and the URL wins over the variables: Astra\'s three URLs never connect with less security than their last value asks for, the same parameters in the opposite order connect with what their last value asks for, and node-postgres gets each parameter once, decoded as libpq decodes it, proven by pg_stat_ssl', { timeout: 180_000, skip: skipWithoutPg(BIN) }, async ({ procs }) => {
  const server = await startTlsServer(BIN);
  const home = mkdtempSync('/tmp/ripresa-tls-home-');
  const at = (url: string, env: Record<string, string> = {}) => run(procs, server, home, url, env);
  // The query as written, repeats and all.
  const raw = (query: string, path = 'postgres') => `postgresql://ripresa@localhost:${server.port}/${path}?${query}`;
  const right = encodeURIComponent(server.serverCert);
  const wrong = encodeURIComponent(server.otherCert);
  try {
    // Astra's three URLs, which psql refuses (at 7a19862 the CLI took each parameter's first value and connected).
    expect(await at(raw(`sslmode=disable&sslmode=verify-full&sslrootcert=${wrong}`))).toMatchObject({ code: 3, ssl: null, message: expect.stringContaining(`failed the check against root certificate file ${server.otherCert}, which sslmode=verify-full (sslmode in --url) makes`) });
    expect(await at(raw(`sslmode=verify-full&sslrootcert=${right}&sslrootcert=${wrong}`))).toMatchObject({ code: 3, ssl: null, message: expect.stringContaining(`failed the check against root certificate file ${server.otherCert}`) });
    const binding = await at(raw('channel_binding=disable&channel_binding=require'));
    expect({ connected: binding.code === 0, ssl: binding.ssl }).toEqual({ connected: false, ssl: null });
    // The same parameters in the opposite order: what the last value asks for.
    expect(await at(raw(`sslmode=verify-full&sslmode=disable&sslrootcert=${wrong}`))).toMatchObject(encrypted(false));
    expect(await at(raw(`sslmode=verify-full&sslrootcert=${wrong}&sslrootcert=${right}`))).toMatchObject(encrypted(true));
    expect(await at(raw('channel_binding=require&channel_binding=disable'))).toMatchObject(encrypted(true));
    // libpq reads ssl=true as sslmode=require, in its place among the repeats.
    expect(await at(raw('ssl=true'))).toMatchObject(encrypted(true));
    expect(await at(raw('ssl=true&sslmode=disable'))).toMatchObject(encrypted(false));
    expect(await at(raw('sslmode=disable&ssl=true'))).toMatchObject(encrypted(true));
    // The URL wins over the variables, the variables over the defaults.
    expect(await at(raw('sslmode=require'), { PGSSLMODE: 'disable' })).toMatchObject(encrypted(true));
    expect(await at(raw('sslmode=disable'), { PGSSLMODE: 'require' })).toMatchObject(encrypted(false));
    expect(await at(raw('application_name=e2e'), { PGSSLMODE: 'disable' })).toMatchObject(encrypted(false));
    // node-postgres gets the last application_name, with '+' kept as libpq keeps it (URLSearchParams reads a space).
    expect(await at(raw('application_name=first&application_name=a+b%20c'))).toMatchObject(encrypted(true));
    expect(await server.sql('select app from public.seen')).toEqual([{ app: 'a+b c' }]);
    // dbname wins over the path, as in libpq (node-postgres would ignore it and use the path).
    expect(await at(raw('dbname=nonexistent&dbname=postgres', 'nonexistent'))).toMatchObject(encrypted(true));
  } finally {
    server.stop();
    rmSync(home, { recursive: true, force: true });
  }
});

test('a TLS setting or value the CLI doesn\'t implement is refused before connecting, exit 2, and so is a weaker sslmode with sslrootcert=system, a missing root certificate and a private key others can read (CLI Astra review 1, S1)', async ({ procs }) => {
  const dir = mkdtempSync('/tmp/ripresa-tls-refused-');
  try {
    writeFileSync(join(dir, 'client.crt'), 'not read');
    writeFileSync(join(dir, 'client.key'), 'not read', { mode: 0o644 });
    // Nothing listens on port 1: a run that got as far as connecting exits 3.
    const base = 'postgresql://ripresa@127.0.0.1:1/postgres';
    const refused: Array<[string, Record<string, string>, string]> = [
      // Named, never shown: a value may be a secret (final review B3; secrets.e2e.ts).
      ['?sslmode=no-verify', {}, "sslmode in --url: the sslmode given isn't one of libpq's modes"],
      ['', { PGSSLMODE: 'verify' }, "PGSSLMODE: the sslmode given isn't one of libpq's modes"],
      ['?sslnegotiation=direct', {}, "sslnegotiation in --url: sslnegotiation isn't implemented by the CLI at the value given (it accepts postgres), and it won't connect other than as asked"],
      ['?gssencmode=require', {}, "gssencmode in --url: gssencmode isn't implemented by the CLI at the value given (it accepts disable)"],
      ['', { PGGSSENCMODE: 'prefer' }, "PGGSSENCMODE: gssencmode isn't implemented by the CLI at the value given"],
      ['?sslcrldir=/tmp/crls', {}, "sslcrldir in --url: sslcrldir isn't implemented by the CLI"],
      ['', { PGSSLCRLDIR: '/tmp/crls' }, "PGSSLCRLDIR: sslcrldir isn't implemented by the CLI"],
      ['?channel_binding=bound', {}, "channel_binding in --url: the channel_binding given isn't one of libpq's values (disable, prefer, require)"],
      ['?ssl=1', {}, "ssl in --url: ssl isn't a libpq connection parameter (it is node-postgres's; the CLI reads libpq's sslmode), and libpq refuses it"],
      // CLI Astra review 2, B1: every parameter as libpq reads it, the last occurrence winning.
      ['?statement_timeout=1000', {}, "statement_timeout in --url: statement_timeout isn't a libpq connection parameter"],
      ['?sslmode', {}, 'a URL query parameter without "=", which libpq refuses'],
      ['?sslmode=require=x', {}, 'an extra "=" in the URL query parameter sslmode, which libpq refuses'],
      ['?sslmode=%zz', {}, 'a malformed %-escape'],
      ['?sslmode=disable&sslmode=verify', {}, "sslmode in --url: the sslmode given isn't one of libpq's modes"],
      ['?gssencmode=disable&gssencmode=prefer', {}, "gssencmode in --url: gssencmode isn't implemented by the CLI at the value given"],
      ['?hostaddr=127.0.0.1', {}, "hostaddr in --url: hostaddr isn't implemented by the CLI"],
      ['', { PGHOSTADDR: '127.0.0.1' }, "PGHOSTADDR: hostaddr isn't implemented by the CLI"],
      ['?keepalives=0', {}, "keepalives in --url: keepalives isn't implemented by the CLI at the value given (it accepts 1)"],
      ['?client_encoding=LATIN1', {}, "client_encoding isn't implemented by the CLI at the value given (it accepts UTF8)"],
      // CLI Astra review 3, B4: an empty value libpq refuses is refused (tls-empty.e2e.ts compares each with psql).
      ['?sslmode=', {}, 'sslmode in --url: sslmode is empty, which libpq refuses too'],
      ['', { PGSSLMODE: '' }, 'PGSSLMODE: sslmode is empty, which libpq refuses too'],
      ['?keepalives=', {}, 'keepalives in --url: keepalives is empty, which libpq refuses too'],
      ['?sslsni=', {}, "sslsni in --url: sslsni isn't implemented by the CLI at the value given (it accepts 1)"],
      ['?host=a,b', {}, 'several hosts or ports'],
      ['?connect_timeout=soon', {}, "connect_timeout in --url: the connect_timeout given isn't an integer number of seconds"],
      ['', { PGTZ: 'UTC' }, "PGTZ is set: libpq sends it as a session setting, which the CLI doesn't"],
      ['?sslrootcert=system&sslmode=require', {}, 'sslrootcert=system (sslrootcert in --url) needs sslmode=verify-full, as in libpq 16, but sslmode in --url says require'],
      ['?sslmode=verify-ca&sslrootcert=/nonexistent/root.crt', {}, 'root certificate file /nonexistent/root.crt (sslrootcert in --url) does not exist'],
      [`?sslmode=require&sslcert=${join(dir, 'client.crt')}&sslkey=${join(dir, 'client.key')}`, {}, `private key ${join(dir, 'client.key')} has group or world access`],
    ];
    for (const [query, env, says] of refused) {
      const r = await cli(procs, null, ['version', '--json'], { url: `${base}${query}`, env: { HOME: dir, ...env } });
      expect({ query, env, code: r.code, error: (JSON.parse(r.stderr) as { error: { kind: string; message: string } }).error }).toMatchObject({
        query, env, code: 2, error: { kind: 'usage', message: expect.stringContaining(says) },
      });
    }
    // libpq's defaults, spelled out, are what the CLI does: they pass, and the run goes on to connect.
    // So are the empty values libpq reads as not given (B4).
    const accepted = await cli(procs, null, ['version', '--json'], { url: `${base}?sslnegotiation=postgres&gssencmode=disable&channel_binding=prefer&sslsni=1&sslmode=disable&connect_timeout=5&client_encoding=utf-8&target_session_attrs=any&krbsrvname=postgres&hostaddr=&replication=&sslcrldir=&requirepeer=&gssdelegation=&client_encoding=`, env: { HOME: dir, PGSSLKEY: '', PGHOSTADDR: '' } });
    expect({ code: accepted.code, kind: (JSON.parse(accepted.stderr) as { error: { kind: string } }).error.kind }).toEqual({ code: 3, kind: 'connection' });
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
