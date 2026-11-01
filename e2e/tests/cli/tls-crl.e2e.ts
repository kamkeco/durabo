// CLI slice 5, item 6 (STATUS, "The CLI's slice 4, the builder's questions": CRLs): sslcrl, else
// PGSSLCRL, else libpq's default ~/.postgresql/root.crl, checked as libpq checks it, against a
// server whose certificate a test CA signed (tls-server.ts, signedByCa) and two lists from that CA,
// one revoking the server's certificate: a revoked certificate is refused, one that isn't connects,
// pg_stat_ssl proving the encryption. As in libpq the list applies only with a root certificate
// file, a list that doesn't exist checks nothing, and sslcrldir stays refused. At 7a19862 sslcrl
// was refused with exit 2, and so was any root.crl beside a checked certificate.

import { copyFileSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';

import { expect, test } from '../../fixtures/index.ts';
import { cli } from './helpers.ts';
import { pgBin, startTlsServer } from './tls-server.ts';

const BIN = pgBin();

test('CLI slice 5, item 6: sslcrl, PGSSLCRL and the default ~/.postgresql/root.crl: a revoked server certificate is refused, one that isn\'t revoked connects, only with a root certificate file as in libpq; sslcrldir stays refused', { timeout: 180_000, skip: BIN === undefined ? 'no initdb and pg_ctl found: set RIPRESA_E2E_PG_BIN' : false }, async ({ procs }) => {
  const server = await startTlsServer(BIN as string, { signedByCa: true });
  const ca = server.ca as NonNullable<typeof server.ca>;
  const home = mkdtempSync('/tmp/ripresa-crl-home-');
  const bare = mkdtempSync('/tmp/ripresa-crl-bare-');
  const at = async (url: string, env: Record<string, string> = {}, h = home) => {
    await server.sql('delete from public.seen');
    const r = await cli(procs, null, ['version', '--json'], { url, env: { HOME: h, ...env } });
    const seen = await server.sql<{ ssl: boolean }>('select ssl from public.seen');
    const err = r.stderr === '' ? {} : (JSON.parse(r.stderr) as { error?: { message: string }; warnings?: string[] });
    return { code: r.code, ssl: seen[0]?.ssl ?? null, message: err.error?.message ?? null, warnings: err.warnings ?? [] };
  };
  const u = (params: Record<string, string>) => server.url('ripresa', 'localhost', params);
  const verified = { code: 0, ssl: true, message: null, warnings: [] };
  const revoked = (list: string) => ({ code: 3, ssl: null, message: expect.stringContaining(`the server's certificate at localhost:${server.port}, database postgres, user ripresa is revoked by revocation list ${list}`) });
  try {
    // The CA alone verifies the certificate; a list revoking it refuses it, from the URL or PGSSLCRL.
    expect(await at(u({ sslmode: 'verify-full', sslrootcert: ca.cert }))).toEqual(verified);
    expect(await at(u({ sslmode: 'verify-full', sslrootcert: ca.cert, sslcrl: ca.revoked }))).toMatchObject(revoked(`${ca.revoked} (sslcrl in --url)`));
    expect(await at(u({ sslmode: 'verify-ca', sslrootcert: ca.cert }), { PGSSLCRL: ca.revoked })).toMatchObject(revoked(`${ca.revoked} (PGSSLCRL)`));
    // A list that doesn't revoke it: connected, verified.
    expect(await at(u({ sslmode: 'verify-full', sslrootcert: ca.cert, sslcrl: ca.clean }))).toEqual(verified);
    expect(await at(u({ sslmode: 'verify-ca', sslrootcert: ca.cert }), { PGSSLCRL: ca.clean })).toEqual(verified);
    // The URL's last occurrence wins, and the URL wins over the variable (B1).
    expect(await at(`${u({ sslmode: 'verify-ca', sslrootcert: ca.cert })}&sslcrl=${ca.clean}&sslcrl=${ca.revoked}`)).toMatchObject({ code: 3 });
    expect(await at(u({ sslmode: 'verify-ca', sslrootcert: ca.cert, sslcrl: ca.clean }), { PGSSLCRL: ca.revoked })).toEqual(verified);

    // libpq's defaults: ~/.postgresql/root.crt, with ~/.postgresql/root.crl beside it.
    mkdirSync(join(home, '.postgresql'));
    copyFileSync(ca.cert, join(home, '.postgresql', 'root.crt'));
    copyFileSync(ca.revoked, join(home, '.postgresql', 'root.crl'));
    const crlFile = join(home, '.postgresql', 'root.crl');
    expect(await at(u({ sslmode: 'verify-ca' }))).toMatchObject(revoked(`${crlFile} (the default)`));
    // require with a root certificate file checks the CA, and so the list; prefer then falls back to plaintext, as libpq's does.
    expect(await at(u({ sslmode: 'require' }))).toMatchObject(revoked(`${crlFile} (the default)`));
    expect(await at(u({}))).toEqual({ ...verified, ssl: false });
    // sslcrl replaces the default list, an empty one doesn't.
    expect(await at(u({ sslmode: 'verify-ca', sslcrl: ca.clean }))).toEqual(verified);
    expect(await at(u({ sslmode: 'verify-ca', sslcrl: '' }))).toMatchObject(revoked(`${crlFile} (the default)`));
    copyFileSync(ca.clean, join(home, '.postgresql', 'root.crl'));
    expect(await at(u({ sslmode: 'verify-ca' }))).toEqual(verified);

    // A list that doesn't exist checks nothing, as in libpq; named by sslcrl, it is a warning.
    const missing = join(bare, 'missing.crl');
    expect(await at(u({ sslmode: 'verify-ca', sslrootcert: ca.cert, sslcrl: missing }), {}, bare)).toEqual({
      ...verified, warnings: [`sslcrl in --url: sslcrl=${missing} doesn't exist, so the server's certificate isn't checked for revocation (libpq goes on without it too)`],
    });
    // Without a root certificate file nothing is verified, so no list applies (libpq loads none).
    expect(await at(u({ sslmode: 'require', sslcrl: ca.revoked }), {}, bare)).toEqual(verified);
    // A file that isn't a PEM revocation list is refused, where libpq would check nothing.
    const junk = join(bare, 'junk.crl');
    writeFileSync(junk, 'not a revocation list\n');
    expect(await at(u({ sslmode: 'verify-ca', sslrootcert: ca.cert, sslcrl: junk }), {}, bare)).toMatchObject({ code: 2, ssl: null, message: expect.stringContaining(`${junk} (sslcrl in --url) isn't a PEM certificate revocation list`) });
    // sslcrldir stays refused.
    expect(await at(u({ sslmode: 'verify-ca', sslrootcert: ca.cert, sslcrldir: bare }), {}, bare)).toMatchObject({ code: 2, ssl: null, message: expect.stringContaining(`sslcrldir in --url: sslcrldir=${bare} isn't implemented by the CLI`) });
  } finally {
    server.stop();
    rmSync(home, { recursive: true, force: true });
    rmSync(bare, { recursive: true, force: true });
  }
});
