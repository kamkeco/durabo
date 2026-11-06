// CLI Astra review 3, S9: the URL's query is %-decoded on bytes, as libpq decodes it: unescaped
// UTF-8 keeps its bytes (at e1099db a Latin-1 round trip sent caf\xef\xbf\xbd for café, where psql
// sends caf\xc3\xa9, and cut characters past U+00FF to one byte), and escaped UTF-8 decodes the
// same. Compared with psql on a private server (tls-server.ts), through the application_name its
// stub hello records and through a password: a role whose password isn't ASCII logs in with it,
// raw or escaped, as with psql. Bytes that aren't UTF-8 (a %E9 alone) are refused, exit 2, never
// shown: libpq sends them as they are, which the CLI can't.

import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';

import { expect, test } from '../../fixtures/index.ts';
import { cli } from './helpers.ts';
import { pgBin, psql, skipWithoutPg, startTlsServer } from './tls-server.ts';

const BIN = pgBin();

test('CLI Astra review 3, S9: unescaped and escaped UTF-8 in the URL\'s query reach the server as psql sends them, an application_name and a password alike; bytes that aren\'t UTF-8 are refused', { timeout: 180_000, skip: skipWithoutPg(BIN) }, async ({ procs }) => {
  const server = await startTlsServer(BIN);
  const home = mkdtempSync('/tmp/ripresa-utf8-home-');
  try {
    const secret = 'pässwörd-日本';
    await server.sql(`create role uniuser login password '${secret}'`);
    writeFileSync(join(server.dir, 'data', 'pg_hba.conf'), ['local all all trust', 'host all uniuser all scram-sha-256', 'host all all all trust', ''].join('\n'));
    await server.sql('select pg_reload_conf()');

    // The application_name the server got from each, after a first one the last replaces.
    const app = async (value: string) => {
      const url = `postgresql://ripresa@localhost:${server.port}/postgres?sslmode=disable&application_name=first&application_name=${value}`;
      await server.sql('delete from public.seen');
      const r = await cli(procs, null, ['version', '--json'], { url, env: { HOME: home } });
      const seen = await server.sql<{ app: string }>('select app from public.seen');
      const p = await psql(BIN as string, url, home);
      return { value, code: r.code, cli: seen[0]?.app ?? null, psql: p.code === 0 ? p.stdout : p.stderr };
    };
    const raw = ['café', '日本語', '🦊', 'mixed-é%C3%A9'];
    const escaped = ['caf%C3%A9', '%E6%97%A5%E6%9C%AC%E8%AA%9E', '%F0%9F%A6%8A', 'mixed-%C3%A9é'];
    const seen: Record<string, string | null> = {};
    for (const value of [...raw, ...escaped, 'a+b%20c', 'first%26last']) {
      const got = await app(value);
      expect(got).toEqual({ value, code: 0, cli: got.psql, psql: got.psql });
      seen[value] = got.cli;
    }
    // A raw value reaches the server as its escaped form does: its UTF-8 bytes, never U+FFFD's.
    raw.forEach((value, i) => expect({ value, got: seen[value] }).toEqual({ value, got: seen[escaped[i] as string] }));
    expect(seen['café']).not.toContain('\\xef\\xbf\\xbd');

    // A password that isn't ASCII, raw or escaped: both log in by SCRAM with it.
    for (const password of [secret, encodeURIComponent(secret)]) {
      const url = `postgresql://uniuser@localhost:${server.port}/postgres?sslmode=disable&password=${password}`;
      const r = await cli(procs, null, ['version', '--json'], { url, env: { HOME: home } });
      const p = await psql(BIN as string, url, home, {}, 'select current_user');
      expect({ password: password === secret ? 'raw' : 'escaped', cli: r.code, psql: p.stdout }).toEqual({ password: password === secret ? 'raw' : 'escaped', cli: 0, psql: 'uniuser' });
    }

    // Bytes that aren't UTF-8: refused before connecting, the value not shown.
    for (const query of ['application_name=%E9', `password=${encodeURIComponent(secret)}%FF`]) {
      const r = await cli(procs, null, ['version', '--json'], { url: `postgresql://uniuser@localhost:${server.port}/postgres?${query}`, env: { HOME: home } });
      const error = (JSON.parse(r.stderr) as { error: { message: string } }).error.message;
      expect({ query, code: r.code, error }).toEqual({ query, code: 2, error: "--url: a URL query parameter isn't UTF-8 once %-decoded: libpq would send its bytes as they are, which the CLI can't" });
    }
  } finally {
    server.stop();
    rmSync(home, { recursive: true, force: true });
  }
});
