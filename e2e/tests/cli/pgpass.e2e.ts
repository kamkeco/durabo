// The password file, matched as libpq matches it (fe-connect.c, passwordFromFile and
// pwdfMatchesString), in CLI review 2's four edge cases (N7) and the controls of its unit probe,
// run as the CLI's process against crafted files: a `localhost` line matches no host or a default
// socket directory only; `*` is a wildcard only as a whole raw field, so `\*` is a literal star;
// the password ends at the first unescaped colon; an empty PGPASSWORD counts as unset.

import { existsSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { connect, createServer, type Socket } from 'node:net';
import { join } from 'node:path';

import { expect, test } from '../../fixtures/index.ts';
import { quoteIdent } from '../security/helpers.ts';
import { cli, withLoginRoles } from './helpers.ts';

/**
 * Listens at `<dir>/.s.PGSQL.<port>`, the socket a server with that socket directory and port
 * listens at, and forwards each connection to the test server over TCP. Returns its closer.
 */
async function socketProxy(directUrl: string, dir: string, port: number): Promise<() => Promise<void>> {
  const upstream = new URL(directUrl);
  const sockets = new Set<Socket>();
  const server = createServer((client) => {
    const pg = connect(Number(upstream.port), upstream.hostname);
    for (const s of [client, pg]) {
      sockets.add(s);
      s.on('error', () => undefined);
      s.on('close', () => sockets.delete(s));
    }
    client.pipe(pg);
    pg.pipe(client);
  });
  const path = join(dir, `.s.PGSQL.${port}`);
  await new Promise<void>((resolve, reject) => {
    server.once('error', reject);
    server.listen(path, () => resolve());
  });
  return async () => {
    for (const s of sockets) s.destroy();
    await new Promise<void>((resolve) => server.close(() => resolve()));
    rmSync(path, { force: true });
  };
}

/** A port whose socket file isn't in /tmp, so the stand-in for /tmp's server takes no one's. */
function freeSocketPort(): number {
  for (;;) {
    const port = 20_000 + Math.floor(Math.random() * 40_000);
    if (!existsSync(`/tmp/.s.PGSQL.${port}`)) return port;
  }
}

test('the password file matches libpq: localhost only for no host or a default socket directory, a literal \\*, the password up to its first unescaped colon, an empty PGPASSWORD unset (CLI review 2, N7)', async ({ db, procs }) => {
  // Under /tmp, not os.tmpdir(): a socket's path must stay under 104 bytes. The directory itself
  // is no default socket directory.
  const dir = mkdtempSync('/tmp/ripresa-cli-n7-');
  const closers: Array<() => Promise<void>> = [];
  try {
    await withLoginRoles(db, { n7: ['observer'] }, async (urls, roles) => {
      const role = roles.n7 as string;
      const tcp = new URL(urls.n7 as string);
      tcp.password = '';
      const port = tcp.port;
      const file = join(dir, 'pgpass');
      const got: Record<string, string> = {};
      const want: Record<string, string> = {};
      /** What `version --json` did through `url`, with `lines` as the password file, against what libpq does. */
      const check = async (name: string, expected: 'connected' | 'no password', lines: string, url: string, env: Record<string, string> = {}) => {
        writeFileSync(file, lines, { mode: 0o600 });
        const r = await cli(procs, null, ['version', '--json'], { url, env: { PGPASSFILE: file, ...env } });
        want[name] = expected;
        got[name] = r.code === 0 ? 'connected' : r.code === 3 && /authentication failed/.test(r.stderr) ? 'no password' : `exit ${r.code}: ${r.stderr}`;
      };
      const line = (host: string, p: string, password: string) => `${host}:${p}:${db.name}:${role}:${password}\n`;
      const url = tcp.toString();

      // (a) A socket in a directory that isn't a default one: a `localhost` line doesn't match it
      // (the review sent pw1 there); one naming the directory does. In /tmp, a default socket
      // directory, a `localhost` line matches, as with no host.
      const other = freeSocketPort();
      closers.push(await socketProxy(db.directUrl, dir, other));
      const elsewhere = `postgresql://${role}@localhost/${db.name}?host=${encodeURIComponent(dir)}&port=${other}`;
      await check('a: localhost line, socket in another directory', 'no password', line('localhost', String(other), 'secret'), elsewhere);
      await check('a: that directory\'s line', 'connected', line(dir, String(other), 'secret'), elsewhere);
      const inTmp = freeSocketPort();
      closers.push(await socketProxy(db.directUrl, '/tmp', inTmp));
      const tmpUrl = `postgresql://${role}@localhost/${db.name}?host=%2Ftmp&port=${inTmp}`;
      await check('a: localhost line, socket in /tmp', 'connected', line('localhost', String(inTmp), 'secret'), tmpUrl);

      // (b) `\*` is a literal star, which no host or port is (the review got pw2); a bare `*`
      // matches any.
      await check('b: \\* as the host', 'no password', line('\\*', port, 'secret'), url);
      await check('b: \\* as the port', 'no password', line('127.0.0.1', '\\*', 'secret'), url);
      await check('b: * as the host', 'connected', line('*', port, 'secret'), url);

      // (c) The password ends at the first unescaped colon (the review got "abc:def"); an escaped
      // colon and backslash are part of it.
      await check('c: secret:more', 'connected', line('127.0.0.1', port, 'secret:not-part-of-it'), url);
      await db.query(`alter role ${quoteIdent(role)} password 'p:w\\'`);
      await check('c: p\\:w\\\\ for p:w\\', 'connected', line('127.0.0.1', port, 'p\\:w\\\\'), url);
      await check('c: p:w\\ for p:w\\', 'no password', line('127.0.0.1', port, 'p:w\\'), url);
      await db.query(`alter role ${quoteIdent(role)} password 'secret'`);

      // (d) An empty PGPASSWORD counts as unset: the file is read (the review got undefined).
      await check('d: PGPASSWORD empty', 'connected', line('127.0.0.1', port, 'secret'), url, { PGPASSWORD: '' });

      // The probe's controls: comments, CRLF and the first match winning; four fields are no line.
      const crlf = `#${line('127.0.0.1', port, 'wrong').trimEnd()}\r\n${line('127.0.0.1', '*', 'secret').trimEnd()}\r\n${line('127.0.0.1', port, 'later')}`;
      await check('comment, CRLF, first match', 'connected', crlf, url);
      await check('four fields', 'no password', `127.0.0.1:${port}:${db.name}:${role}\n`, url);
      expect(got).toEqual(want);
    });
  } finally {
    for (const close of closers) await close();
    rmSync(dir, { recursive: true, force: true });
  }
});
