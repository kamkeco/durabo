// The TLS tests' server has a port of its own (CLI slice 8, item 5). tls.e2e.ts, tls-empty.e2e.ts
// and tls-crl.e2e.ts failed with certificate errors in a run that overlapped another branch's
// suite, and passed alone: tls-server.ts picked a free port, released it, and started PostgreSQL
// on it seconds later, and PostgreSQL starts when it binds either of localhost's addresses. Here
// another listener holds 127.0.0.1 at the port the server is given first, as a run beside it would
// after the pick: at e8c83632 (its start given that port) the server came up there on ::1 alone,
// and a client of localhost:port met the other listener at 127.0.0.1.

import { mkdtempSync, rmSync } from 'node:fs';
import { createServer, type AddressInfo } from 'node:net';
import { basename } from 'node:path';

import { expect, test } from '../../fixtures/index.ts';
import { cli } from './helpers.ts';
import { ownsLocalhost, pgBin, skipWithoutPg, startTlsServer } from './tls-server.ts';

const BIN = pgBin();

test('a TLS test server given a port another listener holds at 127.0.0.1 moves to one every address of localhost reaches it at, where the CLI verifies its certificate (CLI slice 8, item 5)', { timeout: 120_000, skip: skipWithoutPg(BIN) }, async ({ procs }) => {
  const other = createServer((socket) => socket.destroy());
  await new Promise<void>((resolve) => other.listen(0, '127.0.0.1', resolve));
  const taken = (other.address() as AddressInfo).port;
  const home = mkdtempSync('/tmp/ripresa-tls-port-home-');
  try {
    const server = await startTlsServer(BIN, { port: taken });
    try {
      expect({ moved: server.port !== taken, owns: await ownsLocalhost(server.port, basename(server.dir)) }).toEqual({ moved: true, owns: true });
      const r = await cli(procs, null, ['version', '--json'], { url: server.url('ripresa', 'localhost', { sslmode: 'verify-full', sslrootcert: server.serverCert }), env: { HOME: home } });
      expect(r.code, r.stderr).toBe(0);
      expect(await server.sql('select ssl from public.seen')).toEqual([{ ssl: true }]);
    } finally {
      server.stop();
    }
  } finally {
    rmSync(home, { recursive: true, force: true });
    await new Promise((resolve) => other.close(resolve));
  }
});
