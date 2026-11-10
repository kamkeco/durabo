// The TLS tests' server has a port of its own (CLI slice 8, item 5). tls.e2e.ts, tls-empty.e2e.ts
// and tls-crl.e2e.ts failed with certificate errors in a run that overlapped another branch's
// suite, and passed alone: tls-server.ts picked a free port, released it, and started PostgreSQL
// on it seconds later, and PostgreSQL starts when it binds either of localhost's addresses. Here
// another listener holds 127.0.0.1 at the port the server is given first, as a run beside it would
// after the pick: at e8c83632 (its start given that port) the server came up there on ::1 alone,
// and a client of localhost:port met the other listener at 127.0.0.1.

import { spawn } from 'node:child_process';
import { mkdtempSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { createServer, type AddressInfo } from 'node:net';
import { basename, join } from 'node:path';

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

/** Whether another listener can bind 127.0.0.1 at `port` (and then lets it go). */
function bindable(port: number): Promise<boolean> {
  const intruder = createServer((socket) => socket.destroy());
  return new Promise((resolve) => {
    intruder.once('error', () => resolve(false));
    intruder.listen(port, '127.0.0.1', () => intruder.close(() => resolve(true)));
  });
}

// CLI Astra review 6, B2 (its review-tls-gap.e2e.ts): the run holding 127.0.0.1 exits after
// PostgreSQL started on ::1 alone and before the ownership check. At 1a60a12a the check took the
// refused 127.0.0.1 for an address nobody listens on and kept the port, which another run could
// then bind at 127.0.0.1.
test('a TLS test server given a port a listener holds at 127.0.0.1 until just after the start moves to one every address of localhost reaches it at, none left for another run to bind (CLI Astra review 6, B2)', { timeout: 120_000, skip: skipWithoutPg(BIN) }, async () => {
  const real = BIN as string;
  const dir = mkdtempSync('/tmp/ripresa-tls-gap-');
  const holder = spawn(process.execPath, ['-e', "require('node:net').createServer((s) => s.destroy()).listen(0, '127.0.0.1', function () { console.log(this.address().port); })"], { stdio: ['ignore', 'pipe', 'inherit'] });
  try {
    const taken = await new Promise<number>((resolve, reject) => {
      holder.stdout.once('data', (d) => resolve(Number(String(d).trim())));
      holder.once('error', reject);
    });
    // The same binaries, but pg_ctl's first successful start ends the holder before returning,
    // and returns once 127.0.0.1 refuses connections at that port.
    symlinkSync(join(real, 'initdb'), join(dir, 'initdb'));
    writeFileSync(join(dir, 'pg_ctl'), `#!${process.execPath}
const { spawnSync } = require('node:child_process');
const { existsSync, writeFileSync } = require('node:fs');
const net = require('node:net');
const args = process.argv.slice(2);
const r = spawnSync(${JSON.stringify(join(real, 'pg_ctl'))}, args, { stdio: 'inherit' });
const marker = ${JSON.stringify(join(dir, 'holder-ended'))};
const refused = () => new Promise((resolve) => {
  const s = net.connect(${taken}, '127.0.0.1');
  s.once('connect', () => { s.destroy(); resolve(false); });
  s.once('error', () => resolve(true));
});
(async () => {
  if (r.status === 0 && args[args.length - 1] === 'start' && !existsSync(marker)) {
    writeFileSync(marker, '');
    try { process.kill(${holder.pid}, 'SIGKILL'); } catch {}
    for (let i = 0; i < 200 && !(await refused()); i++) await new Promise((resolve) => setTimeout(resolve, 10));
  }
  process.exit(r.status ?? 1);
})();
`, { mode: 0o755 });
    const server = await startTlsServer(dir, { port: taken });
    try {
      expect({ moved: server.port !== taken, owns: await ownsLocalhost(server.port, basename(server.dir)), bindable: await bindable(server.port) }).toEqual({ moved: true, owns: true, bindable: false });
    } finally {
      server.stop();
    }
  } finally {
    holder.kill('SIGKILL');
    rmSync(dir, { recursive: true, force: true });
  }
});
