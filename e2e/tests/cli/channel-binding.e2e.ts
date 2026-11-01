// CLI Astra review 2, B2: channel binding has libpq's meaning (STATUS, "Channel binding defaults to
// prefer, as in libpq"). Against the TLS test server with SCRAM authentication (tls-server.ts),
// through a recorder that presents the server's own certificate (scram-recorder.ts), the mechanism
// the CLI negotiates: SCRAM-SHA-256-PLUS by default and with prefer, SCRAM-SHA-256 with disable or
// without TLS. require binds too, and refuses everything else as libpq does: SCRAM without TLS,
// a server that authenticates without SASL (trust), and a password request, which gets no password.
// At 7a19862 the CLI never enabled node-postgres's channel binding: SCRAM-SHA-256 every time.

import { mkdtempSync, rmSync } from 'node:fs';

import { expect, test } from '../../fixtures/index.ts';
import { cli } from './helpers.ts';
import { startRecorder } from './scram-recorder.ts';
import { PASSWORD, pgBin, startTlsServer } from './tls-server.ts';

const BIN = pgBin();

test('CLI Astra review 2, B2: by default and with channel_binding=prefer the CLI authenticates with SCRAM-SHA-256-PLUS when the TLS server offers it, with disable or without TLS with SCRAM-SHA-256; require binds, and refuses SCRAM without TLS, trust and a password request, sending no password', { timeout: 180_000, skip: BIN === undefined ? 'no initdb and pg_ctl found: set RIPRESA_E2E_PG_BIN' : false }, async ({ procs }) => {
  const server = await startTlsServer(BIN as string);
  const recorder = await startRecorder(server.port, server.serverCert, server.serverKey);
  const home = mkdtempSync('/tmp/ripresa-binding-home-');
  const url = (user: string, query: string): string => `postgresql://${user}:${PASSWORD}@127.0.0.1:${recorder.port}/postgres?${query}`;
  const at = async (u: string, env: Record<string, string> = {}) => {
    recorder.reset();
    const r = await cli(procs, null, ['version', '--json'], { url: u, env: { HOME: home, ...env } });
    return { code: r.code, mechanisms: [...recorder.mechanisms], passwords: recorder.passwords(), message: r.code === 0 ? null : (JSON.parse(r.stderr) as { error: { message: string } }).error.message };
  };
  try {
    // The default is prefer: bound whenever the server offers SCRAM-SHA-256-PLUS over TLS.
    expect(await at(url('scramuser', 'sslmode=require'))).toEqual({ code: 0, mechanisms: ['SCRAM-SHA-256-PLUS'], passwords: 0, message: null });
    expect(await at(url('scramuser', 'sslmode=require&channel_binding=prefer'))).toEqual({ code: 0, mechanisms: ['SCRAM-SHA-256-PLUS'], passwords: 0, message: null });
    expect(await at(url('scramuser', ''), { PGCHANNELBINDING: 'prefer' })).toEqual({ code: 0, mechanisms: ['SCRAM-SHA-256-PLUS'], passwords: 0, message: null });
    // disable never binds; without TLS there is nothing to bind to, and the server offers no PLUS.
    expect(await at(url('scramuser', 'sslmode=require&channel_binding=disable'))).toEqual({ code: 0, mechanisms: ['SCRAM-SHA-256'], passwords: 0, message: null });
    expect(await at(url('scramuser', 'sslmode=require'), { PGCHANNELBINDING: 'disable' })).toEqual({ code: 0, mechanisms: ['SCRAM-SHA-256'], passwords: 0, message: null });
    expect(await at(url('scramuser', 'sslmode=disable'))).toEqual({ code: 0, mechanisms: ['SCRAM-SHA-256'], passwords: 0, message: null });
    // require binds over TLS ...
    expect(await at(url('scramuser', 'sslmode=require&channel_binding=require'))).toEqual({ code: 0, mechanisms: ['SCRAM-SHA-256-PLUS'], passwords: 0, message: null });
    // ... and refuses anything else, as libpq does, before running anything.
    expect(await at(url('scramuser', 'sslmode=disable&channel_binding=require'))).toMatchObject({
      code: 3, mechanisms: [], message: expect.stringContaining('channel binding is required, but the server did not offer an authentication method that supports channel binding at 127.0.0.1:'),
    });
    expect(await at(url('ripresa', 'sslmode=require&channel_binding=require'))).toMatchObject({
      code: 3, mechanisms: [], message: expect.stringContaining('channel binding required, but the server authenticated the client without channel binding'),
    });
    const refused = await at(url('pwuser', 'sslmode=require&channel_binding=require'));
    expect(refused).toMatchObject({ code: 3, passwords: 0, message: expect.stringContaining('channel binding required but not supported by the server\'s authentication request') });
    expect(refused.message).toContain('and channel_binding=require (channel_binding in --url) refuses that');
    // The same password request without require gets its password.
    expect(await at(url('pwuser', 'sslmode=require'))).toEqual({ code: 0, mechanisms: [], passwords: 1, message: null });
  } finally {
    await recorder.close();
    server.stop();
    rmSync(home, { recursive: true, force: true });
  }
});
