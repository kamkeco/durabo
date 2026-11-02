// CLI Astra review 2, B2: channel binding has libpq's meaning (STATUS, "Channel binding defaults to
// prefer, as in libpq"). Against the TLS test server with SCRAM authentication (tls-server.ts),
// through a recorder that presents the server's own certificate (scram-recorder.ts), the mechanism
// the CLI negotiates: SCRAM-SHA-256-PLUS by default and with prefer, SCRAM-SHA-256 with disable or
// without TLS. require binds too, and refuses everything else as libpq does: SCRAM without TLS,
// a server that authenticates without SASL (trust), and a password request, cleartext or MD5
// (CLI Astra review 3, S13), which gets no password.
// At 7a19862 the CLI never enabled node-postgres's channel binding: SCRAM-SHA-256 every time.

import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';

import { expect, test } from '../../fixtures/index.ts';
import { cli, cliBundle } from './helpers.ts';
import { startRecorder } from './scram-recorder.ts';
import { PASSWORD, pgBin, skipWithoutPg, startTlsServer } from './tls-server.ts';

const BIN = pgBin();

test('CLI Astra review 2, B2: by default and with channel_binding=prefer the CLI authenticates with SCRAM-SHA-256-PLUS when the TLS server offers it, with disable or without TLS with SCRAM-SHA-256; require binds, and refuses SCRAM without TLS, trust and a password request, sending no password', { timeout: 180_000, skip: skipWithoutPg(BIN) }, async ({ procs }) => {
  const server = await startTlsServer(BIN);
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
    // An MD5 password request over TLS (pg_hba's md5, a password stored as MD5) is refused the same
    // way, before any password message; without require it gets the MD5 password (S13).
    expect(await at(url('md5user', 'sslmode=require&channel_binding=require'))).toMatchObject({
      code: 3, mechanisms: [], passwords: 0, message: expect.stringContaining('channel binding required but not supported by the server\'s authentication request at 127.0.0.1:'),
    });
    expect(await at(url('md5user', 'sslmode=require'))).toEqual({ code: 0, mechanisms: [], passwords: 1, message: null });
  } finally {
    await recorder.close();
    server.stop();
    rmSync(home, { recursive: true, force: true });
  }
});

// CLI Astra review 3, S13. require replaces node-postgres's private handlers, so a node-postgres that
// calls another must fail the connection, never send what the replacement would have refused. Two
// mutations of this bundle's node-postgres, each in a copy of the bundle: Astra's, the MD5 handler
// renamed and its listener following; and the name kept, delegating to a new method the listener
// calls instead. At e1099db both sent the MD5 password under require, the CLI having replaced a
// property pg no longer called; now each exits 3 before sending anything, naming the handler.
test('CLI Astra review 3, S13: with node-postgres\'s MD5 handler renamed, or its listener calling another method, channel_binding=require fails the connection before sending anything, naming the handler, while the mutated copies without require still answer the MD5 request', { timeout: 180_000, skip: skipWithoutPg(BIN) }, async ({ procs }) => {
  const server = await startTlsServer(BIN);
  const recorder = await startRecorder(server.port, server.serverCert, server.serverKey);
  const dir = mkdtempSync('/tmp/ripresa-binding-mutants-');
  const bundle = readFileSync(await cliBundle(), 'utf8');
  // Each edit must be found exactly once: a node-postgres that changed fails here, never mutating nothing.
  const mutant = (name: string, edits: Array<[string, string]>): string => {
    let text = bundle;
    for (const [from, to] of edits) {
      expect(text.split(from).length - 1, `${name}: ${from}`).toBe(1);
      text = text.replace(from, to);
    }
    const file = join(dir, `${name}.cjs`);
    writeFileSync(file, text);
    return file;
  };
  const renamed = mutant('renamed', [
    ['_handleAuthMD5Password(msg) {', '_handleRenamedAuthMD5Password(msg) {'],
    ['this._handleAuthMD5Password.bind(this)', 'this._handleRenamedAuthMD5Password.bind(this)'],
  ]);
  const bypassed = mutant('bypassed', [
    ['_handleAuthMD5Password(msg) {', '_handleAuthMD5Password(msg) {\n    return this._handleAuthMD5PasswordNow(msg);\n  }\n  _handleAuthMD5PasswordNow(msg) {'],
    ['this._handleAuthMD5Password.bind(this)', 'this._handleAuthMD5PasswordNow.bind(this)'],
  ]);
  const url = (query: string): string => `postgresql://md5user:${PASSWORD}@127.0.0.1:${recorder.port}/postgres?${query}`;
  const at = async (copy: string, u: string) => {
    recorder.reset();
    const r = await cli(procs, null, ['version', '--json'], { url: u, env: { HOME: dir }, bundle: copy });
    return { code: r.code, mechanisms: [...recorder.mechanisms], passwords: recorder.passwords(), message: r.code === 0 ? null : (JSON.parse(r.stderr) as { error: { message: string } }).error.message };
  };
  try {
    const seen = {
      // Without require the copies answer the MD5 request: each mutation is live.
      renamed: await at(renamed, url('sslmode=require')),
      bypassed: await at(bypassed, url('sslmode=require')),
      renamedRequire: await at(renamed, url('sslmode=require&channel_binding=require')),
      bypassedRequire: await at(bypassed, url('sslmode=require&channel_binding=require')),
    };
    const unenforceable = "channel_binding=require (channel_binding in --url) can't be enforced by this CLI: ";
    expect(seen).toEqual({
      renamed: { code: 0, mechanisms: [], passwords: 1, message: null },
      bypassed: { code: 0, mechanisms: [], passwords: 1, message: null },
      renamedRequire: { code: 3, mechanisms: [], passwords: 0, message: expect.stringContaining(`${unenforceable}node-postgres has no _handleAuthMD5Password function to replace; nothing was sent to 127.0.0.1:`) },
      bypassedRequire: {
        code: 3, mechanisms: [], passwords: 0,
        message: expect.stringContaining(`${unenforceable}node-postgres's connection doesn't call the CLI's replacement for authenticationMD5Password (_handleAuthMD5Password); nothing was sent to 127.0.0.1:`),
      },
    });
  } finally {
    await recorder.close();
    server.stop();
    rmSync(dir, { recursive: true, force: true });
  }
});
