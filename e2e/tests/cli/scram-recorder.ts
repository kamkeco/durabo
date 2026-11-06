// A recorder between the CLI and the TLS test server (CLI Astra review 2, B2), after Astra's in
// /tmp/rv_cli4_tls.py: it answers an SSLRequest itself with the server's own certificate and key,
// so a SCRAM-SHA-256-PLUS exchange bound to that certificate still verifies at the server, opens
// its own TLS connection to the server, and relays both ways, recording from what the client sends
// the SASL mechanism it chose (its SASLInitialResponse) and how many password messages it sent.
// A client that starts without TLS is relayed in plaintext, recorded the same way.

import { readFileSync } from 'node:fs';
import { connect as netConnect, createServer, type Socket } from 'node:net';
import { connect as tlsConnect, createSecureContext, TLSSocket } from 'node:tls';

export interface Recorder {
  readonly port: number;
  /** The mechanisms clients chose since the last reset, in order. */
  readonly mechanisms: string[];
  /** Password messages (cleartext or MD5) clients sent since the last reset. */
  passwords(): number;
  reset(): void;
  close(): Promise<void>;
}

const SSL_REQUEST = 80877103;

export async function startRecorder(upstreamPort: number, certFile: string, keyFile: string): Promise<Recorder> {
  const context = createSecureContext({ cert: readFileSync(certFile), key: readFileSync(keyFile) });
  const mechanisms: string[] = [];
  let passwords = 0;
  const sockets = new Set<Socket>();
  const track = (s: Socket): Socket => {
    sockets.add(s);
    s.on('error', () => undefined);
    s.on('close', () => sockets.delete(s));
    return s;
  };

  /** Reads what the client sends: the startup message, then typed messages until its first 'p'. */
  const recorder = (): ((chunk: Buffer) => void) => {
    let buf = Buffer.alloc(0);
    let started = false;
    let done = false;
    return (chunk) => {
      if (done) return;
      buf = Buffer.concat([buf, chunk]);
      for (;;) {
        if (!started) {
          if (buf.length < 4) return;
          const len = buf.readInt32BE(0);
          if (buf.length < len) return;
          buf = buf.subarray(len);
          started = true;
          continue;
        }
        if (buf.length < 5) return;
        const len = buf.readInt32BE(1);
        if (buf.length < 1 + len) return;
        const type = String.fromCharCode(buf[0] as number);
        const body = buf.subarray(5, 1 + len);
        buf = buf.subarray(1 + len);
        if (type !== 'p') continue;
        const first = body.toString('latin1', 0, Math.max(0, body.indexOf(0)));
        if (/^SCRAM-SHA-256(-PLUS)?$/.test(first)) mechanisms.push(first);
        else passwords += 1;
        done = true;
        return;
      }
    };
  };

  const relay = (client: Socket, upstream: Socket, already?: Buffer): void => {
    const record = recorder();
    if (already !== undefined) {
      record(already);
      upstream.write(already);
    }
    client.on('data', record);
    client.pipe(upstream);
    upstream.pipe(client);
    const end = (): void => {
      client.destroy();
      upstream.destroy();
    };
    client.on('close', end);
    upstream.on('close', end);
  };

  const server = createServer((raw) => {
    const client = track(raw);
    client.once('data', (first: Buffer) => {
      client.pause();
      const up = track(netConnect(upstreamPort, 'localhost'));
      if (first.length >= 8 && first.readInt32BE(0) === 8 && first.readInt32BE(4) === SSL_REQUEST) {
        up.once('connect', () => up.write(first));
        up.once('data', (answer: Buffer) => {
          if (answer[0] !== 'S'.charCodeAt(0)) {
            client.write('N');
            client.resume();
            relay(client, up);
            return;
          }
          const upTls = track(tlsConnect({ socket: up, rejectUnauthorized: false }));
          upTls.once('secureConnect', () => {
            client.write('S');
            const clientTls = track(new TLSSocket(client, { isServer: true, secureContext: context }));
            relay(clientTls, upTls);
          });
        });
      } else {
        up.once('connect', () => {
          client.resume();
          relay(client, up, first);
        });
      }
    });
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const port = (server.address() as { port: number }).port;
  return {
    port,
    mechanisms,
    passwords: () => passwords,
    reset: () => {
      mechanisms.length = 0;
      passwords = 0;
    },
    close: async () => {
      for (const s of sockets) s.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}
