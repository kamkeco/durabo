// A TCP proxy that partitions its clients from PostgreSQL on command, generalising
// research/pgtask/tcpproxy.py. It runs inside the e2e worker, so a mode switch takes effect the
// moment the call returns.
//
//   pass       forward bytes both ways
//   blackhole  stop forwarding but keep every socket open: peers see silence, not an error.
//              Nothing crosses in either direction, not even a close: a client that gives up
//              and disconnects leaves its PostgreSQL backend open (holding its locks) until the
//              proxy leaves blackhole, as in a real partition. Data that was held is delivered
//              when the mode returns to pass, as TCP would after a partition heals in time.
//   reset      RST every open connection, and RST each new one as soon as it's accepted
//
// PostgreSQL itself never notices a blackhole (the proxy's kernel answers its keepalives), so a
// scenario that needs the server to see the client vanish uses reset.

import net from 'node:net';

import { EVIDENCE, type EvidenceSource } from './evidence.ts';
import { waitUntil } from './wait.ts';

export type ProxyMode = 'pass' | 'blackhole' | 'reset';

export interface ProxyStats {
  /** Connections accepted and forwarded. */
  readonly accepted: number;
  /** Connections reset on accept, in reset mode. */
  readonly refused: number;
  /** Open connections reset by a switch to reset mode. */
  readonly reset: number;
  readonly bytesToTarget: number;
  readonly bytesFromTarget: number;
}

export interface ProxyOptions {
  /** A label for messages and evidence. */
  readonly name?: string;
  /** A connection URL to route: the proxy forwards to its host and port, and `proxy.url` is it, through the proxy. */
  readonly url?: string;
  /** Where to forward to, when there is no `url`. */
  readonly target?: { readonly host: string; readonly port: number };
  readonly mode?: ProxyMode;
}

type Side = 'client' | 'upstream';

interface Pair {
  readonly client: net.Socket;
  readonly upstream: net.Socket;
  /** Sides that closed or reset while the proxy was in blackhole, which the other side mustn't learn yet. */
  readonly gone: { client?: 'closed' | 'reset'; upstream?: 'closed' | 'reset' };
}

function clock(at: number): string {
  return new Date(at).toTimeString().slice(0, 8) + '.' + String(at % 1000).padStart(3, '0');
}

function rst(socket: net.Socket): void {
  if (!socket.destroyed) socket.resetAndDestroy();
}

export class FaultProxy implements EvidenceSource {
  readonly name: string;
  readonly target: { readonly host: string; readonly port: number };
  readonly host = '127.0.0.1';
  readonly #url: string | undefined;
  readonly #server: net.Server;
  #mode: ProxyMode;
  readonly #pairs = new Set<Pair>();
  readonly #history: { at: number; mode: ProxyMode }[] = [];
  readonly #stats = { accepted: 0, refused: 0, reset: 0, bytesToTarget: 0, bytesFromTarget: 0 };
  #closed = false;

  private constructor(options: ProxyOptions, server: net.Server) {
    this.name = options.name ?? 'proxy';
    this.#url = options.url;
    if (options.target !== undefined) {
      this.target = options.target;
    } else if (options.url !== undefined) {
      const parsed = new URL(options.url);
      this.target = { host: parsed.hostname || '127.0.0.1', port: Number(parsed.port || 5432) };
    } else {
      throw new Error('a proxy needs a url or a target');
    }
    this.#mode = options.mode ?? 'pass';
    this.#history.push({ at: Date.now(), mode: this.#mode });
    this.#server = server;
    server.on('connection', (socket) => this.#accept(socket));
  }

  /** Starts a proxy on 127.0.0.1, on a free port. */
  static async start(options: ProxyOptions): Promise<FaultProxy> {
    const server = net.createServer({ noDelay: true });
    const proxy = new FaultProxy(options, server);
    await new Promise<void>((resolve, reject) => {
      server.once('error', reject);
      server.listen(0, proxy.host, () => {
        server.off('error', reject);
        resolve();
      });
    });
    return proxy;
  }

  get port(): number {
    return (this.#server.address() as net.AddressInfo).port;
  }

  get mode(): ProxyMode {
    return this.#mode;
  }

  /** Forwarded connections currently open. */
  get connections(): number {
    return this.#pairs.size;
  }

  get stats(): ProxyStats {
    return { ...this.#stats };
  }

  /** The `url` the proxy was started with, routed through it. */
  get url(): string {
    if (this.#url === undefined) throw new Error(`${this.name} was started without a url: use route(url)`);
    return this.route(this.#url);
  }

  /** `url` with its host and port replaced by the proxy's: a connection to it goes through the proxy. */
  route(url: string): string {
    const routed = new URL(url);
    routed.hostname = this.host;
    routed.port = String(this.port);
    return routed.toString();
  }

  /** Switches mode. It applies to open connections at once, and to every new one. */
  setMode(mode: ProxyMode): void {
    if (this.#closed) throw new Error(`${this.name} is closed`);
    if (mode === this.#mode) return;
    this.#mode = mode;
    this.#history.push({ at: Date.now(), mode });
    for (const pair of [...this.#pairs]) {
      if (mode === 'reset') {
        this.#stats.reset += 1;
        this.#drop(pair, true);
      } else if (mode === 'blackhole') {
        pair.client.pause();
        pair.upstream.pause();
      } else if (pair.gone.client !== undefined || pair.gone.upstream !== undefined) {
        // The partition healed: what one side did meanwhile reaches the other now.
        this.#pairs.delete(pair);
        for (const side of ['client', 'upstream'] as const) {
          const other = side === 'client' ? pair.upstream : pair.client;
          if (pair.gone[side] === 'reset') rst(other);
          else if (pair.gone[side] === 'closed') other.destroySoon();
        }
      } else {
        pair.client.resume();
        pair.upstream.resume();
      }
    }
  }

  pass(): void {
    this.setMode('pass');
  }

  blackhole(): void {
    this.setMode('blackhole');
  }

  reset(): void {
    this.setMode('reset');
  }

  /** Waits until at least `count` connections are open through the proxy. */
  async waitForConnections(count: number, options: { timeoutMs?: number } = {}): Promise<void> {
    await waitUntil(
      () => (this.#pairs.size >= count ? true : undefined),
      () => `${this.name} has ${this.#pairs.size} open connection(s), waiting for ${count}`,
      options,
    );
  }

  /** Stops listening and closes every connection. */
  async close(): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    for (const pair of [...this.#pairs]) this.#drop(pair, false);
    await new Promise<void>((resolve) => this.#server.close(() => resolve()));
  }

  [EVIDENCE](): string {
    const history = this.#history.map((h) => `${clock(h.at)} ${h.mode}`).join(', ');
    const s = this.#stats;
    return (
      `proxy ${this.name} ${this.host}:${this.port} → ${this.target.host}:${this.target.port}: ${this.#closed ? 'closed' : this.#mode}, ` +
      `${this.#pairs.size} open; accepted ${s.accepted}, refused ${s.refused}, reset ${s.reset}; ` +
      `${s.bytesToTarget} B to target, ${s.bytesFromTarget} B back; modes: ${history}`
    );
  }

  #accept(client: net.Socket): void {
    client.on('error', () => {});
    if (this.#mode === 'reset' || this.#closed) {
      this.#stats.refused += 1;
      rst(client);
      return;
    }
    this.#stats.accepted += 1;
    const upstream = net.connect({ host: this.target.host, port: this.target.port, noDelay: true });
    const pair: Pair = { client, upstream, gone: {} };
    this.#pairs.add(pair);
    if (this.#mode === 'blackhole') {
      client.pause();
      upstream.pause();
    }
    upstream.on('error', () => {});
    this.#forward(pair, 'client');
    this.#forward(pair, 'upstream');
    client.on('close', (hadError) => this.#sideClosed(pair, 'client', hadError));
    upstream.on('close', (hadError) => this.#sideClosed(pair, 'upstream', hadError));
  }

  #forward(pair: Pair, side: Side): void {
    const from = side === 'client' ? pair.client : pair.upstream;
    const to = side === 'client' ? pair.upstream : pair.client;
    const counter = side === 'client' ? 'bytesToTarget' : 'bytesFromTarget';
    from.on('data', (chunk: Buffer) => {
      this.#stats[counter] += chunk.length;
      if (!to.write(chunk)) {
        from.pause();
        to.once('drain', () => {
          if (this.#mode === 'pass' && this.#pairs.has(pair)) from.resume();
        });
      }
    });
    // A paused socket still reads its FIN when nothing is buffered, so 'end' can come in blackhole.
    from.on('end', () => {
      if (this.#mode === 'blackhole') pair.gone[side] ??= 'closed';
      else to.end();
    });
  }

  #sideClosed(pair: Pair, side: Side, hadError: boolean): void {
    if (!this.#pairs.has(pair)) return;
    // In blackhole, the other side mustn't learn about it until the partition heals.
    if (this.#mode === 'blackhole') {
      pair.gone[side] ??= hadError ? 'reset' : 'closed';
      return;
    }
    this.#pairs.delete(pair);
    const other = side === 'client' ? pair.upstream : pair.client;
    // A reset travels on as a reset; a clean close as a clean close, once pending data is out.
    if (hadError) rst(other);
    else other.destroySoon();
  }

  #drop(pair: Pair, reset: boolean): void {
    this.#pairs.delete(pair);
    if (reset) {
      rst(pair.client);
      rst(pair.upstream);
    } else {
      pair.client.destroy();
      pair.upstream.destroy();
    }
  }
}
