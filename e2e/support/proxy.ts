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
//   blackhole-to-target, blackhole-from-target
//              a one-way blackhole: what the client sends to PostgreSQL (to-target), or what
//              PostgreSQL sends back (from-target), is held, close included, and the other
//              direction still flows. A listener behind blackhole-from-target still sends its
//              commands and the server runs them, but hears nothing back, not even its
//              notifications: a silent session. Held data is delivered when the direction opens.
//   reset      RST every open connection, and RST each new one as soon as it's accepted
//
// setMode(mode, { openOnly: true }) applies a mode to the connections open now and leaves new ones
// to the proxy's own mode: a session that went silent while a fresh one connects fine.
//
// PostgreSQL itself never notices a blackhole (the proxy's kernel answers its keepalives), so a
// scenario that needs the server to see the client vanish uses reset.

import net from 'node:net';

import { EVIDENCE, type EvidenceSource } from './evidence.ts';
import { emptyNotificationStats, type NotificationFaults, NotificationShaper, type NotificationStats } from './notify-faults.ts';
import { Rng } from './random.ts';
import { waitUntil } from './wait.ts';

export type { NotificationFaults, NotificationStats } from './notify-faults.ts';

export type ProxyMode = 'pass' | 'blackhole' | 'blackhole-to-target' | 'blackhole-from-target' | 'reset';

/** A one-way blackhole's direction: what the client sends (`to-target`), or what it's sent back. */
export type Direction = 'to-target' | 'from-target';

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
  /**
   * Reads what PostgreSQL sends each client as protocol messages and drops, duplicates or reorders
   * its notifications (notify-faults.ts); `setNotificationFaults` changes the odds later. The
   * client must connect without encryption (sslmode=disable) for its notifications to be shaped.
   */
  readonly notifications?: NotificationFaults;
}

type Side = 'client' | 'upstream';

const SIDES = ['client', 'upstream'] as const;

interface Pair {
  readonly client: net.Socket;
  readonly upstream: net.Socket;
  /** This connection's mode: the proxy's, or one set on open connections only. */
  mode: ProxyMode;
  /** Sides that closed or reset while the proxy was in blackhole, which the other side mustn't learn yet. */
  readonly gone: { client?: 'closed' | 'reset'; upstream?: 'closed' | 'reset' };
  /** The notification shaper, on a proxy started with `notifications`. */
  readonly shaper?: NotificationShaper;
}

function clock(at: number): string {
  return new Date(at).toTimeString().slice(0, 8) + '.' + String(at % 1000).padStart(3, '0');
}

function rst(socket: net.Socket): void {
  if (!socket.destroyed) socket.resetAndDestroy();
}

/** Whether `mode` holds what `side` sends (the client's side sends to the target). */
function holds(mode: ProxyMode, side: Side): boolean {
  if (mode === 'blackhole') return true;
  return mode === (side === 'client' ? 'blackhole-to-target' : 'blackhole-from-target');
}

export class FaultProxy implements EvidenceSource {
  readonly name: string;
  readonly target: { readonly host: string; readonly port: number };
  readonly host = '127.0.0.1';
  readonly #url: string | undefined;
  readonly #server: net.Server;
  #mode: ProxyMode;
  readonly #pairs = new Set<Pair>();
  readonly #history: { at: number; mode: ProxyMode; openOnly: boolean }[] = [];
  readonly #stats = { accepted: 0, refused: 0, reset: 0, bytesToTarget: 0, bytesFromTarget: 0 };
  #notifications: NotificationFaults | undefined;
  readonly #notificationStats = emptyNotificationStats();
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
    this.#notifications = options.notifications;
    this.#history.push({ at: Date.now(), mode: this.#mode, openOnly: false });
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

  /**
   * Switches mode. It applies to open connections at once, and to every new one; with `openOnly`,
   * to the connections open now only, and new ones keep the proxy's mode.
   */
  setMode(mode: ProxyMode, options: { openOnly?: boolean } = {}): void {
    if (this.#closed) throw new Error(`${this.name} is closed`);
    const openOnly = options.openOnly === true;
    const pairs = [...this.#pairs].filter((pair) => pair.mode !== mode);
    if (pairs.length === 0 && (openOnly || mode === this.#mode)) return;
    if (!openOnly) this.#mode = mode;
    this.#history.push({ at: Date.now(), mode, openOnly });
    for (const pair of pairs) this.#apply(pair, mode);
  }

  pass(): void {
    this.setMode('pass');
  }

  /** Holds traffic both ways, or one way only (`to-target` or `from-target`). */
  blackhole(direction?: Direction, options: { openOnly?: boolean } = {}): void {
    this.setMode(direction === undefined ? 'blackhole' : `blackhole-${direction}`, options);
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

  /** Changes the odds of the notification faults; the proxy must have been started with `notifications`. */
  setNotificationFaults(faults: NotificationFaults): void {
    if (this.#notifications === undefined) throw new Error(`${this.name} was started without notifications: it doesn't read the protocol`);
    this.#notifications = faults;
  }

  /** What the notification faults did so far, on a proxy started with `notifications`. */
  get notificationStats(): NotificationStats {
    return { ...this.#notificationStats };
  }

  [EVIDENCE](): string {
    const history = this.#history.map((h) => `${clock(h.at)} ${h.mode}${h.openOnly ? ' (open connections)' : ''}`).join(', ');
    const s = this.#stats;
    const n = this.#notificationStats;
    const shaped =
      this.#notifications === undefined
        ? ''
        : `; notifications seen ${n.seen} (and ${n.passed} on channels left alone), dropped ${n.dropped}, duplicated ${n.duplicated}, reordered ${n.reordered}, unshaped connections ${n.unshaped}`;
    return (
      `proxy ${this.name} ${this.host}:${this.port} → ${this.target.host}:${this.target.port}: ${this.#closed ? 'closed' : this.#mode}, ` +
      `${this.#pairs.size} open; accepted ${s.accepted}, refused ${s.refused}, reset ${s.reset}; ` +
      `${s.bytesToTarget} B to target, ${s.bytesFromTarget} B back${shaped}; modes: ${history}`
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
    const pair: Pair = { client, upstream, mode: this.#mode, gone: {}, ...this.#shaper(() => pair, client) };
    this.#pairs.add(pair);
    if (holds(pair.mode, 'client')) client.pause();
    if (holds(pair.mode, 'upstream')) upstream.pause();
    upstream.on('error', () => {});
    this.#forward(pair, 'client');
    this.#forward(pair, 'upstream');
    client.on('close', (hadError) => this.#sideClosed(pair, 'client', hadError));
    upstream.on('close', (hadError) => this.#sideClosed(pair, 'upstream', hadError));
  }

  /** A new connection's notification shaper, on a proxy started with `notifications`. */
  #shaper(pair: () => Pair, client: net.Socket): { shaper?: NotificationShaper } {
    if (this.#notifications === undefined) return {};
    const rng = new Rng(this.#notifications.seed ?? 0).fork(`${this.name} connection ${this.#stats.accepted}`);
    const emit = (bytes: Buffer): boolean => {
      if (!this.#pairs.has(pair())) return true; // gone: nobody to deliver to
      if (holds(pair().mode, 'upstream')) return false;
      client.write(bytes);
      return true;
    };
    return { shaper: new NotificationShaper(() => this.#notifications ?? {}, this.#notificationStats, rng, emit) };
  }

  #forward(pair: Pair, side: Side): void {
    const from = side === 'client' ? pair.client : pair.upstream;
    const to = side === 'client' ? pair.upstream : pair.client;
    const counter = side === 'client' ? 'bytesToTarget' : 'bytesFromTarget';
    from.on('data', (received: Buffer) => {
      this.#stats[counter] += received.length;
      let chunk = received;
      if (pair.shaper !== undefined) {
        if (side === 'client') pair.shaper.fromClient(received);
        else chunk = pair.shaper.fromServer(received);
        if (chunk.length === 0) return;
      }
      if (!to.write(chunk)) {
        from.pause();
        to.once('drain', () => {
          if (!holds(pair.mode, side) && this.#pairs.has(pair)) from.resume();
        });
      }
    });
    // A paused socket still reads its FIN when nothing is buffered, so 'end' can come in blackhole.
    from.on('end', () => {
      if (holds(pair.mode, side)) pair.gone[side] ??= 'closed';
      else to.end();
    });
  }

  /** Puts one open connection in `mode`. */
  #apply(pair: Pair, mode: ProxyMode): void {
    pair.mode = mode;
    if (mode === 'reset') {
      this.#stats.reset += 1;
      this.#drop(pair, true);
      return;
    }
    // A direction that opens again: what its sender did meanwhile (a close, a reset) arrives now.
    for (const side of SIDES) {
      const gone = pair.gone[side];
      if (gone === undefined || holds(mode, side)) continue;
      this.#pairs.delete(pair);
      const other = side === 'client' ? pair.upstream : pair.client;
      if (gone === 'reset') rst(other);
      else other.destroySoon();
    }
    if (!this.#pairs.has(pair)) return;
    for (const side of SIDES) {
      const from = side === 'client' ? pair.client : pair.upstream;
      if (holds(mode, side)) from.pause();
      else from.resume();
    }
  }

  #sideClosed(pair: Pair, side: Side, hadError: boolean): void {
    if (!this.#pairs.has(pair)) return;
    // A close held by a blackhole: the other side mustn't learn about it until it heals.
    if (holds(pair.mode, side)) {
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
    pair.shaper?.close();
    if (reset) {
      rst(pair.client);
      rst(pair.upstream);
    } else {
      pair.client.destroy();
      pair.upstream.destroy();
    }
  }
}
