// Notification faults for the fault proxy: it reads what PostgreSQL sends a client as protocol
// messages, and drops, duplicates or holds back (reorders) each NotificationResponse ('A') by a
// seeded roll, forwarding everything else untouched and in order. A held notification is let go
// after the next one that passes (so a later one overtakes it), or after `holdMs`, always at a
// message boundary. A connection that negotiates TLS or GSS encryption can't be read: it is
// forwarded as it is and counted as unshaped (connect with sslmode=disable to shape it).

import { Rng } from './random.ts';

export interface NotificationFaults {
  /** The chance that a notification is dropped. */
  readonly drop?: number;
  /** The chance that it is delivered twice. */
  readonly duplicate?: number;
  /** The chance that it is held back, behind later ones. */
  readonly reorder?: number;
  /** How long a held notification waits for a later one to overtake it (default 250 ms). */
  readonly holdMs?: number;
  /** Only notifications on matching channels are shaped (default: every channel). */
  readonly channels?: RegExp;
  /** The rolls' seed; each connection draws from its own stream of it. */
  readonly seed?: number;
}

export interface NotificationStats {
  /** Notifications read from PostgreSQL on shaped connections, before any fault. */
  seen: number;
  /** Notifications on channels `channels` leaves alone (a listener's health pings, say), forwarded untouched. */
  passed: number;
  dropped: number;
  duplicated: number;
  reordered: number;
  /** Connections that negotiated encryption, forwarded unread. */
  unshaped: number;
}

export function emptyNotificationStats(): NotificationStats {
    return { seen: 0, passed: 0, dropped: 0, duplicated: 0, reordered: 0, unshaped: 0 };
}

const SSL_REQUEST = 80877103;
const GSSENC_REQUEST = 80877104;
const NOTIFICATION = 0x41; // 'A'

/** The channel a NotificationResponse names: Int32 length, Int32 pid, then the channel's C string. */
function channelOf(message: Buffer): string {
  const end = message.indexOf(0, 9);
  return message.toString('utf8', 9, end < 0 ? message.length : end);
}

/** One connection's reader and shaper, between PostgreSQL and the client. */
export class NotificationShaper {
  readonly #faults: () => NotificationFaults;
  readonly #stats: NotificationStats;
  readonly #rng: Rng;
  /** Writes held notifications to the client; false while that direction is held by a blackhole. */
  readonly #emit: (bytes: Buffer) => boolean;
  #clientBytes = Buffer.alloc(0);
  #scanning = true;
  /** One-byte answers due from the server, to SSLRequest and GSSENCRequest. */
  #singles = 0;
  #serverBytes = Buffer.alloc(0);
  #raw = false;
  #held: Buffer[] = [];
  #timer: NodeJS.Timeout | undefined;

  constructor(faults: () => NotificationFaults, stats: NotificationStats, rng: Rng, emit: (bytes: Buffer) => boolean) {
    this.#faults = faults;
    this.#stats = stats;
    this.#rng = rng;
    this.#emit = emit;
  }

  /** Reads the client's start: encryption requests come before the StartupMessage. */
  fromClient(chunk: Buffer): void {
    if (!this.#scanning) return;
    this.#clientBytes = Buffer.concat([this.#clientBytes, chunk]);
    while (this.#scanning && this.#clientBytes.length > 0) {
      if (this.#clientBytes[0] === 0x16) {
        // A TLS ClientHello straight away (sslnegotiation=direct): nothing to read.
        this.#unshaped();
        return;
      }
      if (this.#clientBytes.length < 8) return;
      const length = this.#clientBytes.readInt32BE(0);
      const code = this.#clientBytes.readInt32BE(4);
      if (length === 8 && (code === SSL_REQUEST || code === GSSENC_REQUEST)) {
        this.#singles += 1;
        this.#clientBytes = this.#clientBytes.subarray(8);
      } else {
        this.#scanning = false;
        this.#clientBytes = Buffer.alloc(0);
      }
    }
  }

  /** Takes what PostgreSQL sent; returns what to forward now. */
  fromServer(chunk: Buffer): Buffer {
    if (this.#raw) return chunk;
    const bytes = this.#serverBytes.length === 0 ? chunk : Buffer.concat([this.#serverBytes, chunk]);
    const out: Buffer[] = [];
    let at = 0;
    for (;;) {
      if (this.#singles > 0) {
        if (at >= bytes.length) break;
        const answer = bytes[at] as number;
        out.push(bytes.subarray(at, at + 1));
        at += 1;
        this.#singles -= 1;
        if (answer === 0x53 || answer === 0x47) {
          // 'S' or 'G': encrypted from here on.
          this.#unshaped();
          out.push(bytes.subarray(at));
          at = bytes.length;
          break;
        }
        continue;
      }
      if (bytes.length - at < 5) break;
      const total = 1 + bytes.readInt32BE(at + 1);
      if (bytes.length - at < total) break;
      const message = bytes.subarray(at, at + total);
      at += total;
      if (message[0] === NOTIFICATION) this.#shape(message, out);
      else out.push(message);
    }
    this.#serverBytes = Buffer.from(bytes.subarray(at));
    return out.length === 1 ? (out[0] as Buffer) : Buffer.concat(out);
  }

  /** Stops the hold timer: the connection is gone. */
  close(): void {
    if (this.#timer !== undefined) clearTimeout(this.#timer);
    this.#timer = undefined;
    this.#held = [];
  }

  #unshaped(): void {
    this.#raw = true;
    this.#scanning = false;
    this.#stats.unshaped += 1;
  }

  #shape(message: Buffer, out: Buffer[]): void {
    const faults = this.#faults();
    if (faults.channels !== undefined && !faults.channels.test(channelOf(message))) {
      this.#stats.passed += 1;
      out.push(message);
      return;
    }
    this.#stats.seen += 1;
    const drop = faults.drop ?? 0;
    const duplicate = drop + (faults.duplicate ?? 0);
    const reorder = duplicate + (faults.reorder ?? 0);
    const roll = this.#rng.next();
    if (roll < drop) {
      this.#stats.dropped += 1;
      return;
    }
    if (roll < reorder && roll >= duplicate) {
      this.#stats.reordered += 1;
      this.#held.push(Buffer.from(message));
      this.#arm(faults.holdMs ?? 250);
      return;
    }
    out.push(message);
    if (roll < duplicate) {
      this.#stats.duplicated += 1;
      out.push(message);
    }
    // This one overtook whatever was held: the held ones follow it.
    if (this.#held.length > 0) {
      out.push(...this.#rng.shuffle(this.#held));
      this.close();
    }
  }

  #arm(holdMs: number): void {
    if (this.#timer !== undefined) return;
    this.#timer = setTimeout(() => {
      this.#timer = undefined;
      if (this.#held.length === 0) return;
      const held = Buffer.concat(this.#rng.shuffle(this.#held));
      if (this.#emit(held)) this.#held = [];
      else this.#arm(holdMs);
    }, holdMs);
    this.#timer.unref();
  }
}
