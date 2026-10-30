// Helpers for the notification tests: a listening session that can tell when every notification
// committed so far has arrived.
//
// PostgreSQL delivers notifications in commit order. So after a transaction commits, a ping on
// the listener's own fence channel, committed later from another session, arrives after every
// notification that transaction sent: `drain` pings, waits for the fence, and returns what came
// before it. "Exactly one" and "none" are then exact, never a guess about timing.
//
// Producers notify a shard only while a worker of it is armed (wake arming, 600_notify.sql). A
// Listener stands for an idle worker that sleeps armed on every wake channel it listens on: it
// holds their arm keys, so producers notify it as they used to notify everyone. `arm: false`
// listens without arming, to count what producers send when no worker is armed.

import { randomBytes } from 'node:crypto';

import type pg from 'pg';

import type { TestDb } from '../../fixtures/index.ts';
import { waitUntil } from '../../support/wait.ts';

export interface Note {
  channel: string;
  payload: string;
}

/** The shard of a wake channel (ripresa_wake_<shard>), or undefined for any other channel. */
export function shardOf(channel: string): number | undefined {
  const m = /^ripresa_wake_([0-9]+)$/.exec(channel);
  return m ? Number(m[1]) : undefined;
}

/**
 * Takes the arm key of each wake channel's shard, (lock_space(), 1000 + shard), on `client`'s
 * session (session level, exclusive), as an armed worker holds it; false if another session holds
 * one. Released when the session ends.
 */
export async function armShards(client: pg.Client, channels: Iterable<string>): Promise<boolean> {
  const shards = [...channels].map(shardOf).filter((s): s is number => s !== undefined);
  const row = (
    await client.query<{ armed: boolean }>(
      'select coalesce(bool_and(pg_try_advisory_lock(ripresa.lock_space(), 1000 + s)), true) as armed from unnest($1::int[]) as s',
      [shards],
    )
  ).rows[0];
  return row?.armed ?? false;
}

interface Queryable {
  query(text: string, params?: unknown[]): Promise<unknown>;
}

export class Listener {
  readonly seen: Note[] = [];
  readonly fence = `ripresa_ping_${randomBytes(6).toString('hex')}`;

  private constructor(readonly client: pg.Client) {
    client.on('notification', (n) => this.seen.push({ channel: n.channel, payload: n.payload ?? '' }));
  }

  /**
   * A session LISTENing on `channels` and its fence (each LISTEN commits at once), then armed on
   * every wake channel among them unless `arm` is false.
   */
  static async open(db: TestDb, channels: Iterable<string> = [], { arm = true }: { arm?: boolean } = {}): Promise<Listener> {
    const listener = new Listener(await db.session());
    const list = [...channels];
    await listener.listen([...list, listener.fence]);
    if (arm && !(await armShards(listener.client, list))) throw new Error('another session holds a wake shard arm');
    return listener;
  }

  async listen(channels: Iterable<string>): Promise<void> {
    for (const channel of channels) {
      if (!/^[a-z0-9_]+$/.test(channel)) throw new Error(`not a channel: ${channel}`);
      await this.client.query(`listen ${channel}`);
    }
  }

  /**
   * Returns, and forgets, every notification committed before this call, once it has arrived:
   * pings the fence through `via` (another session) and waits for it.
   */
  async drain(via: Queryable): Promise<Note[]> {
    const before = this.seen.filter((n) => n.channel === this.fence).length;
    await via.query('select * from ripresa_v1.ping_listener($1)', [this.fence]);
    await waitUntil(
      () => (this.seen.filter((n) => n.channel === this.fence).length > before ? true : undefined),
      `the fence notification on ${this.fence}`,
      { timeoutMs: 20_000, intervalMs: 5 },
    );
    let index = -1;
    let fences = 0;
    for (let i = 0; i < this.seen.length; i++) {
      if (this.seen[i]?.channel === this.fence && ++fences > before) {
        index = i;
        break;
      }
    }
    const arrived = this.seen.splice(0, index + 1);
    return arrived.filter((n) => n.channel !== this.fence);
  }
}

/** The wake channel of each queue, from queue_channels. */
export async function wakeChannels(db: TestDb, queues: string[]): Promise<Map<string, string>> {
  const rows = await db.query<{ queue: string; channel: string }>('select queue, channel from ripresa_v1.queue_channels($1)', [queues]);
  return new Map(rows.map((r) => [r.queue, r.channel]));
}

/** Every wake channel: ripresa_wake_0 to ripresa_wake_63. */
export const ALL_WAKE_CHANNELS = Array.from({ length: 64 }, (_, i) => `ripresa_wake_${i}`);

/** The result channel of a task, from result_channel. */
export async function resultChannel(db: TestDb, taskId: string): Promise<string> {
  return (await db.one<{ channel: string }>('select channel from ripresa_v1.result_channel($1)', [taskId])).channel;
}

/** Counts per channel, for readable assertions. */
export function countByChannel(notes: Note[]): Record<string, number> {
  const counts: Record<string, number> = {};
  for (const n of notes) counts[n.channel] = (counts[n.channel] ?? 0) + 1;
  return counts;
}
