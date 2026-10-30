// A worker's listener session for the wake arming tests, as docs/design/wake-arming.md section 7
// describes it: it LISTENs on its shards, calls wake_arm, wake_check, wake_release and
// wake_handover, keeps the key it holds per shard, and keeps a notification only when another
// backend sent it and, for a handover, only while the shard's key isn't the arm (taking the arm
// clears the shard's handover). Tests drive it one step at a time, so every interleaving is
// chosen, never a matter of timing.

import { randomBytes } from 'node:crypto';

import type pg from 'pg';

import type { TestDb } from '../../fixtures/index.ts';
import { waitUntil } from '../../support/wait.ts';

export type Key = 'arm' | 'cover';

/** A delivered notification, before the filters. */
export interface Heard {
  channel: string;
  payload: string;
  pid: number;
}

/** A worker's claimable set: what its claims pass, per queue. */
export type Work = { queue: string; capabilities: { task: string; version: number }[] }[];

export const JOB: Work[number]['capabilities'] = [{ task: 'job', version: 1 }];

export class WakeListener {
  /** The key held per channel. */
  readonly keys = new Map<string, Key>();
  /** Channels with a producer's notification to act on. */
  readonly work = new Set<string>();
  /** Channels with a handover to act on. */
  readonly handover = new Set<string>();
  /** Everything delivered, unfiltered, in order. */
  readonly heard: Heard[] = [];
  readonly fence = `ripresa_ping_${randomBytes(6).toString('hex')}`;
  pid = 0;
  private fences = 0;

  private constructor(
    readonly client: pg.Client,
    readonly set: Work,
  ) {
    client.on('notification', (n) => {
      if (n.channel === this.fence) {
        this.fences++;
        return;
      }
      this.heard.push({ channel: n.channel, payload: n.payload ?? '', pid: n.processId });
      if (n.processId === this.pid) return; // its own handover
      if (n.payload === 'handover') {
        if (this.keys.get(n.channel) !== 'arm') this.handover.add(n.channel);
      } else {
        this.work.add(n.channel);
      }
    });
  }

  /** A listener session serving `set`: LISTENs on `channels` and its fence, committed. */
  static async open(db: TestDb, set: Work, channels: string[]): Promise<WakeListener> {
    const w = new WakeListener(await db.session(), set);
    w.pid = (await w.client.query<{ pid: number }>('select pg_backend_pid() as pid')).rows[0]?.pid ?? 0;
    for (const channel of [...channels, w.fence]) await w.client.query(`listen ${channel}`);
    return w;
  }

  /** wake_arm on `channels`; records the keys it took. */
  async arm(channels: string[]): Promise<{ channel: string; key: Key | null; state: string }[]> {
    const { rows } = await this.client.query<{ channel: string; key: Key | null; state: string }>(
      'select * from ripresa_v1.wake_arm($1, $2)',
      [channels, JSON.stringify(this.set)],
    );
    for (const r of rows) {
      if (r.key !== null) this.keys.set(r.channel, r.key);
      if (r.key === 'arm') this.handover.delete(r.channel);
    }
    return rows;
  }

  async check(channels: string[]): Promise<{ channel: string; state: string }[]> {
    return (await this.client.query<{ channel: string; state: string }>('select * from ripresa_v1.wake_check($1, $2)', [channels, JSON.stringify(this.set)])).rows;
  }

  /** wake_release of `channels` (every channel holding a key by default); the channels handed over. */
  async release(channels: string[] = [...this.keys.keys()]): Promise<string[]> {
    const armed = channels.filter((c) => this.keys.get(c) === 'arm');
    const covered = channels.filter((c) => this.keys.get(c) === 'cover');
    for (const c of channels) this.keys.delete(c);
    const { rows } = await this.client.query<{ wake_release: string }>('select * from ripresa_v1.wake_release($1, $2)', [armed, covered]);
    return rows.map((r) => r.wake_release);
  }

  /** wake_handover: the handover alone, for channels whose arm this session gave up without one. */
  async handOver(channels: string[]): Promise<string[]> {
    const { rows } = await this.client.query<{ wake_handover: string }>('select * from ripresa_v1.wake_handover($1)', [channels]);
    return rows.map((r) => r.wake_handover);
  }

  /** Clears and returns the flags of `channel`: what a wake-up on it acts on. */
  take(channel: string): { work: boolean; handover: boolean } {
    const flags = { work: this.work.has(channel), handover: this.handover.has(channel) };
    this.work.delete(channel);
    this.handover.delete(channel);
    return flags;
  }

  /** Waits until every notification committed before this call has arrived: pings the fence through `via`. */
  async settle(via: { query(text: string, params?: unknown[]): Promise<unknown> }): Promise<void> {
    const before = this.fences;
    await via.query('select * from ripresa_v1.ping_listener($1)', [this.fence]);
    await waitUntil(() => (this.fences > before ? true : undefined), `the fence notification on ${this.fence}`, { timeoutMs: 20_000, intervalMs: 5 });
  }

  /** The wake keys this session holds, as "objid:mode" (1000 + s is s's arm, 1100 + s its cover), from pg_locks. */
  async locks(db: TestDb): Promise<string[]> {
    const rows = await db.query<{ lock: string }>(
      "select objid || ':' || mode as lock from pg_locks where locktype = 'advisory' and pid = $1 and classid = ripresa.lock_space()::oid order by 1",
      [this.pid],
    );
    return rows.map((r) => r.lock);
  }
}

/**
 * Makes an internal function fail as PostgreSQL does when its lock table is full (53200, out of
 * shared memory): renames it away and puts a stub that raises in its place. Returns the undo.
 */
export async function failing(db: TestDb, name: string, args: string, returns: string): Promise<() => Promise<void>> {
  await db.query(`alter function ripresa.${name}(${args}) rename to ${name}_real`);
  await db.query(
    `create function ripresa.${name}(${args}) returns ${returns} language plpgsql as $$ begin raise exception 'out of shared memory' using errcode = '53200'; end $$`,
  );
  return async () => {
    await db.query(`drop function ripresa.${name}(${args})`);
    await db.query(`alter function ripresa.${name}_real(${args}) rename to ${name}`);
  };
}
