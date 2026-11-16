// A MEASUREMENT, not a correctness test: what wake-ups cost enqueue throughput (E07's target:
// under 10% with 8 producers). NOTIFY serializes committing notifiers on a cluster-wide lock held
// until the commit ends, so the cost depends on commit latency, and only a server that flushes WAL
// shows it: this runs on the durable server (127.0.0.1:55442, or RIPRESA_BENCH_ADMIN_URL), in a
// database of its own, holding the bench lock (advisory lock 20261028, 1 in database postgres) for
// the whole run, so measurements never overlap. Heavy: it runs only with RIPRESA_E2E_HEAVY=1.
//
// 8 and 32 producer sessions, one enqueue per transaction, wake-ups on and off through the switch
// in alternating order, ROUNDS rounds each, rates from the actual elapsed time of each phase
// (until the last in-flight enqueue returns). Each round also runs bare PostgreSQL commits, one
// insert into a plain table per transaction, with and without a pg_notify in it. It reports every
// rate, the median costs and the spread of the paired per-round costs.
//
// The bound asserted is a loose smoke bound that only catches a pathology (per-row work in the
// trigger, a lost coalescing); it is not E07's target. It compares Ripresa's notifying enqueues with
// the bare notifying commits of the same round (STATUS, Decisions, 9dea47a9; S5b): a committing
// notifier holds NOTIFY's cluster-wide lock until its commit record is flushed, so notifiers get no
// group commit, and on a server that really flushes the "off" rate's group commit alone is more
// than the bound (S5: Ripresa's cost was 69.7% at 8 producers on this machine's disk, docs/performance/
// envelope-draft.md, against 60%). That part is PostgreSQL's, the same for any
// notifier, so the bound leaves it out: Ripresa's notifying rate may be at most SMOKE_BOUND below a
// bare notifying commit's. Notification counts and coalescing are tested in wakeups.e2e.ts, on the
// default server.

import { randomBytes } from 'node:crypto';

import pg from 'pg';

import { engineSql } from '../../fixtures/db.ts';
import { expect, test } from '../../fixtures/index.ts';

const HEAVY = process.env.RIPRESA_E2E_HEAVY === '1';
const ADMIN = process.env.RIPRESA_BENCH_ADMIN_URL ?? 'postgresql://ripresa:ripresa@127.0.0.1:55442/postgres';
const BENCH_LOCK = [20261028, 1];
const ROUNDS = 6;
const PHASE_MS = 2_000;
const SMOKE_BOUND = 0.6;

async function connect(url: string): Promise<pg.Client> {
  const client = new pg.Client({ connectionString: url, application_name: 'ripresa-e2e-bench' });
  client.on('error', () => {});
  await client.connect();
  return client;
}

/** Ripresa's enqueue, and the bare commits: one insert into a plain table, with a pg_notify or without. */
const ENQUEUE = { name: 'enqueue', text: "select ripresa_v1.enqueue('bench', 'job', $1)" };
const BARE = { name: 'bare', text: 'insert into public.bare (payload) values ($1)' };
const BARE_NOTIFY = {
  name: 'bare-notify',
  text: "with r as (insert into public.bare (payload) values ($1) returning 1) select pg_notify('bench_bare', '') from r",
};

/** Runs `statement` from every producer until `ms` have passed; transactions per second over the actual elapsed time. */
async function phase(producers: pg.Client[], ms: number, tag: string, statement: { name: string; text: string } = ENQUEUE): Promise<number> {
  const started = performance.now();
  const stopAt = started + ms;
  const counts = await Promise.all(
    producers.map(async (client, p) => {
      let n = 0;
      while (performance.now() < stopAt) {
        await client.query({ ...statement, values: [`{"tag": "${tag}", "producer": ${p}, "n": ${n}}`] });
        n++;
      }
      return n;
    }),
  );
  const elapsed = (performance.now() - started) / 1000;
  return counts.reduce((a, b) => a + b, 0) / elapsed;
}

const median = (xs: number[]) => {
  const s = [...xs].sort((a, b) => a - b);
  const mid = Math.floor(s.length / 2);
  return s.length % 2 === 0 ? ((s[mid - 1] ?? 0) + (s[mid] ?? 0)) / 2 : (s[mid] ?? 0);
};
const pct = (x: number) => `${(x * 100).toFixed(1)}%`;

test(
  'MEASUREMENT on the durable server: wake-up cost to enqueue throughput, 8 and 32 producers (smoke bound only)',
  { timeout: 900_000, skip: HEAVY ? false : 'heavy: set RIPRESA_E2E_HEAVY=1 to run it' },
  async () => {
    const lock = await connect(ADMIN);
    await lock.query('select pg_advisory_lock($1, $2)', BENCH_LOCK);
    const name = `t_${Date.now()}_${randomBytes(4).toString('hex')}_bench`;
    const url = new URL(ADMIN);
    url.pathname = `/${name}`;
    const clients: pg.Client[] = [];
    try {
      await lock.query(`create database ${name}`);
      const installer = await connect(url.toString());
      clients.push(installer);
      await installer.query('begin');
      for (const file of engineSql().files) await installer.query(file.text);
      await installer.query('commit');
      const settings = await installer.query<{ name: string; setting: string }>(
        "select name, setting from pg_settings where name in ('fsync', 'synchronous_commit', 'wal_sync_method', 'server_version') order by 1",
      );
      const channel = (await installer.query<{ channel: string }>("select channel from ripresa_v1.queue_channels('{bench}')")).rows[0]?.channel;
      const listener = await connect(url.toString());
      clients.push(listener);
      let received = 0;
      listener.on('notification', () => received++);
      await listener.query(`listen ${channel}`);
      // An armed worker on the shard, so every "on" commit notifies, as before wake arming: the
      // worst case. bench/wake.py measures arming itself.
      await listener.query("select pg_try_advisory_lock(ripresa.lock_space(), ripresa.wake_arm_key(ripresa.wake_shard('bench')))");
      const mode = (on: boolean) => installer.query('select * from ripresa_v1.configure_notifications(null, $1)', [JSON.stringify({ wake: on })]);
      // The bare commits' table, and their channel, which the same listener hears.
      await installer.query('create table public.bare (id bigserial primary key, payload jsonb not null)');
      let bareReceived = 0;
      listener.on('notification', (n) => {
        if (n.channel === 'bench_bare') bareReceived++;
      });
      await listener.query('listen bench_bare');

      type Phase = 'off' | 'on' | 'bareOff' | 'bareOn';
      const run = async (producers: pg.Client[], kind: Phase, ms: number, tag: string): Promise<number> => {
        if (kind === 'off' || kind === 'on') {
          await mode(kind === 'on');
          return phase(producers, ms, tag);
        }
        return phase(producers, ms, tag, kind === 'bareOn' ? BARE_NOTIFY : BARE);
      };
      const lines: string[] = [`server: ${settings.rows.map((r) => `${r.name}=${r.setting}`).join(', ')}`];
      const costs: Record<number, number> = {};
      const belowBare: Record<number, number> = {};
      for (const producerCount of [8, 32]) {
        const producers: pg.Client[] = [];
        for (let i = 0; i < producerCount; i++) producers.push(await connect(url.toString()));
        clients.push(...producers);
        const order: Phase[] = ['off', 'on', 'bareOff', 'bareOn'];
        for (const kind of order) await run(producers, kind, 1_000, `warm-${producerCount}-${kind}`);
        const rates: Record<Phase, number[]> = { off: [], on: [], bareOff: [], bareOn: [] };
        for (let round = 0; round < ROUNDS; round++) {
          for (const kind of round % 2 === 0 ? order : [...order].reverse()) {
            rates[kind].push(await run(producers, kind, PHASE_MS, `${producerCount}-${round}-${kind}`));
          }
        }
        const paired = (a: number[], b: number[]) => a.map((r, i) => 1 - r / (b[i] ?? r));
        const spread = (xs: number[]) => `${xs.map(pct).join(' / ')} (spread ${pct(Math.min(...xs))} to ${pct(Math.max(...xs))})`;
        const rounds = (xs: number[]) => xs.map((x) => x.toFixed(0)).join(' / ');
        costs[producerCount] = 1 - median(rates.on) / median(rates.off);
        belowBare[producerCount] = 1 - median(rates.on) / median(rates.bareOn);
        const bareCost = 1 - median(rates.bareOn) / median(rates.bareOff);
        lines.push(
          `${producerCount} producers, one transaction each, per second per round: Ripresa off ${rounds(rates.off)}; on ${rounds(rates.on)}; ` +
            `bare off ${rounds(rates.bareOff)}; bare notifying ${rounds(rates.bareOn)}.`,
          `  medians: off ${median(rates.off).toFixed(0)}, on ${median(rates.on).toFixed(0)}, bare off ${median(rates.bareOff).toFixed(0)}, ` +
            `bare notifying ${median(rates.bareOn).toFixed(0)}`,
          `  Ripresa's cost (on against off) ${pct(costs[producerCount] ?? 0)}; paired ${spread(paired(rates.on, rates.off))}`,
          `  a bare commit's NOTIFY cost ${pct(bareCost)}; paired ${spread(paired(rates.bareOn, rates.bareOff))}`,
          `  Ripresa's notifying enqueues below bare notifying commits ${pct(belowBare[producerCount] ?? 0)}; paired ${spread(paired(rates.on, rates.bareOn))}`,
        );
        await Promise.all(producers.map((c) => c.end().catch(() => {})));
      }
      await mode(true);
      lines.push(`${received - bareReceived} wake-ups and ${bareReceived} bare notifications received`);
      console.log(`MEASUREMENT (durable server, bench lock held):\n  ${lines.join('\n  ')}`);
      expect(received - bareReceived).toBeGreaterThan(0);
      expect(bareReceived).toBeGreaterThan(0);
      // Smoke bound only (see the header): Ripresa's notifying enqueues against bare notifying
      // commits, at 8 producers. E07's 10% target is judged with workers, from the report.
      expect(belowBare[8] ?? 1).toBeLessThanOrEqual(SMOKE_BOUND);
    } finally {
      await Promise.all(clients.map((c) => c.end().catch(() => {})));
      await lock.query(`drop database if exists ${name} with (force)`).catch(() => {});
      await lock.query('select pg_advisory_unlock($1, $2)', BENCH_LOCK).catch(() => {});
      await lock.end().catch(() => {});
    }
  },
);
