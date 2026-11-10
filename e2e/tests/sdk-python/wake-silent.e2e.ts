// E07, Done-when 2: a listener blackholed one way (research/pgtask/p6_latency.py's `silent` case)
// gets its wake-up latency back within two health-check intervals. The listener connection goes
// through a proxy whose open connections then hold whatever PostgreSQL sends back (one-way, from
// the target): the listener's commands still reach the server, but no answer and no notification
// comes back, and the proxy's kernel still answers TCP keepalives. New connections pass, as after a
// NAT or load balancer forgets one flow. Measured in real time: the SDK's health timers are
// monotonic clocks in the worker process, which the database's test clock doesn't drive.
//
// Two kinds of check can notice the silence: the health ping (ping_listener from the pool, heard on
// the listener), and a listener call of its own left unanswered past its 5 s deadline (the safety
// poll's wake_check or round trip, a re-arm, a release). The first test leaves only the ping: the
// worker's own --poll puts the safety poll past the test's whole run, and the silence starts once
// the listener has answered its last call. The second starts the silence at chosen moments of the
// cycle and takes whichever check notices first (Astra's review, S1). Both log monotonic timings
// (performance.now(), test side) and the check that fired.

import type { TestDb } from '../../fixtures/index.ts';
import { expect, test } from '../../fixtures/index.ts';
import type { FaultProxy } from '../../fixtures/network.ts';
import type { ManagedProcess } from '../../support/processes.ts';
import { waitUntil } from '../../support/wait.ts';
import { enqueue, taskRow, waitForEffect } from './support.ts';
import { holds, listenerPid, onShards, wokenIn } from './wake-support.ts';

/** The listener's health-check interval and ping timeout (sdk/python/src/ripresa/_listener.py:59-60). */
const PING_INTERVAL_MS = 10_000;
/** What a recovery may add to two intervals: the health loop's wake-up, a fresh session, ending the old backend. */
const SLACK_MS = 5_000;
/** Silence to recovery, whichever check notices: the health ping's own bound is the latest. */
const BOUND_MS = 2 * PING_INTERVAL_MS + SLACK_MS;
/**
 * The health-ping test's safety poll, in seconds: even jittered down to 0.8 times (_worker.py,
 * _idle_tick) it falls far past the test's timeout, so after the worker's first poll, at its start,
 * no poll's wake_check or round trip runs on the listener.
 */
const NO_POLL_S = 600;
/** The phase test's safety poll, in seconds: a wake_check at most 3.6 s apart while the listener is armed. */
const PHASE_POLL_S = 3;
/** The listener's own health-ping channel, ripresa_ping_<worker>: the phase test counts its pings. */
const PING = /^ripresa_ping_/;
/** The checks that can lose a silent listener (_listener.py's `lose` callers): the health ping, or a call of its own. */
const DETECTORS = /^(health ping|wake_arm|wake_check|wake_release|wake_handover|the safety poll's round trip)$/;

type Fx = Parameters<typeof wokenIn>[1];
type Shard = Awaited<ReturnType<typeof onShards>>[number];
interface Python {
  worker(args: readonly string[], options?: { name?: string }): Promise<ManagedProcess>;
}

interface Recovery {
  /** The check that lost the listener, from its "the listener is lost (<check>: ...)" line. */
  detector: string;
  line: string;
  /** Monotonic milliseconds from the silence (performance.now(), test side). */
  lostMs: number;
  armedMs: number;
  /** The next task's enqueue to its first line, by the database's clock. */
  wokenMs: number;
}

function startWorker(python: Python, q: Shard, url: string, poll: number, concurrency: number, name: string): Promise<ManagedProcess> {
  const args = ['--queues', q.queue, '--poll', String(poll), '--lease', '10', '--concurrency', String(concurrency), '--debug', '--listener-dsn', url];
  return python.worker(args, { name });
}

/**
 * Waits until no listener call is in flight: the listener's backend idle (it has sent its last
 * answer), and nothing more from it through the proxy for 100 ms (that answer forwarded).
 */
async function quiet(db: TestDb, proxy: FaultProxy, pid: number, what: string): Promise<void> {
  let bytes = -1;
  let since = 0;
  await waitUntil(
    async () => {
      const [row] = await db.query<{ state: string | null }>('select state from pg_stat_activity where pid = $1', [pid]);
      const now = performance.now();
      if (row?.state !== 'idle' || proxy.stats.bytesFromTarget !== bytes) {
        bytes = proxy.stats.bytesFromTarget;
        since = now;
        return undefined;
      }
      return now - since >= 100 ? true : undefined;
    },
    `${what}: its backend idle and its last answer forwarded`,
    { timeoutMs: 10_000, intervalMs: 20 },
  );
}

/** Silences the listener's open connection, then times its loss, the fresh listener's arm and the next wake-up. */
async function silence(db: TestDb, fx: Fx, w: ManagedProcess, proxy: FaultProxy, q: Shard, old: number, afterSilence?: () => Promise<void>): Promise<Recovery> {
  const mark = w.cursor;
  const t0 = performance.now();
  proxy.blackhole('from-target', { openOnly: true });
  await afterSilence?.();
  // If nothing notices, this wait fails.
  const lost = await w.waitForLine(/the listener is lost/, { after: mark, timeoutMs: BOUND_MS + 2 * SLACK_MS });
  const lostMs = Math.round(performance.now() - t0);
  const fresh = await listenerPid(w, mark);
  expect(fresh).not.toBe(old);
  await holds(db, fresh, `arm ${q.shard}`, "the worker's fresh listener");
  const armedMs = Math.round(performance.now() - t0);
  const after = await enqueue(db, q.queue, 'wake_job', {});
  const wokenMs = await wokenIn(db, fx, after);
  const detector = /the listener is lost \(([^:)]+)/.exec(lost.text)?.[1] ?? 'unknown';
  return { detector, line: lost.text.trim(), lostMs, armedMs, wokenMs };
}

/**
 * Holds every wake_check in this test's database while public.wake_check_gate is closed, up to 4 s
 * (inside the listener's 5 s deadline): the test sees the call in flight, silences the connection,
 * then opens the gate, so the answer goes into the silence. Open, the call runs as the engine's does.
 */
async function gateWakeCheck(db: TestDb): Promise<{ close: () => Promise<void>; open: () => Promise<void> }> {
  await db.query('create table public.wake_check_gate (open boolean not null)');
  await db.query('insert into public.wake_check_gate values (true)');
  await db.query('alter function ripresa_v1.wake_check(text[], jsonb) rename to wake_check_real');
  await db.query(
    `create function ripresa_v1.wake_check(p_channels text[], p_work jsonb) returns table (channel text, state text)
     language plpgsql volatile security definer set search_path = pg_catalog, ripresa, pg_temp as $$
     begin
       for i in 1..200 loop
         exit when (select g.open from public.wake_check_gate g);
         perform pg_sleep(0.02);
       end loop;
       return query select * from ripresa_v1.wake_check_real(p_channels, p_work);
     end $$`,
  );
  return {
    close: async () => {
      await db.query('update public.wake_check_gate set open = false');
    },
    open: async () => {
      await db.query('update public.wake_check_gate set open = true');
    },
  };
}

test.describe('python sdk: a silent listener', () => {
  test('a listener blackholed one way (silent) while idle, its safety poll past the test, is lost by its health ping alone, and wake-ups are back within two health-check intervals', { timeout: 120_000 }, async ({ db, fx, network, python }) => {
    const [q] = await onShards(db, 1);
    const proxy = await network.proxy({ name: 'listener' });
    const w = await startWorker(python, q!, proxy.url, NO_POLL_S, 2, 'worker');
    const old = await listenerPid(w);
    await holds(db, old, `arm ${q!.shard}`, 'the worker');
    const before = await enqueue(db, q!.queue, 'wake_job', {});
    expect(await wokenIn(db, fx, before)).toBeLessThan(2_000);
    // The listener idle before the silence: the task finished, its arm taken back and that call's
    // answer delivered. With the poll out of the window no further listener call starts, so no call's
    // own 5 s deadline can lose the session before the health ping does.
    await expect.poll(async () => (await taskRow(db, before)).state, { timeout: 20_000 }).toBe('succeeded');
    await holds(db, old, `arm ${q!.shard}`, 'the worker, after its task');
    await quiet(db, proxy, old, "the worker's listener, after its task");

    const r = await silence(db, fx, w, proxy, q!, old);
    console.log(
      `silent listener (health ping only): lost by ${r.detector} ${r.lostMs} ms after the blackhole (monotonic; ${r.line}); ` +
        `a fresh listener holds the arm at ${r.armedMs} ms; the next task woken in ${r.wokenMs} ms`,
    );
    expect(r.detector).toBe('health ping');
    expect(r.lostMs).toBeLessThanOrEqual(BOUND_MS);
    expect(r.armedMs).toBeLessThanOrEqual(BOUND_MS);
    expect(r.wokenMs).toBeLessThan(2_000);
  });

  test("a listener silenced at chosen moments of its cycle (during a re-arm, just after a health ping, while a safety poll's wake_check runs) is lost by whichever check notices first, and wake-ups are back within two health-check intervals each time", { timeout: 300_000 }, async ({ db, fx, network, python }) => {
    const shards = await onShards(db, 3);
    const gate = await gateWakeCheck(db);
    interface Moment {
      readonly name: string;
      readonly concurrency: number;
      /** Brings the listener to the moment; returns what to do once its connection is silent. */
      readonly reach: (w: ManagedProcess, proxy: FaultProxy, q: Shard, old: number) => Promise<(() => Promise<void>) | undefined>;
    }
    const moments: Moment[] = [
      {
        // One slot: while the task runs the loop only waits for its slot (no poll, no ping, no
        // listener call); once it ends the worker claims, then re-arms on the silent session.
        name: 'during a re-arm',
        concurrency: 1,
        reach: async (w, proxy, q, old) => {
          const id = await enqueue(db, q.queue, 'wake_job', { sleep: 1.5 });
          await waitForEffect(fx, id, 'start', { timeoutMs: 10_000 }); // its keys released first (step 3)
          await quiet(db, proxy, old, `${w.name}'s listener, its task running`);
          return undefined;
        },
      },
      {
        name: 'just after a health ping',
        concurrency: 2,
        reach: async (_w, proxy) => {
          const pings = proxy.notificationStats.seen;
          await waitUntil(() => (proxy.notificationStats.seen > pings ? true : undefined), `a health ping through ${proxy.name}`, {
            timeoutMs: PING_INTERVAL_MS + SLACK_MS,
            intervalMs: 5,
          });
          return undefined;
        },
      },
      {
        name: "while a safety poll's wake_check runs",
        concurrency: 2,
        reach: async (_w, _proxy, _q, old) => {
          await gate.close();
          await waitUntil(
            async () => {
              const [row] = await db.query<{ state: string | null; query: string | null }>('select state, query from pg_stat_activity where pid = $1', [old]);
              return row?.state === 'active' && /wake_check/.test(row.query ?? '') ? true : undefined;
            },
            "the listener's wake_check in flight, held at the gate",
            { timeoutMs: PHASE_POLL_S * 1.2 * 1_000 + SLACK_MS, intervalMs: 10 },
          );
          return gate.open;
        },
      },
    ];

    const results: { moment: string; recovery: Recovery }[] = [];
    for (const [i, moment] of moments.entries()) {
      const q = shards[i]!;
      // Reads the protocol and shapes nothing: it counts the health pings it carries.
      const proxy = await network.proxy({ name: `listener-${i + 1}`, notifications: { channels: PING } });
      const dsn = new URL(proxy.url);
      dsn.searchParams.set('sslmode', 'disable'); // the proxy reads the protocol: no TLS
      const w = await startWorker(python, q, dsn.toString(), PHASE_POLL_S, moment.concurrency, `worker-${i + 1}`);
      const old = await listenerPid(w);
      await holds(db, old, `arm ${q.shard}`, w.name);
      const afterSilence = await moment.reach(w, proxy, q, old);
      const recovery = await silence(db, fx, w, proxy, q, old, afterSilence);
      results.push({ moment: moment.name, recovery });
      console.log(
        `silent listener, ${moment.name}: lost by ${recovery.detector} ${recovery.lostMs} ms after the blackhole (monotonic; ${recovery.line}); ` +
          `a fresh listener holds the arm at ${recovery.armedMs} ms; the next task woken in ${recovery.wokenMs} ms; ` +
          `${proxy.notificationStats.seen} health ping(s) through the proxy`,
      );
      await gate.open();
      await w.kill();
    }
    for (const { moment, recovery } of results) {
      expect(recovery.detector, `${moment}: a check that can notice a silent listener`).toMatch(DETECTORS);
      expect(recovery.lostMs, `${moment}: lost within the bound`).toBeLessThanOrEqual(BOUND_MS);
      expect(recovery.armedMs, `${moment}: a fresh listener armed within the bound`).toBeLessThanOrEqual(BOUND_MS);
      expect(recovery.wokenMs, `${moment}: the next task woken`).toBeLessThan(2_000);
    }
  });
});
