// E07, Done-when 3 (and E15's scope): no work is missed or run twice when the engine's
// notifications are dropped, duplicated or reordered on the way to the listeners. Each worker's
// listener goes through a proxy that reads the protocol and shapes every notification it carries
// (e2e/support/notify-faults.ts): work wake-ups, handovers and the health pings alike. Tasks are
// enqueued at random moments on random shards; each must run exactly once, and be claimed within
// the safety poll's bound whether its wake-up arrived or not. RIPRESA_E2E_SEED replays the faults
// and the schedule (the timing is the machine's).
//
// With a task every 100 to 800 ms, a later wake-up, a freed slot or a reconnect claims what a
// dropped one left, so the random test alone passes without the safety poll (Astra's review, B1).
// The isolated test leaves the poll nothing to share: every work notification dropped while the
// health pings pass, both listeners armed on the same sessions, and one task at a time.

import { expect, test } from '../../fixtures/index.ts';
import { resolveSeed, Rng } from '../../support/random.ts';
import { waitUntil } from '../../support/wait.ts';
import { enqueue, fxSummary, sleep, taskRow, waitForEffect } from './support.ts';
import { keys, latestPid, listenerPid, onShards, wokenIn } from './wake-support.ts';

/** The workers' safety poll, in seconds. */
const POLL_S = 2;
/** What a claim may take beyond the poll: the claim itself, the handler's first line, a loaded machine. */
const SLACK_MS = 3_000;
/** The longest an isolated task may wait: the poll's interval jittered up to 1.2 times (_worker.py, _idle_tick), and the slack. */
const CLAIM_BOUND_MS = POLL_S * 1.2 * 1_000 + SLACK_MS;
/** The work channels (wake-ups and handovers); the health pings go on ripresa_ping_<worker>. */
const WORK = /^ripresa_wake_/;
/** How long the next health ping may take to come through: its interval (_listener.py, PING_INTERVAL), and slack. */
const PING_WAIT_MS = 10_000 + 2 * SLACK_MS;
const TASKS = 40;
const FAULTS = { drop: 0.5, duplicate: 0.2, reorder: 0.2, holdMs: 300 };

test.describe('python sdk: notification faults', () => {
  test('notifications dropped, duplicated and reordered on the way to the listeners: no task is missed or run twice, and every one is claimed within the safety poll', { timeout: 180_000 }, async ({ db, fx, network, python }) => {
    const { seed } = resolveSeed();
    console.log(`notification faults: seed ${seed} (RIPRESA_E2E_SEED=${seed} replays it)`);
    const rng = new Rng(seed);
    const shards = await onShards(db, 3);
    const queues = shards.map((s) => s.queue).join(',');
    const proxies = [];
    const workers = [];
    for (const name of ['worker-a', 'worker-b']) {
      const proxy = await network.proxy({ name: `listener-${name}`, notifications: { ...FAULTS, seed: rng.int(0, 2 ** 32 - 1) } });
      const dsn = new URL(proxy.url);
      dsn.searchParams.set('sslmode', 'disable'); // the proxy reads the protocol: no TLS
      const args = ['--queues', queues, '--poll', String(POLL_S), '--lease', '10', '--concurrency', '2', '--debug', '--listener-dsn', dsn.toString()];
      workers.push(await python.worker(args, { name }));
      proxies.push(proxy);
    }
    for (const worker of workers) await listenerPid(worker);

    const ids: string[] = [];
    for (let i = 0; i < TASKS; i += 1) {
      await sleep(rng.int(100, 800));
      ids.push(await enqueue(db, rng.pick(shards).queue, 'wake_job', {}));
    }
    const delays: number[] = [];
    for (const id of ids) delays.push(await wokenIn(db, fx, id));
    // Long enough for a second run of any of them to show.
    await sleep((POLL_S + 1) * 1_000);

    const stats = proxies.map((p) => p.notificationStats);
    const total = (key: keyof (typeof stats)[number]) => stats.reduce((sum, s) => sum + s[key], 0);
    const sorted = [...delays].sort((a, b) => a - b);
    const lost = workers.reduce((n, w) => n + w.lines.filter((l) => /the listener is lost/.test(l.text)).length, 0);
    console.log(
      `notification faults: ${total('seen')} notifications, ${total('dropped')} dropped, ${total('duplicated')} duplicated, ${total('reordered')} reordered; ` +
        `listeners lost ${lost} time(s); claim delays median ${sorted[Math.floor(sorted.length / 2)]} ms, max ${sorted.at(-1)} ms, ` +
        `${delays.filter((d) => d < 1_000).length}/${TASKS} under 1 s`,
    );

    for (const id of ids) {
      expect((await taskRow(db, id)).state, `task ${id}`).toBe('succeeded');
      expect(await fxSummary(fx, id), `task ${id} ran once`).toEqual({ 'start/done@1': 1 });
    }
    expect(Math.max(...delays)).toBeLessThanOrEqual(POLL_S * 1_000 + SLACK_MS);
    // The faults happened: every kind, on these listeners.
    expect(total('unshaped')).toBe(0);
    expect(total('dropped')).toBeGreaterThan(0);
    expect(total('duplicated')).toBeGreaterThan(0);
    expect(total('reordered')).toBeGreaterThan(0);
    for (const worker of workers) expect(worker.output()).not.toMatch(/Traceback/);
  });

  test('a work notification dropped while both listeners stay armed and healthy, with no other enqueue, freed slot or reconnect to rescue it: the safety poll alone claims each task within its bound', { timeout: 180_000 }, async ({ db, fx, network, python }) => {
    const shards = await onShards(db, 3);
    const queues = shards.map((s) => s.queue).join(',');
    const names = ['worker-a', 'worker-b'];
    const proxies = [];
    const workers = [];
    for (const name of names) {
      // Every notification on a work channel (wake-ups and handovers) dropped; the health pings, on the
      // listener's own ripresa_ping_<worker> channel, pass untouched.
      const proxy = await network.proxy({ name: `listener-${name}`, notifications: { drop: 1, channels: WORK } });
      const dsn = new URL(proxy.url);
      dsn.searchParams.set('sslmode', 'disable'); // the proxy reads the protocol: no TLS
      // One slot: while its task runs a worker holds no key and arms nothing (every slot busy), so once
      // the task is over its freed slot's claim round runs before it arms again. Two slots would let
      // it re-arm while the task ran, and that round claim the next isolated task (seen: 21 and 38 ms).
      const args = ['--queues', queues, '--poll', String(POLL_S), '--lease', '10', '--concurrency', '1', '--debug', '--listener-dsn', dsn.toString()];
      workers.push(await python.worker(args, { name }));
      proxies.push(proxy);
    }
    const pids: number[] = [];
    for (const worker of workers) pids.push(await listenerPid(worker));
    // Armed: each listener holds a key on every shard (one worker the arm, the other its cover), so no
    // wake_arm is left to find a task, and the claim round of any slot freed before has run (with one
    // slot a worker arms only after that round).
    const armed = async (when: string) => {
      for (const [i, pid] of pids.entries()) {
        await waitUntil(
          async () => {
            const held = await keys(db, pid);
            return shards.every((s) => held.includes(`arm ${s.shard}`) || held.includes(`cover ${s.shard}`)) ? true : undefined;
          },
          `${names[i]}'s listener (backend ${pid}) holding a key on every shard ${when}`,
          { timeoutMs: 20_000, intervalMs: 20 },
        );
      }
    };
    await armed('before the isolated phase');
    const marks = workers.map((w) => w.cursor);
    const accepted = proxies.map((p) => p.stats.accepted);
    const pingsBefore = proxies.map((p) => p.notificationStats.passed);
    const started = performance.now();

    // One task at a time, each on its own shard, enqueued only once the last one has finished and both
    // listeners hold their keys again: nothing but the safety poll is left to claim it.
    const ids: string[] = [];
    for (const [n, shard] of shards.entries()) {
      const before = proxies.map((p) => p.notificationStats);
      const enqueuedAt = performance.now();
      const id = await enqueue(db, shard.queue, 'wake_job', {});
      ids.push(id);
      try {
        await waitForEffect(fx, id, 'start', { timeoutMs: CLAIM_BOUND_MS + 2_000 });
      } catch (error) {
        throw new Error(
          `isolated task ${n + 1} (shard ${shard.shard}) wasn't claimed within the safety poll's bound (${CLAIM_BOUND_MS} ms) once its notification was dropped: ${(error as Error).message}`,
        );
      }
      const monotonic = Math.round(performance.now() - enqueuedAt);
      const delay = await wokenIn(db, fx, id);
      // Its wake-up reached both listeners' proxies and was dropped there: none on a work channel passed.
      for (const [i, proxy] of proxies.entries()) {
        await waitUntil(() => (proxy.notificationStats.dropped > before[i]!.dropped ? true : undefined), `task ${n + 1}'s notification, dropped by ${proxy.name}`, { timeoutMs: 5_000 });
        const now = proxy.notificationStats;
        expect(now.seen - before[i]!.seen, `${proxy.name}: every work notification during task ${n + 1} dropped`).toBe(now.dropped - before[i]!.dropped);
      }
      console.log(
        `isolated phase: task ${n + 1} on shard ${shard.shard} claimed ${delay} ms after its enqueue (database clock; ${monotonic} ms monotonic, test side) ` +
          `at ${Math.round(enqueuedAt - started)} ms into the phase; dropped ${proxies.map((p, i) => p.notificationStats.dropped - before[i]!.dropped).join('/')}`,
      );
      expect(delay, `isolated task ${n + 1} (shard ${shard.shard}) claimed by the safety poll within its bound`).toBeLessThanOrEqual(CLAIM_BOUND_MS);
      await expect.poll(async () => (await taskRow(db, id)).state, { timeout: 20_000 }).toBe('succeeded');
      await armed(`after isolated task ${n + 1}`);
    }

    // The listeners stayed healthy through it: a health ping still comes through each proxy, on the
    // same connection (no reconnect), and neither listener was lost.
    for (const [i, proxy] of proxies.entries()) {
      await waitUntil(() => (proxy.notificationStats.passed > pingsBefore[i]! ? true : undefined), `a health ping through ${proxy.name}`, { timeoutMs: PING_WAIT_MS });
    }
    console.log(
      `isolated phase: ${Math.round(performance.now() - started)} ms (monotonic); health pings passed ${proxies.map((p, i) => p.notificationStats.passed - pingsBefore[i]!).join('/')}`,
    );
    for (const [i, worker] of workers.entries()) {
      expect(proxies[i]!.stats.accepted, `${names[i]}: no new listener connection during the isolated phase`).toBe(accepted[i]!);
      expect(worker.lines.filter((l) => l.seq >= marks[i]! && /the listener is lost/.test(l.text)).map((l) => l.text)).toEqual([]);
      expect(latestPid(worker), `${names[i]}: the same listener session throughout`).toBe(pids[i]!);
    }
    await armed('after the isolated phase');
    for (const id of ids) expect(await fxSummary(fx, id), `task ${id} ran once`).toEqual({ 'start/done@1': 1 });
    for (const worker of workers) expect(worker.output()).not.toMatch(/Traceback/);
  });
});
