// E07, Done-when 3 (and E15's scope): no work is missed or run twice when the engine's
// notifications are dropped, duplicated or reordered on the way to the listeners. Each worker's
// listener goes through a proxy that reads the protocol and shapes every notification it carries
// (e2e/support/notify-faults.ts): work wake-ups, handovers and the health pings alike. Tasks are
// enqueued at random moments on random shards; each must run exactly once, and be claimed within
// the safety poll's bound whether its wake-up arrived or not. RIPRESA_E2E_SEED replays the faults
// and the schedule (the timing is the machine's).

import { expect, test } from '../../fixtures/index.ts';
import { resolveSeed, Rng } from '../../support/random.ts';
import { enqueue, fxSummary, sleep, taskRow } from './support.ts';
import { listenerPid, onShards, wokenIn } from './wake-support.ts';

/** The workers' safety poll, in seconds. */
const POLL_S = 2;
/** What a claim may take beyond the poll: the claim itself, the handler's first line, a loaded machine. */
const SLACK_MS = 3_000;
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
});
