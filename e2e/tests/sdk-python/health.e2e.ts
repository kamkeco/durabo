// Worker.health() and its opt-in HTTP endpoint, health_port= (Python round 12, item 9; round 11's
// Part 6). Live: the worker's loops run and its claim loop passed within its bound. Ready: live,
// registered, the pool answered recently, lease renewal connected, and neither draining nor
// stopping. GET /livez and GET /readyz answer 200 or 503 on 127.0.0.1, with a JSON body that holds
// no payload value. worker.py's --health-port 0 takes any free port, which the worker logs.

import { expect, test } from '../../fixtures/index.ts';
import type { ManagedProcess } from '../../support/processes.ts';
import { enqueue, waitForEffect } from './support.ts';

interface Body {
  live: boolean;
  ready: boolean;
  live_reasons: string[];
  ready_reasons: string[];
  worker_id: string;
}

interface Probe {
  status: number;
  body: Body;
  text: string;
}

async function probe(port: number, path: '/livez' | '/readyz'): Promise<Probe> {
  const response = await fetch(`http://127.0.0.1:${port}${path}`, { signal: AbortSignal.timeout(5_000) });
  const text = await response.text();
  return { status: response.status, body: JSON.parse(text) as Body, text };
}

async function healthPort(proc: ManagedProcess): Promise<number> {
  const line = await proc.waitForLine(/health endpoint listening on http:\/\/127\.0\.0\.1:(\d+) /, { timeoutMs: 30_000 });
  return Number(line.match[1]);
}

/** Polls `path` until its status is `status`; returns that probe. */
async function until(port: number, path: '/livez' | '/readyz', status: number, timeoutMs = 30_000): Promise<Probe> {
  let last: Probe | undefined;
  await expect.poll(async () => (last = await probe(port, path)).status, { timeout: timeoutMs, interval: 100 }).toBe(status);
  return last!;
}

test.describe('python sdk: worker health', () => {
  test('not ready before registration, ready once registered, and live throughout', { timeout: 90_000 }, async ({ network, python }) => {
    // The database is out of reach at first: the worker starts its endpoint, then waits for its pool.
    const proxy = await network.proxy({ name: 'worker', mode: 'blackhole' });
    const worker = await python.spawn('worker.py', ['--queues', 'slots', '--lease', '3', '--health-port', '0'], { name: 'worker', env: { RIPRESA_DSN: proxy.url } });
    const port = await healthPort(worker);
    const before = await probe(port, '/readyz');
    expect(before.status).toBe(503);
    expect(before.body).toMatchObject({ live: true, ready: false, live_reasons: [] });
    expect(before.body.ready_reasons).toContain('not registered yet');
    expect((await probe(port, '/livez')).status).toBe(200);

    proxy.pass();
    await worker.waitForLine(/ripresa\.worker: worker \S+ started/, { timeoutMs: 45_000 });
    const after = await until(port, '/readyz', 200);
    expect(after.body).toEqual({ live: true, ready: true, live_reasons: [], ready_reasons: [], worker_id: expect.stringMatching(/^[0-9a-f-]{36}$/) });
    expect(worker.output()).toContain(`worker ${after.body.worker_id} started`);
    expect((await probe(port, '/livez')).status).toBe(200);
  });

  test('not ready but still live with the database unreachable, and ready again once it answers', { timeout: 90_000 }, async ({ network, python }) => {
    const proxy = await network.proxy({ name: 'worker' });
    const worker = await python.worker(['--queues', 'slots', '--lease', '3', '--health-port', '0'], { env: { RIPRESA_DSN: proxy.url } });
    const port = await healthPort(worker);
    await until(port, '/readyz', 200);

    proxy.reset();
    const down = await until(port, '/readyz', 503);
    expect(down.body.live).toBe(true);
    expect(down.body.ready_reasons.some((r) => /^the pool hasn't answered for \d+\.\d s$/.test(r))).toBe(true);
    expect(await probe(port, '/livez')).toMatchObject({ status: 200, body: { live: true, live_reasons: [] } });

    proxy.pass();
    await until(port, '/readyz', 200, 45_000);
  });

  test('not ready while draining after SIGTERM, still live; neither body holds a payload value', { timeout: 90_000 }, async ({ db, fx, python }) => {
    const worker = await python.worker(['--queues', 'slots', '--grace', '8', '--health-port', '0']);
    const port = await healthPort(worker);
    const id = await enqueue(db, 'slots', 'hold', { name: 'H', secs: 30, note: 'c4n4ry-h34lth' });
    await waitForEffect(fx, id, 'H', { phase: 'start' });
    await until(port, '/readyz', 200);

    worker.signal('SIGTERM');
    const draining = await until(port, '/readyz', 503, 5_000);
    expect(draining.body.ready_reasons).toContain('draining: a stop was asked for, and 1 running handlers get their grace period');
    const live = await probe(port, '/livez');
    expect(live).toMatchObject({ status: 200, body: { live: true } });
    for (const text of [draining.text, live.text]) expect(text).not.toContain('c4n4ry');
    expect((await worker.waitForExit({ timeoutMs: 30_000 })).code).toBe(0);
  });

  test('not live, nor ready, with the claim loop stuck past its bound', { timeout: 90_000 }, async ({ python }) => {
    const worker = await python.worker(['--queues', 'slots', '--health-port', '0', '--liveness-bound', '2', '--stuck-claims-after', '1']);
    const port = await healthPort(worker);
    await worker.waitForLine(/the claim loop is stuck now/, { timeoutMs: 20_000 });
    const stuck = await until(port, '/livez', 503, 20_000);
    expect(stuck.body).toMatchObject({ live: false, ready: false });
    expect(stuck.body.live_reasons).toHaveLength(1);
    expect(stuck.body.live_reasons[0]).toMatch(/^the claim loop has been in one pass for \d+\.\d s, past its bound of 2 s$/);
    expect(stuck.body.ready_reasons).toContain(stuck.body.live_reasons[0]);
    expect((await probe(port, '/readyz')).status).toBe(503);
    await worker.kill();
  });
});
