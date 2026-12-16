// Leases and fencing in the TypeScript SDK. A slow step outlives a short lease while awaiting,
// blocking the event loop or spinning the CPU. Other cases kill or pause the worker, drop its
// connections or stall a renewal on a silent network. Each effect uses its own connection to
// the e2e ledger so the tests can count executions across attempts.

import { expect } from '../../fixtures/index.ts';
import { attempts, dbNow, enqueue, fxSummary, seconds, sleep, taskEffects, taskRow, taskState, test, waitForEffect } from './support.ts';

// Every property here is about lease timing: a 4 s lease, with the steps scaled to it (2 s leases are
// lost to connection and statement timeouts on a loaded machine). Workers that only take over: 10 s.
const WORKER = ['--queues', 'fencing', '--lease', '4000', '--concurrency', '1', '--poll', '200'];
const HEALTHY = ['--queues', 'fencing', '--lease', '10000', '--concurrency', '1', '--poll', '200'];
const ONCE = { 's1/done@1': 1, 's2/start@1': 1, 's2/end@1': 1, 's3/done@1': 1 };
const RESUMED = { 's1/done@1': 1, 's2/start@1': 1, 's2/start@2': 1, 's2/end@2': 1, 's3/done@2': 1 };

test.describe('typescript sdk: leases', () => {
  test('the keeper opens its connection without renewing a fresh lease', { timeout: 60_000 }, async ({ db, typescript }) => {
    // As in fencing/lease-ends-at-expiry, the first renewal is 20 minutes away. Wait for
    // the keeper to see the claim and go idle across several polls, even on a slow runner.
    await typescript.worker(['--queues', 'fencing', '--lease', '3600000']);
    const id = await enqueue(db, 'fencing', 'slow', { stepMs: 60_000 });
    await expect.poll(async () => (await db.one<{ ready: boolean }>(`
      select exists (select from pg_stat_activity where datname = current_database()
                     and application_name = 'durabo-worker-leases' and state = 'idle'
                     and state_change < clock_timestamp() - interval '500 ms') as ready`)).ready, { timeout: 15_000 }).toBe(true);
    expect(await db.one(`select l.expires_at = a.started_at + interval '1 hour' as original
                         from durabo.leases l join durabo.attempts a using (task_id)
                         where l.task_id = $1 and a.epoch = 1`, [id])).toEqual({ original: true });
  });

  for (const body of ['async', 'blocking', 'busy'] as const) {
    test(`a 10 s step under a 4 s lease runs once (${body})`, { timeout: 120_000 }, async ({ db, fx, typescript }) => {
      const workers = await Promise.all([typescript.worker(WORKER, { name: 'ts-a' }), typescript.worker(WORKER, { name: 'ts-b' })]);
      const id = await enqueue(db, 'fencing', 'slow', { stepMs: 10_000, body });

      await expect.poll(() => taskState(db, id), { timeout: 45_000 }).toBe('succeeded');

      expect(await fxSummary(fx, id)).toEqual(ONCE);
      const row = await taskRow(db, id);
      expect(row).toMatchObject({ failures: 0, result: { ok: true, epoch: 1 } });
      expect(Number(row.epoch)).toBe(1);
      for (const worker of workers) expect(worker.output()).not.toMatch(/lost the lease|lease not renewed|lease is lost/);
    });
  }

  test('SIGKILL mid-step: another worker resumes from the checkpoint within the lease plus 1.5 s', { timeout: 90_000 }, async ({ db, fx, typescript }) => {
    const workers = await Promise.all([typescript.worker(WORKER, { name: 'ts-a' }), typescript.worker(WORKER, { name: 'ts-b' })]);
    const id = await enqueue(db, 'fencing', 'slow', { stepMs: 6000 });

    const first = await waitForEffect(fx, id, 's2', { phase: 'start', attempt: 1 });
    const victim = workers.find((w) => w.pid === first.pid);
    if (!victim) throw new Error('no worker owns the first attempt');
    await sleep(500);
    await victim.kill();
    const killedAt = await dbNow(db);

    const resumed = await waitForEffect(fx, id, 's2', { phase: 'start', attempt: 2, timeoutMs: 15_000 });
    expect(seconds(killedAt, resumed.at)).toBeLessThanOrEqual(5.5);
    expect(resumed.pid).not.toBe(first.pid);
    await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('succeeded');

    // s1 completed before the crash: its checkpoint is replayed, never re-run. Under load a later
    // attempt can lose its lease for real too (the re-review saw one): then the run that succeeded
    // is a later epoch, and only that one finished s2 and ran s3.
    const row = await taskRow(db, id);
    const final = (row.result as { epoch: number }).epoch;
    if (final === 2) expect(await fxSummary(fx, id)).toEqual(RESUMED);
    const summary = await fxSummary(fx, id);
    expect(Object.entries(summary).filter(([k]) => !k.startsWith('s2/start@'))).toEqual([['s1/done@1', 1], [`s2/end@${final}`, 1], [`s3/done@${final}`, 1]]);
    // Each lost lease is charged to the recovery budget (revised OI-14), never to failures.
    expect(row).toMatchObject({ failures: 0, losses: final - 1, result: { ok: true } });
  });

  test('SIGSTOP past the lease, then SIGCONT: the paused worker writes nothing after the takeover', { timeout: 120_000 }, async ({ db, fx, typescript }) => {
    const workers = await Promise.all([typescript.worker(WORKER, { name: 'ts-a' }), typescript.worker(WORKER, { name: 'ts-b' })]);
    const id = await enqueue(db, 'fencing', 'slow', { stepMs: 6000 });

    const first = await waitForEffect(fx, id, 's2', { phase: 'start', attempt: 1 });
    const paused = workers.find((w) => w.pid === first.pid);
    if (!paused) throw new Error('no worker owns the first attempt');
    await sleep(500);
    paused.pause();

    const takeover = await waitForEffect(fx, id, 's2', { phase: 'start', attempt: 2, timeoutMs: 15_000 });
    await sleep(2_000);
    paused.resume();
    await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('succeeded');
    // Never silent: the resumed worker says why it stopped. Its handler was still running past its
    // lease, so the lease thread may also have killed the process (stuckHandler: 'exit').
    await paused.waitForLine(/lease not renewed|lost the lease|lease is lost/, { timeoutMs: 5_000 });
    // It gets the time its step would have needed to "finish", if it weren't fenced.
    await sleep(6_000);

    const late = (await taskEffects(fx, id)).filter((e) => e.pid === paused.pid && e.at > takeover.at);
    expect(late).toEqual([]);
    expect(await fxSummary(fx, id)).toEqual(RESUMED);
    expect(await taskRow(db, id)).toMatchObject({ result: { ok: true, epoch: 2 } });
  });

  test('a renew that hangs on a silent network: the handler is aborted before its lease expires', { timeout: 120_000 }, async ({ db, fx, network, typescript }) => {
    const proxy = await network.proxy();
    const a = await typescript.worker(WORKER, { name: 'ts-partitioned', env: { DURABO_DSN: proxy.url } });
    const id = await enqueue(db, 'fencing', 'slow', { stepMs: 12_000, recordCancel: true });
    await waitForEffect(fx, id, 's2', { phase: 'start', attempt: 1 });
    await a.waitForLine(/started/); // a renewal or two have happened by the time s2 runs a while
    await sleep(1_600);

    proxy.blackhole(); // nothing crosses, not even a close: renew, reconnects and claims all hang
    await sleep(300); // a statement already past the proxy finishes; nothing after it reaches the server
    const lease = await db.one<{ expires_at: Date }>('select expires_at from durabo.leases where task_id = $1', [id]);

    // The watchdog in the lease thread aborts the handler by the local deadline (2/3 of the lease)...
    const cancelled = await waitForEffect(fx, id, 's2', { phase: 'cancelled', attempt: 1, timeoutMs: 8_000 });
    expect(cancelled.at.getTime()).toBeLessThan(lease.expires_at.getTime());
    await a.waitForLine(/lease not renewed for \S+ s \(2\/3 of the lease\); aborting its handler/);
    await a.waitForLine(/lease renewal hung|lease renewal failed/);
    await a.waitForLine(/attempt 1 abandoned after losing its lease/); // logged just after the abort

    // ...and a healthy worker takes over from s1's checkpoint once the lease has expired.
    const b = await typescript.worker(HEALTHY, { name: 'ts-healthy' });
    await expect.poll(() => taskState(db, id), { timeout: 45_000 }).toBe('succeeded');
    proxy.pass(); // the partitioned worker comes back: it must write nothing
    await sleep(2_000);

    const effects = await taskEffects(fx, id);
    expect(effects.filter((e) => e.pid === a.pid).map((e) => `${e.effect.slice(id.length + 1)}/${e.phase}`)).toEqual(['s1/done', 's2/start', 's2/cancelled']);
    expect(effects.filter((e) => e.pid === b.pid).map((e) => `${e.effect.slice(id.length + 1)}/${e.phase}`)).toEqual(['s2/start', 's2/end', 's3/done']);
    const row = await taskRow(db, id);
    expect(row.result).toMatchObject({ ok: true });
    expect(row.failures).toBe(0); // a lost lease is a loss (the recovery budget, revised OI-14)
    expect(row.losses).toBeGreaterThanOrEqual(1);
    expect((await attempts(db, id))[0]).toMatchObject({ epoch: 1, outcome: 'lost' });
  });

  test('renewals as slow as a loaded server makes them keep the 10 s lease of tests not about lease timing', { timeout: 90_000 }, async ({ db, fx, typescript }) => {
    // STATUS, lease lengths in tests. Every renew first sleeps 700 ms: past the 500 ms statement
    // timeout a 2 s lease gives a worker's calls, as on the loaded shared machine; 10 s gives 2.5 s.
    await db.query('alter function durabo_v1.renew(uuid, jsonb, int) rename to renew_unwrapped');
    await db.query(`
      create function durabo_v1.renew(p_worker_id uuid, p_leases jsonb, p_lease_ms int)
      returns table (task_id uuid, status text, lease_expires_at timestamptz) language plpgsql security definer set search_path = pg_catalog, durabo, pg_temp as $$
      begin
        perform pg_sleep(0.7);
        return query select * from durabo_v1.renew_unwrapped(p_worker_id, p_leases, p_lease_ms);
      end $$`);
    const worker = await typescript.worker(HEALTHY, { name: 'ts-slow-renewals' });
    const id = await enqueue(db, 'fencing', 'slow', { stepMs: 8000 });

    await expect.poll(() => taskState(db, id), { timeout: 45_000 }).toBe('succeeded');
    expect(await fxSummary(fx, id)).toEqual(ONCE);
    expect(worker.output()).not.toMatch(/lost the lease|lease not renewed|lease is lost/);
  });

  test('dropped connections: the worker reconnects, keeps its lease and runs every step once', { timeout: 90_000 }, async ({ db, fx, typescript }) => {
    const worker = await typescript.worker(WORKER);
    const id = await enqueue(db, 'fencing', 'slow', { stepMs: 6000 });
    await waitForEffect(fx, id, 's2', { phase: 'start', attempt: 1 });

    // Every connection of the worker (its pool and its lease thread's) dies at once.
    const backends = "from pg_stat_activity where datname = current_database() and application_name like 'durabo-worker%'";
    const leases = "count(*) filter (where application_name = 'durabo-worker-leases')";
    await expect.poll(async () => (await db.one<{ n: number }>(`select (${leases} * 10 + count(*))::int as n ${backends}`)).n).toBeGreaterThanOrEqual(12);
    const killed = await db.query<{ ok: boolean }>(`select pg_terminate_backend(pid) as ok ${backends}`);
    expect(killed.length).toBeGreaterThanOrEqual(2);

    await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('succeeded');
    expect(await fxSummary(fx, id)).toEqual(ONCE);
    expect(await taskRow(db, id)).toMatchObject({ failures: 0, result: { ok: true, epoch: 1 } });
    // Never silent: the failure and the recovery are both logged.
    expect(worker.output()).toMatch(/WARN durabo\.worker: lease renewal failed/);
    expect(worker.output()).toMatch(/WARN durabo\.worker: renewal connection re-established/);
  });
});
