// Wake-ups (E07): the Python worker's listener when things fail, docs/design/wake-arming.md section 7,
// steps 6 to 8, against the real engine with real worker processes (python review 9). The keys each
// listener holds are read from pg_locks (wake-support.ts).

import type { TestDb } from '../../fixtures/index.ts';
import { expect, test } from '../../fixtures/index.ts';
import type { ManagedProcess } from '../../support/processes.ts';
import { enqueue, sleep, waitForEffect } from './support.ts';
import { awaitsOf, failHandovers, holds, IDLE, keys, listenerPid, onShards, sessions, wokenIn } from './wake-support.ts';

/** `ping_listener` answers without notifying: no listener ever hears its ping. */
async function silencePings(db: TestDb): Promise<void> {
  await db.query('alter function ripresa_v1.ping_listener(text) rename to ping_listener_real');
  await db.query(
    `create function ripresa_v1.ping_listener(p_channel text) returns table (channel text, queue_usage double precision)
     language sql as $$ select p_channel, 0::double precision $$`,
  );
}

/**
 * A `wake_awaits` task of `secs` on `queue`, run by `worker` with another slot free, so its claim
 * loop runs beside it: none of its awaits returns half a second late, and the process uses under
 * 0.1 core meanwhile (at the pin of review 9, a loop that never yielded used 0.71).
 */
async function awaitsStayPrompt(db: TestDb, fx: Parameters<typeof waitForEffect>[0], queue: string, secs: number): Promise<void> {
  const id = await enqueue(db, queue, 'wake_awaits', { secs });
  const { late_ms: late, cores } = awaitsOf(await waitForEffect(fx, id, 'awaits', { timeoutMs: 40_000 }));
  console.log(`wake_awaits over ${secs} s: ${late.length} awaits, the latest ${Math.max(...late)} ms late; the worker used ${cores} cores`);
  expect(late.length).toBeGreaterThan(0);
  expect(Math.max(...late)).toBeLessThan(500);
  expect(cores).toBeLessThan(0.1);
}

/** A stop request is honoured within a second: the worker says it is stopping, then exits. */
async function stopsPromptly(worker: ManagedProcess): Promise<void> {
  const mark = worker.cursor;
  const asked = Date.now();
  worker.signal('SIGTERM');
  const stopping = await worker.waitForLine(/ripresa\.worker: stopping: no more claims/, { after: mark, timeoutMs: 20_000 });
  expect(stopping.at - asked).toBeLessThan(1_000);
  expect((await worker.waitForExit({ timeoutMs: 15_000 })).code).toBe(0);
}

test.describe('python sdk: wake-ups when the listener fails', () => {
  // Review 9, L3: a handover owed with no listener session put a due in the past into the claim
  // loop's wait, which then returned at once, forever: the loop never yielded between polls.
  test('the poll-only fallback with a handover owed: the claim loop waits instead of spinning, so a handler\'s awaits and a stop are prompt, at under 0.1 core', { timeout: 120_000 }, async ({ db, fx, python }) => {
    const [q] = await onShards(db, 1);
    await silencePings(db);
    // Three fresh sessions lose their first ping (10 s each), each after it armed the shard: the
    // last loss owes a handover that no session will pay.
    const worker = await python.worker(['--queues', q!.queue, '--poll', '5', '--lease', '10', '--concurrency', '2']);
    await worker.waitForLine(/wake-ups are off, and the worker only polls/, { timeoutMs: 60_000 });
    await awaitsStayPrompt(db, fx, q!.queue, 3);
    await stopsPromptly(worker);
  });

  test('a lost listener whose reconnects keep failing (refused) with a handover owed: the claim loop waits instead of spinning, at under 0.1 core', { timeout: 90_000 }, async ({ db, fx, network, python }) => {
    const [q] = await onShards(db, 1);
    const proxy = await network.proxy({ name: 'listener' });
    const worker = await python.worker(['--queues', q!.queue, '--poll', '2', '--lease', '10', '--concurrency', '2', '--listener-dsn', proxy.url]);
    await holds(db, await listenerPid(worker), `arm ${q!.shard}`, 'the worker');
    const mark = worker.cursor;
    // Every connection through the proxy is reset, the listener's and each new one: the listener
    // is lost while it holds the arm, so it owes a handover, and each reconnect fails.
    proxy.reset();
    try {
      await worker.waitForLine(/the listener is lost/, { after: mark, timeoutMs: 20_000 });
      await worker.waitForLine(/the listener couldn't connect/, { after: mark, timeoutMs: 20_000 });
      await awaitsStayPrompt(db, fx, q!.queue, 4);
      expect(worker.lines.filter((l) => l.seq >= mark && /listening for wake-ups/.test(l.text))).toEqual([]);
      await stopsPromptly(worker);
    } finally {
      proxy.pass();
    }
  });

  // Review 9, L2: a failed queue_channels left the reconnect due where it was, in the past, so every
  // pass of the loop asked again at once and logged a warning (2,334 a second at the pin).
  test('a queue_channels that fails takes the reconnect back-off: a handful of warnings in 3 s, claims on the poll meanwhile, and wake-ups once it is back', { timeout: 60_000 }, async ({ db, fx, python }) => {
    const [q] = await onShards(db, 1);
    await db.query('alter function ripresa_v1.queue_channels(text[]) rename to queue_channels_real');
    let renamed = true;
    try {
      const worker = await python.worker(['--queues', q!.queue, '--poll', '2', '--lease', '10', '--concurrency', '2', '--debug']);
      const ready = Date.now();
      const id = await enqueue(db, q!.queue, 'wake_job', {});
      await waitForEffect(fx, id, 'start', { timeoutMs: 20_000 });
      await sleep(Math.max(0, ready + 3_000 - Date.now()));
      const warnings = worker.lines.filter((l) => /WARNING ripresa\.listener: queue_channels failed/.test(l.text) && l.at <= ready + 3_000);
      console.log(`queue_channels failing: ${warnings.length} warnings in the worker's first 3 s`);
      expect(warnings.length).toBeGreaterThan(0);
      expect(warnings.length).toBeLessThanOrEqual(8);
      expect(warnings[0]?.text).toMatch(/queue_channels failed \(UndefinedFunction: .*\(SQLSTATE 42883\)\); polling meanwhile, connecting again in 0\.1 s/);
      expect(worker.output()).not.toMatch(/listening for wake-ups/);
      const mark = worker.cursor;
      await db.query('alter function ripresa_v1.queue_channels_real(text[]) rename to queue_channels');
      renamed = false;
      await holds(db, await listenerPid(worker, mark), `arm ${q!.shard}`, 'the worker');
      const id2 = await enqueue(db, q!.queue, 'wake_job', {});
      expect(await wokenIn(db, fx, id2)).toBeLessThan(2_000);
      await worker.waitForLine(new RegExp(`notification on ${q!.channel} \\(work\\)`), { after: mark });
    } finally {
      if (renamed) await db.query('alter function ripresa_v1.queue_channels_real(text[]) rename to queue_channels');
    }
  });

  // Review 9, L5: step 7 released the keys a stopping worker held but never paid what it owed, so
  // the covered workers slept on with the arm free until their poll. A's listener goes through a
  // proxy that resets every connection: it is lost while it is the sentinel, and every reconnect is
  // refused, so A owes the handover with no session to pay it on when it stops.
  test('a worker stopped while it owes a handover sends it first: the covered worker gets it, and an enqueue on that shard wakes it within 2 s', { timeout: 90_000 }, async ({ db, fx, network, python }) => {
    const [q] = await onShards(db, 1);
    const proxy = await network.proxy({ name: 'listener-a' });
    const a = await python.worker(['--queues', q!.queue, ...IDLE, '--listener-dsn', proxy.url], { name: 'worker-a' });
    const pa = await listenerPid(a);
    await holds(db, pa, `arm ${q!.shard}`, 'worker A');
    const b = await python.worker(['--queues', q!.queue, ...IDLE], { name: 'worker-b' });
    const pb = await listenerPid(b);
    await holds(db, pb, `cover ${q!.shard}`, 'worker B');
    const mark = a.cursor;
    proxy.reset();
    try {
      await a.waitForLine(/the listener is lost/, { after: mark, timeoutMs: 20_000 });
      await a.waitForLine(/the listener couldn't connect/, { after: mark, timeoutMs: 20_000 });
      await expect.poll(async () => (await db.query('select 1 from pg_stat_activity where pid = $1', [pa])).length, { timeout: 20_000 }).toBe(0);
      const heard = new RegExp(`notification on ${q!.channel} \\(handover\\) from backend \\d+`);
      expect(b.output()).not.toMatch(heard);
      const bmark = b.cursor;
      a.signal('SIGTERM');
      expect((await a.waitForExit({ timeoutMs: 15_000 })).code).toBe(0);
      await b.waitForLine(heard, { after: bmark, timeoutMs: 10_000 });
      expect(a.output()).toMatch(new RegExp(`owed handovers sent on ${q!.channel} \\(to covered workers on ${q!.channel}\\), while stopping, from the pool`));
      await holds(db, pb, `arm ${q!.shard}`, 'worker B');
      const id = await enqueue(db, q!.queue, 'wake_job', {});
      expect(await wokenIn(db, fx, id)).toBeLessThan(2_000);
    } finally {
      proxy.pass();
    }
  });

  // Interpretation 7, as decided after review 9: wake_handover takes no key, so a refusal on a live
  // session leaves a known state, and closing the listener only dropped this worker's arms on every
  // other shard and churned while the refusal lasted (reconnect, pay, fail, close).
  test('a refused wake_handover backs off and retries on the same session: the listener stays open with its arms, and hands over once it can', { timeout: 90_000 }, async ({ db, fx, python }) => {
    const [one, two] = await onShards(db, 2);
    // A serves both queues and arms both shards; B serves the first and is covered there.
    const a = await python.worker(['--queues', `${one!.queue},${two!.queue}`, ...IDLE], { name: 'worker-a' });
    const pa = await listenerPid(a);
    await holds(db, pa, `arm ${one!.shard}`, 'worker A');
    await holds(db, pa, `arm ${two!.shard}`, 'worker A');
    const b = await python.worker(['--queues', one!.queue, ...IDLE], { name: 'worker-b' });
    const pb = await listenerPid(b);
    await holds(db, pb, `cover ${one!.shard}`, 'worker B');
    const restore = await failHandovers(db);
    try {
      // A task on the second shard: A gives up every key before it runs, and the first shard's
      // handover fails: it is owed. Once the task is done, A arms both shards again, and every
      // wake_handover it sends meanwhile is refused (53200), for 3 s.
      const mark = a.cursor;
      const id = await enqueue(db, two!.queue, 'wake_job', {});
      await a.waitForLine(new RegExp(`wake_release failed \\(OutOfMemory: .*\\): its keys are given up; the handovers of ${one!.channel} are owed`), { after: mark, timeoutMs: 20_000 });
      await waitForEffect(fx, id, 'start', { timeoutMs: 20_000 });
      await sleep(3_000);
      expect(a.lines.filter((l) => l.seq >= mark && /the listener is lost/.test(l.text)).map((l) => l.text)).toEqual([]);
      expect(sessions(a)).toBe(1);
      expect(await keys(db, pa)).toContain(`arm ${two!.shard}`);
      const refused = a.lines.filter(
        (l) => l.seq >= mark && l.text.includes(`wake_handover failed (OutOfMemory: out of shared memory (SQLSTATE 53200)): the handovers of ${one!.channel} stay owed; trying again in`),
      ).length;
      console.log(`wake_handover refused ${refused} times in about 3 s, on one session`);
      expect(refused).toBeGreaterThan(1);
      expect(b.output()).not.toMatch(new RegExp(`notification on ${one!.channel} \\(handover\\)`));
    } finally {
      await restore();
    }
    await a.waitForLine(new RegExp(`owed handovers sent on ${one!.channel} \\(to covered workers on ${one!.channel}\\)`), { timeoutMs: 20_000 });
    await b.waitForLine(new RegExp(`notification on ${one!.channel} \\(handover\\) from backend ${pa}`), { timeoutMs: 20_000 });
    expect(sessions(a)).toBe(1);
    expect(await keys(db, pa)).toContain(`arm ${two!.shard}`);
  });
});
