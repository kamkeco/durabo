// Wake-ups (E07): the Python worker's listener when things fail, docs/design/wake-arming.md section 7,
// steps 6 to 8, against the real engine with real worker processes (python review 9). The keys each
// listener holds are read from pg_locks (wake-support.ts).

import type { TestDb } from '../../fixtures/index.ts';
import { expect, test } from '../../fixtures/index.ts';
import type { ManagedProcess } from '../../support/processes.ts';
import { enqueue, sleep, waitForEffect } from './support.ts';
import { waitUntil } from '../../support/wait.ts';
import { Listener } from '../notify/helpers.ts';
import { awaitsOf, cpuSeconds, failHandovers, holds, IDLE, keys, latestPid, listenerPid, onShards, renameFunction, sessions, withWorkerRoles, wokenIn } from './wake-support.ts';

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
    // Every handover fails, so the last loss's debt stays owed: in poll-only mode the pool tries it
    // again after each back-off (round 10), a due the loop must wait for, not spin on. A handover is
    // only sent, and so only fails, while a worker is covered: a session stands in for one.
    await failHandovers(db);
    const covered = await db.session();
    await covered.query('select pg_advisory_lock_shared(ripresa.lock_space(), 1100 + $1::int)', [q!.shard]);
    // Three fresh sessions lose their first ping (10 s each), each after it armed the shard: the
    // last loss owes a handover that no session will pay.
    const worker = await python.worker(['--queues', q!.queue, '--poll', '5', '--lease', '10', '--concurrency', '2']);
    const off = await worker.waitForLine(/wake-ups are off, and the worker only polls/, { timeoutMs: 60_000 });
    await worker.waitForLine(new RegExp(`wake_handover from the pool failed .*: the handovers of ${q!.channel} stay owed`), { after: off.seq, timeoutMs: 20_000 });
    await awaitsStayPrompt(db, fx, q!.queue, 3);
    await stopsPromptly(worker);
  });

  // Round 10, item 11: in poll-only mode no session will come, so the last session's debt is paid
  // from the pool once its old backend has ended. A session standing in for a covered worker holds
  // the shard's cover and listens: it hears every handover the worker owed, the last one included.
  test("the poll-only fallback pays its last session's owed handover from the pool, once the old backend has ended: the covered worker hears it", { timeout: 120_000 }, async ({ db, python }) => {
    const [q] = await onShards(db, 1);
    await silencePings(db);
    const covered = await Listener.open(db, [q!.channel], { arm: false });
    await covered.client.query('select pg_advisory_lock_shared(ripresa.lock_space(), 1100 + $1::int)', [q!.shard]);
    const worker = await python.worker(['--queues', q!.queue, '--poll', '5', '--lease', '10', '--concurrency', '2']);
    const off = await worker.waitForLine(/wake-ups are off, and the worker only polls/, { timeoutMs: 60_000 });
    const old = await worker.waitForLine(/old listener backend \d+ has ended/, { after: off.seq, timeoutMs: 20_000 });
    const paid = await worker.waitForLine(new RegExp(`owed handovers sent on ${q!.channel} \\(to covered workers on ${q!.channel}\\), from the pool`), { after: off.seq, timeoutMs: 20_000 });
    expect(paid.seq).toBeGreaterThan(old.seq);
    const sent = worker.lines.filter((l) => /owed handovers sent on/.test(l.text)).length;
    await waitUntil(
      () => (covered.seen.filter((n) => n.channel === q!.channel && n.payload === 'handover').length >= sent ? true : undefined),
      `the ${sent} handovers the worker sent`,
      { timeoutMs: 20_000, intervalMs: 20 },
    );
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

  // Section 7 at 1fa056c, step 8: an error of class 58 (system error) or XX (internal error) is no
  // answer whatever its severity, also on a session that goes on: the server's state is unknown. A
  // wake_release raising XX000 closes the listener, which owes the handover of the shard it passed
  // as armed; each later session's wake_handover raises it too and closes it again, until the
  // failure is gone and a session pays the debt.
  test('a wake_release or wake_handover failing with class XX is no answer: the listener is closed and owes the handover, which a later session pays once it can', { timeout: 90_000 }, async ({ db, fx, python }) => {
    const [one, two] = await onShards(db, 2);
    const a = await python.worker(['--queues', `${one!.queue},${two!.queue}`, ...IDLE], { name: 'worker-a' });
    const pa = await listenerPid(a);
    await holds(db, pa, `arm ${one!.shard}`, 'worker A');
    await holds(db, pa, `arm ${two!.shard}`, 'worker A');
    const b = await python.worker(['--queues', one!.queue, ...IDLE], { name: 'worker-b' });
    await holds(db, await listenerPid(b), `cover ${one!.shard}`, 'worker B');
    const restore = await failHandovers(db, 'XX000');
    const mark = a.cursor;
    try {
      const id = await enqueue(db, two!.queue, 'wake_job', {});
      await a.waitForLine(/the listener is lost \(wake_release: .*SQLSTATE XX000/, { after: mark, timeoutMs: 20_000 });
      await waitForEffect(fx, id, 'start', { timeoutMs: 20_000 });
      await a.waitForLine(/the listener is lost \(wake_handover: .*SQLSTATE XX000/, { after: mark, timeoutMs: 30_000 });
      expect(a.lines.filter((l) => l.seq >= mark && /wake_release failed|wake_handover failed/.test(l.text)).map((l) => l.text)).toEqual([]);
    } finally {
      await restore();
    }
    await a.waitForLine(new RegExp(`owed handovers sent on ${one!.channel} \\(to covered workers on ${one!.channel}\\)`), { after: mark, timeoutMs: 30_000 });
  });

  // Wake arming's review 5 (Astra, item 3): stop waits at most 1 s for old backends to end (step 7),
  // their lookups included. Every lookup of the lost session's backend fails, so it stays recorded
  // with its debt, and at stop each lookup takes 5 s: the debt is given up about a second after the
  // stop request, not once the lookup ends.
  test("stop's one-second wait for an old backend bounds its lookups too", { timeout: 90_000 }, async ({ db, python }) => {
    const [q] = await onShards(db, 1);
    const a = await python.worker(['--queues', q!.queue, ...IDLE, '--slow-stop-lookup', '5'], { name: 'worker-a' });
    const first = await listenerPid(a);
    await holds(db, first, `arm ${q!.shard}`, 'worker A');
    const mark = a.cursor;
    await db.query('select pg_terminate_backend($1)', [first]);
    await a.waitForLine(/the listener is lost/, { after: mark, timeoutMs: 20_000 });
    await listenerPid(a, mark);
    // A few failed lookups, so the claim loop is in the debt's back-off, not in a lookup of its own.
    let seen = mark;
    for (let i = 0; i < 3; i++) seen = (await a.waitForLine(new RegExp(`ending old listener backend ${first}: RuntimeError`), { after: seen, timeoutMs: 20_000 })).seq;
    const stopMark = a.cursor;
    a.signal('SIGTERM');
    const stopping = await a.waitForLine(/stopping: no more claims/, { after: stopMark, timeoutMs: 20_000 });
    const given = await a.waitForLine(/the owed handovers of \S+ aren't sent: old listener backend/, { after: stopMark, timeoutMs: 20_000 });
    expect(given.at - stopping.at).toBeLessThan(3_000);
    expect((await a.waitForExit({ timeoutMs: 20_000 })).code).toBe(0);
  });

  // Section 7, step 9 (STATUS, "Section 7, both reviews of wake arming round 5"; review 5's S7): while
  // the ping's queue_usage is above 0.5, the worker warns at most once a minute, and the minute runs
  // across reconnects. ping_listener notifies here as the engine's does, but answers 0.75, and logs
  // each call. Three sessions are ended, and each new one sends its first ping at once: one warning
  // in all. Before, the queue_usage the ping answered was never read.
  test('a queue_usage above 0.5 is warned about at most once a minute, the minute running across reconnects', { timeout: 90_000 }, async ({ db, python }) => {
    const [q] = await onShards(db, 1);
    await db.query('create table public.ping_calls (at timestamptz not null default clock_timestamp())');
    await db.query('alter function ripresa_v1.ping_listener(text) rename to ping_listener_real');
    await db.query(
      `create function ripresa_v1.ping_listener(p_channel text) returns table (channel text, queue_usage double precision)
       language plpgsql as $$
       begin
         insert into public.ping_calls default values;
         return query select r.channel, 0.75::double precision from ripresa_v1.ping_listener_real(p_channel) as r;
       end $$`,
    );
    const warning = "ripresa\\.listener: PostgreSQL's notification queue, which every database on the server shares, is 75% full: above 50%";
    const worker = await python.worker(['--queues', q!.queue, ...IDLE]);
    let pid = await listenerPid(worker);
    await worker.waitForLine(new RegExp(warning), { timeoutMs: 20_000 });
    for (let session = 2; session <= 4; session++) {
      const mark = worker.cursor;
      await db.query('select pg_terminate_backend($1)', [pid]);
      pid = await listenerPid(worker, mark);
      const started = (await db.one<{ at: Date }>('select backend_start as at from pg_stat_activity where pid = $1', [pid])).at;
      await waitUntil(
        async () => ((await db.one<{ n: number }>('select count(*)::int as n from public.ping_calls where at > $1', [started])).n > 0 ? true : undefined),
        `session ${session}'s first ping`,
        { timeoutMs: 20_000, intervalMs: 20 },
      );
    }
    await sleep(500); // the last ping's answer read, and its warning, if any, logged
    expect([...worker.output().matchAll(new RegExp(warning, 'g'))]).toHaveLength(1);
    expect(worker.output()).not.toMatch(/the listener is lost \(health ping|Traceback/);
  });

  // Wake arming's review 5 (Astra, item 2): a fresh session's first ping goes at once (step 9). The
  // first session is ended while its own first ping is unheard (ping_listener logs each call and,
  // while silenced, notifies nobody); pings then work again. The next session must send its own
  // ping at once, not wait out the old one's timeout and then count it as its own loss.
  test("a fresh session sends its own first ping at once, forgetting the one the lost session left unheard", { timeout: 90_000 }, async ({ db, python }) => {
    const [q] = await onShards(db, 1);
    await db.query('create table public.ping_calls (at timestamptz not null)');
    await db.query('create table public.ping_silent (silent boolean not null)');
    await db.query('insert into public.ping_silent values (true)');
    await db.query('alter function ripresa_v1.ping_listener(text) rename to ping_listener_real');
    await db.query(
      `create function ripresa_v1.ping_listener(p_channel text) returns table (channel text, queue_usage double precision)
       language plpgsql as $$
       begin
         insert into public.ping_calls values (clock_timestamp());
         if (select silent from public.ping_silent) then
           return query select p_channel, 0::double precision;
         else
           return query select * from ripresa_v1.ping_listener_real(p_channel);
         end if;
       end $$`,
    );
    const worker = await python.worker(['--queues', q!.queue, ...IDLE]);
    const first = await listenerPid(worker);
    await waitUntil(async () => ((await db.one<{ n: number }>('select count(*)::int as n from public.ping_calls')).n > 0 ? true : undefined), 'the first ping', { timeoutMs: 20_000, intervalMs: 20 });
    const mark = worker.cursor;
    await db.query('select pg_terminate_backend($1)', [first]);
    await db.query('update public.ping_silent set silent = false');
    const next = await listenerPid(worker, mark);
    const started = (await db.one<{ at: Date }>('select backend_start as at from pg_stat_activity where pid = $1', [next])).at;
    await waitUntil(
      async () => ((await db.one<{ n: number }>('select count(*)::int as n from public.ping_calls where at > $1', [started])).n > 0 ? true : undefined),
      "the next session's own first ping",
      { timeoutMs: 5_000, intervalMs: 20 },
    );
    expect(worker.output()).not.toMatch(/the listener is lost \(health ping/);
  });

  // Decided after wake arming's review 5 (Astra, item 5): a failed wake_release loses the session,
  // whatever the error. A refusal raised before the function runs (here 42883: it is gone) unlocks
  // nothing, so taking it as an answer left both arms held by a live session the worker believed
  // held none. Closing the session frees them, and their handovers are owed.
  test('a wake_release refused before it runs (42883) closes the listener, which frees the arms it still held, and owes their handovers', { timeout: 90_000 }, async ({ db, fx, python }) => {
    const [one, two] = await onShards(db, 2);
    const a = await python.worker(['--queues', `${one!.queue},${two!.queue}`, ...IDLE], { name: 'worker-a' });
    const pa = await listenerPid(a);
    await holds(db, pa, `arm ${one!.shard}`, 'worker A');
    await holds(db, pa, `arm ${two!.shard}`, 'worker A');
    await renameFunction(db, 'wake_release', 'wake_release_gone');
    const mark = a.cursor;
    const id = await enqueue(db, two!.queue, 'wake_job', { sleep: 5 });
    await waitForEffect(fx, id, 'start', { timeoutMs: 20_000 });
    await waitUntil(async () => ((await keys(db, pa)).length === 0 ? true : undefined), 'the arms of the session whose release was refused, freed', { timeoutMs: 10_000, intervalMs: 50 });
    await a.waitForLine(/the listener is lost \(wake_release: UndefinedFunction/, { after: mark, timeoutMs: 20_000 });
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
      // handover fails, which loses that session (decided after wake arming's review 5): both
      // shards' handovers are owed. Once the task is done, A's next session arms both shards again,
      // and every wake_handover it sends meanwhile is refused (53200), for 3 s, on that session.
      const mark = a.cursor;
      const id = await enqueue(db, two!.queue, 'wake_job', {});
      await a.waitForLine(/the listener is lost \(wake_release: OutOfMemory/, { after: mark, timeoutMs: 20_000 });
      const next = await a.waitForLine(/listening for wake-ups on \S+, backend pid (\d+)/, { after: mark, timeoutMs: 20_000 });
      const pa2 = Number(next.match[1]);
      await waitForEffect(fx, id, 'start', { timeoutMs: 20_000 });
      await holds(db, pa2, `arm ${two!.shard}`, "worker A's next session");
      await sleep(3_000);
      expect(a.lines.filter((l) => l.seq >= next.seq && /the listener is lost/.test(l.text)).map((l) => l.text)).toEqual([]);
      expect(sessions(a)).toBe(2);
      expect(await keys(db, pa2)).toContain(`arm ${two!.shard}`);
      const refused = a.lines.filter(
        (l) => l.seq >= next.seq && new RegExp(`wake_handover failed \\(OutOfMemory: out of shared memory \\(SQLSTATE 53200\\)\\): the handovers of \\S*${one!.channel}\\S* stay owed; trying again in`).test(l.text),
      ).length;
      console.log(`wake_handover refused ${refused} times in about 3 s, on one session`);
      expect(refused).toBeGreaterThan(1);
      expect(b.output()).not.toMatch(new RegExp(`notification on ${one!.channel} \\(handover\\)`));
    } finally {
      await restore();
    }
    const pa2 = latestPid(a);
    await a.waitForLine(new RegExp(`owed handovers sent on \\S*${one!.channel}\\S* \\(to covered workers on ${one!.channel}\\)`), { timeoutMs: 20_000 });
    await b.waitForLine(new RegExp(`notification on ${one!.channel} \\(handover\\) from backend ${pa2}`), { timeoutMs: 20_000 });
    expect(sessions(a)).toBe(2);
    expect(await keys(db, pa2)).toContain(`arm ${two!.shard}`);
  });

  // Review 9, L4: the listener's start time came from the pool, which reads NULL when its role can't
  // see the listener's session (listener_dsn as another role, without pg_read_all_stats); the old
  // backend's match then found nothing, and a backend that still held the arm counted as ended at
  // once. A's pool and listener are two worker roles that can't see or signal each other's sessions;
  // the listener goes through a proxy, then directly (the DSN's second host), and the proxy is
  // blackholed, so the old backend lives on, holding the arm, after A has given up on it.
  test("a listener_dsn role the pool's role can't see: the start time is still recorded, the pool never ends the old backend by its PID alone, and the debt is paid once it has gone", { timeout: 120_000 }, async ({ db, fx, network, python }) => {
    const [q] = await onShards(db, 1);
    await withWorkerRoles(db, ['pool', 'listener'], async (urls) => {
      const proxy = await network.proxy({ name: 'listener-a' });
      const via = new URL(proxy.url);
      const direct = new URL(urls.listener as string);
      const dsn = `postgresql://${direct.username}:${direct.password}@${via.hostname}:${via.port},${direct.hostname}:${direct.port || '5432'}${direct.pathname}`;
      const args = ['--queues', q!.queue, '--poll', '1', '--lease', '10', '--debug', '--listener-dsn', dsn];
      const a = await python.worker(args, { name: 'worker-a', env: { RIPRESA_DSN: urls.pool } });
      try {
        const old = await listenerPid(a);
        const started = (await db.one<{ at: string }>('select (extract(epoch from backend_start) * 1000000)::bigint::text as at from pg_stat_activity where pid = $1', [old])).at;
        await holds(db, old, `arm ${q!.shard}`, "worker A's listener");
        const b = await python.worker(['--queues', q!.queue, ...IDLE], { name: 'worker-b' });
        const pb = await listenerPid(b);
        await holds(db, pb, `cover ${q!.shard}`, 'worker B');
        const mark = a.cursor;
        const since = (pattern: RegExp) => a.lines.filter((l) => l.seq >= mark && pattern.test(l.text)).map((l) => l.text);
        const heard = new RegExp(`notification on ${q!.channel} \\(handover\\) from backend`);
        proxy.blackhole();
        try {
          await a.waitForLine(/the listener is lost/, { after: mark, timeoutMs: 30_000 });
          const fresh = await listenerPid(a, mark);
          await a.waitForLine(new RegExp(`old listener backend ${old}(: the pool can't see its start time| has ended)`), { after: mark, timeoutMs: 30_000 });
          await sleep(3_000);
          // Not ended by its PID alone, and nothing handed over while it holds the arm.
          expect(since(/owed handovers sent/)).toEqual([]);
          expect(since(new RegExp(`old listener backend ${old} (has ended|still runs)`))).toEqual([]);
          expect(await keys(db, old)).toEqual([`arm ${q!.shard}`]);
          expect(b.output()).not.toMatch(heard);
          // Once it has gone, A sends the handover: B takes the arm.
          await db.query('select pg_terminate_backend($1)', [old]);
          const ended = await a.waitForLine(new RegExp(`old listener backend ${old} has ended`), { after: mark, timeoutMs: 20_000 });
          const sent = await a.waitForLine(new RegExp(`owed handovers sent on ${q!.channel} \\(to covered workers on ${q!.channel}\\)`), { after: mark, timeoutMs: 20_000 });
          expect(sent.seq).toBeGreaterThan(ended.seq);
          await b.waitForLine(new RegExp(`${heard.source} ${fresh}`), { timeoutMs: 20_000 });
          await waitUntil(
            async () => ([...(await keys(db, pb)), ...(await keys(db, fresh))].includes(`arm ${q!.shard}`) ? true : undefined),
            'a sentinel on the shard again',
            { timeoutMs: 20_000, intervalMs: 20 },
          );
          const id = await enqueue(db, q!.queue, 'wake_job', {});
          expect(await wokenIn(db, fx, id)).toBeLessThan(2_000);
        } finally {
          proxy.pass();
        }
        // The start time A recorded is the old backend's own, which its pool couldn't see; A said
        // so once, at its first session.
        const logged = new RegExp(`backend pid ${old} \\(started (\\d+)\\)`).exec(a.output());
        expect(logged?.[1]).toBe(started); // microseconds since the Unix epoch, exactly
        expect(a.output().match(/the worker's pool can't see the listener's session/g)).toHaveLength(1);
      } finally {
        await a.terminate();
      }
    });
  });

  // Section 7, steps 1 and 8 (STATUS, "Section 7, both reviews of wake arming round 5"; Astra's C1):
  // the listener's start time is an integer, microseconds since the Unix epoch, read on its own
  // session and compared in SQL against the same expression, so the session's TimeZone and DateStyle
  // don't matter. Here listener_dsn sets others than the pool's, and goes through a proxy, then
  // directly (its second host). The proxy is blackholed, so the session is lost while its backend
  // lives on with the arm: step 8 must recognise that backend by its start time and end it before
  // the owed handover goes out, and the pool sees the session. Before, the start time was read as a
  // timestamp, which psycopg can't parse in DateStyle SQL: the listener never started.
  test('a listener session in another TimeZone and DateStyle: its start time, an integer, names its backend to the pool, which ends it before the owed handover', { timeout: 120_000 }, async ({ db, network, python }) => {
    const [q] = await onShards(db, 1);
    const proxy = await network.proxy({ name: 'listener' });
    const via = new URL(proxy.url);
    const direct = new URL(db.url);
    const options = encodeURIComponent('-c datestyle=SQL,DMY -c timezone=Pacific/Chatham');
    const dsn = `postgresql://${direct.username}:${direct.password}@${via.hostname}:${via.port},${direct.hostname}:${direct.port || '5432'}${direct.pathname}?options=${options}`;
    const worker = await python.worker(['--queues', q!.queue, ...IDLE, '--listener-dsn', dsn]);
    const old = await listenerPid(worker);
    await holds(db, old, `arm ${q!.shard}`, 'the worker');
    const mark = worker.cursor;
    proxy.blackhole();
    try {
      await worker.waitForLine(/the listener is lost/, { after: mark, timeoutMs: 40_000 });
      const ended = await worker.waitForLine(new RegExp(`old listener backend ${old} still runs: ended it`), { after: mark, timeoutMs: 30_000 });
      const gone = await worker.waitForLine(new RegExp(`old listener backend ${old} has ended`), { after: mark, timeoutMs: 20_000 });
      const sent = await worker.waitForLine(new RegExp(`owed handovers sent on ${q!.channel}`), { after: mark, timeoutMs: 20_000 });
      expect(ended.seq).toBeLessThan(gone.seq);
      expect(gone.seq).toBeLessThan(sent.seq);
    } finally {
      proxy.pass();
    }
    expect(worker.output()).not.toMatch(/the worker's pool can't see the listener's session|the listener couldn't start|Traceback/);
  });

  // Section 7, step 7 (S8; STATUS, "Section 7, both reviews of wake arming round 5"): at stop the
  // claim loop goes quiet before the final release: no new listener call starts, and the call in
  // flight is awaited. The stop comes here while a safety poll's claim is held up (2 s): once it
  // answers, having found nothing, the shard whose arm the worker holds would be checked. Each
  // wake_* call is logged with the database's time: after the stop, only the final wake_release.
  // Before, the pass went on after the claim, and a wake_check came after the stop was asked for.
  test('a stop asked for during a claim: the claim loop starts no listener call after it, and the final release is the only one', { timeout: 90_000 }, async ({ db, python }) => {
    const [q] = await onShards(db, 1);
    await db.query('create table public.listener_calls (fn text not null, at timestamptz not null default clock_timestamp())');
    for (const fn of ['wake_arm', 'wake_check']) {
      await renameFunction(db, fn, `${fn}_real`);
      await db.query(
        `create function ripresa_v1.${fn}(p_channels text[], p_work jsonb) returns table (channel text, ${fn === 'wake_arm' ? 'key text, ' : ''}state text)
         language plpgsql as $$ begin
           insert into public.listener_calls (fn) values ('${fn}');
           return query select * from ripresa_v1.${fn}_real(p_channels, p_work);
         end $$`,
      );
    }
    await renameFunction(db, 'wake_release', 'wake_release_real');
    await db.query(
      `create function ripresa_v1.wake_release(p_armed text[], p_covered text[]) returns setof text
       language plpgsql as $$ begin
         insert into public.listener_calls (fn) values ('wake_release');
         return query select * from ripresa_v1.wake_release_real(p_armed, p_covered);
       end $$`,
    );
    await db.query('create table public.slow_claims (slow boolean)');
    const sig = await db.one<{ args: string; result: string }>(
      "select pg_get_function_identity_arguments(p.oid) as args, pg_get_function_result(p.oid) as result from pg_proc p where p.oid = 'ripresa_v1.claim'::regproc",
    );
    const names = sig.args.split(',').map((a) => a.trim().split(' ')[0]).join(', ');
    await db.query(`alter function ripresa_v1.claim(${sig.args}) rename to claim_unslowed`);
    await db.query(
      `create function ripresa_v1.claim(${sig.args}) returns ${sig.result} language plpgsql as $$
       begin
         if exists (select 1 from public.slow_claims) then perform pg_sleep(2); end if;
         return query select * from ripresa_v1.claim_unslowed(${names});
       end $$`,
    );
    const worker = await python.worker(['--queues', q!.queue, '--poll', '1', '--lease', '10', '--concurrency', '2', '--debug']);
    await holds(db, await listenerPid(worker), `arm ${q!.shard}`, 'the worker');
    await db.query('insert into public.slow_claims values (true)');
    await waitUntil(
      async () => ((await db.one<{ n: number }>("select count(*)::int as n from pg_stat_activity where wait_event = 'PgSleep' and query like '%ripresa_v1.claim(%'")).n > 0 ? true : undefined),
      'a safety poll claim held up',
      { timeoutMs: 20_000, intervalMs: 20 },
    );
    const asked = (await db.one<{ at: Date }>('select clock_timestamp() as at')).at;
    worker.signal('SIGTERM');
    expect((await worker.waitForExit({ timeoutMs: 30_000 })).code).toBe(0);
    const after = await db.query<{ fn: string }>('select fn from public.listener_calls where at > $1 order by at', [asked]);
    expect(after.map((c) => c.fn)).toEqual(['wake_release']);
  });

  // Section 7, step 8 (STATUS, "Section 7, both reviews of wake arming round 5"; C2): a refused
  // wake_arm loses the session but adds no debt of its own, since an error gives back every key it
  // took; the arms the session already held stay owed. The worker holds the arm of both shards; a
  // notification on the second, with no work behind it, makes it claim that shard, release its key
  // and arm it alone, which the engine refuses (22023). The next session pays the first shard's
  // handover only. Before, the refused arm's shard was owed too.
  test('a refused wake_arm loses the session and adds no debt of its own: only the arms the session held are owed', { timeout: 90_000 }, async ({ db, python }) => {
    const [one, two] = await onShards(db, 2);
    await renameFunction(db, 'wake_arm', 'wake_arm_real');
    await db.query(
      `create function ripresa_v1.wake_arm(p_channels text[], p_work jsonb) returns table (channel text, key text, state text)
       language plpgsql as $$ begin
         if p_channels = array['${two!.channel}'] then
           raise exception 'the test refuses this arm' using errcode = '22023';
         end if;
         return query select * from ripresa_v1.wake_arm_real(p_channels, p_work);
       end $$`,
    );
    const worker = await python.worker(['--queues', `${one!.queue},${two!.queue}`, ...IDLE]);
    const pid = await listenerPid(worker);
    await holds(db, pid, `arm ${one!.shard}`, 'the worker');
    await holds(db, pid, `arm ${two!.shard}`, 'the worker');
    const mark = worker.cursor;
    await db.query('select pg_notify($1, $2)', [two!.channel, '']);
    await worker.waitForLine(/the listener is lost \(wake_arm: .*22023/, { after: mark, timeoutMs: 20_000 });
    const sent = await worker.waitForLine(/owed handovers sent on (\S+) \(/, { after: mark, timeoutMs: 20_000 });
    expect(sent.match[1]).toBe(one!.channel);
  });

  // Section 7, step 7 (wake arming round 6): a release that fails at stop goes through step 8, and
  // only its log line is extra: the reconnect step 8 schedules never comes, and the handovers it
  // leaves owed fall to the covered workers' poll. Before, the worker logged that it would poll
  // meanwhile and connect again.
  test('a wake_release that fails at stop: the worker says the handovers are left to the covered workers\' poll, and never that it connects again', { timeout: 90_000 }, async ({ db, python }) => {
    const [q] = await onShards(db, 1);
    await renameFunction(db, 'wake_release', 'wake_release_real');
    await db.query(
      `create function ripresa_v1.wake_release(p_armed text[], p_covered text[]) returns setof text
       language plpgsql as $$ begin raise exception 'the test fails every release' using errcode = 'XX000'; end $$`,
    );
    const worker = await python.worker(['--queues', q!.queue, ...IDLE]);
    await holds(db, await listenerPid(worker), `arm ${q!.shard}`, 'the worker');
    const mark = worker.cursor;
    worker.signal('SIGTERM');
    expect((await worker.waitForExit({ timeoutMs: 30_000 })).code).toBe(0);
    const lines = worker.lines.filter((l) => l.seq >= mark).map((l) => l.text);
    expect(lines.filter((l) => /the listener is lost while stopping \(wake_release: .*XX000.*: the handovers of \S+ aren't sent, and the covered workers find their work at their poll/.test(l))).toHaveLength(1);
    expect(lines.filter((l) => /connecting again/.test(l))).toEqual([]);
  });

  // Review 10, L6: a failed claim waited out its back-off in the wait that also ends at the
  // listener's event, which only step 5 clears, after a claim succeeds. With the event set (the
  // listener's session lost, here), every pass made one failing claim and logged one warning, with
  // no wait: 4,463 warnings in 3 s at 0.35 cores in the review's probe.
  test("a claim that keeps failing waits out its back-off while the listener's event is set: a handful of warnings in 3 s, at under 0.1 core", { timeout: 90_000 }, async ({ db, fx, python }) => {
    const [q] = await onShards(db, 1);
    const worker = await python.worker(['--queues', q!.queue, '--poll', '30', '--lease', '10', '--concurrency', '1']);
    await holds(db, await listenerPid(worker), `arm ${q!.shard}`, 'the worker');
    await renameFunction(db, 'claim', 'claim_real');
    let renamed = true;
    try {
      // The enqueue's notification wakes the worker, and every claim fails from now on (42883).
      const id = await enqueue(db, q!.queue, 'wake_job', {});
      await worker.waitForLine(/claim failed: .*42883.*; retrying in 0\.4 s/, { timeoutMs: 20_000 });
      const killed = await db.query<{ ok: boolean }>(
        "select pg_terminate_backend(pid) as ok from pg_stat_activity where datname = current_database() and application_name = 'ripresa-listener'",
      );
      expect(killed.map((k) => k.ok)).toEqual([true]);
      const mark = worker.cursor;
      const cpu = await cpuSeconds(worker);
      const began = Date.now();
      await sleep(3_000);
      const used = (await cpuSeconds(worker)) - cpu;
      const elapsed = (Date.now() - began) / 1000;
      const warnings = worker.lines.filter((l) => l.seq >= mark && /WARNING ripresa\.worker: claim failed/.test(l.text));
      console.log(`claims failing, listener lost: ${warnings.length} warnings and ${(used / elapsed).toFixed(3)} cores over ${elapsed.toFixed(1)} s`);
      expect(warnings.length).toBeLessThanOrEqual(8);
      expect(used / elapsed).toBeLessThan(0.1);
      await renameFunction(db, 'claim_real', 'claim');
      renamed = false;
      await waitForEffect(fx, id, 'start', { timeoutMs: 20_000 });
      await stopsPromptly(worker);
    } finally {
      if (renamed) await renameFunction(db, 'claim_real', 'claim');
    }
  });
});
