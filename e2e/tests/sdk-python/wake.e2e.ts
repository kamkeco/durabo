// Wake-ups (E07): the Python worker's listener, docs/design/wake-arming.md section 7, against the real
// engine with real worker processes. One test per behaviour section 7's last paragraph lists, and one
// end to end. Workers poll every 30 s, so a task that starts within a second or two was woken; the
// keys each listener holds are read from pg_locks (wake-support.ts). The listener's failures are
// wake-faults.e2e.ts's.

import { expect, test } from '../../fixtures/index.ts';
import { waitUntil } from '../../support/wait.ts';
import { enqueue, logClaims, taskRow, taskState, waitForEffect } from './support.ts';
import { failHandovers, holdReleaseBesideClaim, holds, IDLE, keys, latestPid, listenerPid, onShards, wokenIn } from './wake-support.ts';

test.describe('python sdk: wake-ups', () => {
  test('an idle worker wakes on an enqueue well before its poll interval (30 s): the handler starts within 2 s', { timeout: 60_000 }, async ({ db, fx, python }) => {
    const [q] = await onShards(db, 1);
    const worker = await python.worker(['--queues', q!.queue, ...IDLE]);
    await holds(db, await listenerPid(worker), `arm ${q!.shard}`, 'the worker');
    const id = await enqueue(db, q!.queue, 'wake_job', {});
    expect(await wokenIn(db, fx, id)).toBeLessThan(2_000);
    expect(worker.output()).toMatch(new RegExp(`notification on ${q!.channel} \\(work\\)`));
  });

  test('a sentinel and a covered worker: one holds the arm, the other the cover; an enqueue wakes them, and they settle as sentinel and covered again', { timeout: 60_000 }, async ({ db, fx, python }) => {
    const [q] = await onShards(db, 1);
    const a = await python.worker(['--queues', q!.queue, ...IDLE], { name: 'worker-a' });
    const pa = await listenerPid(a);
    await holds(db, pa, `arm ${q!.shard}`, 'worker A');
    const b = await python.worker(['--queues', q!.queue, ...IDLE], { name: 'worker-b' });
    const pb = await listenerPid(b);
    await holds(db, pb, `cover ${q!.shard}`, 'worker B');
    const id = await enqueue(db, q!.queue, 'wake_job', {});
    expect(await wokenIn(db, fx, id)).toBeLessThan(2_000);
    // The producer's notification reaches both listeners; the sentinel unlocks first, then claims.
    for (const w of [a, b]) await w.waitForLine(new RegExp(`notification on ${q!.channel} \\(work\\)`));
    await waitUntil(
      async () => {
        const held = [...(await keys(db, pa)), ...(await keys(db, pb))].sort();
        return held.join('|') === [`arm ${q!.shard}`, `cover ${q!.shard}`].join('|') ? held : undefined;
      },
      'one sentinel and one covered worker again',
      { timeoutMs: 20_000, intervalMs: 20 },
    );
  });

  test("a handover with its sender's copy dropped: a sentinel that takes a task hands its other shard over to the worker covered there, and drops its own copy", { timeout: 60_000 }, async ({ db, fx, python }) => {
    const [one, two] = await onShards(db, 2);
    // A serves both queues and arms both shards; B serves the first and is covered there.
    const a = await python.worker(['--queues', `${one!.queue},${two!.queue}`, ...IDLE], { name: 'worker-a' });
    const pa = await listenerPid(a);
    await holds(db, pa, `arm ${one!.shard}`, 'worker A');
    await holds(db, pa, `arm ${two!.shard}`, 'worker A');
    const b = await python.worker(['--queues', one!.queue, ...IDLE], { name: 'worker-b' });
    const pb = await listenerPid(b);
    await holds(db, pb, `cover ${one!.shard}`, 'worker B');
    // A task on the second shard: before it runs, A gives up every key; on the first shard, where B
    // relies on it, it hands over. PostgreSQL delivers the handover to A too, which drops it.
    const id = await enqueue(db, two!.queue, 'wake_job', {});
    expect(await wokenIn(db, fx, id)).toBeLessThan(2_000);
    await b.waitForLine(new RegExp(`notification on ${one!.channel} \\(handover\\) from backend ${pa}`));
    await a.waitForLine(new RegExp(`own notification on ${one!.channel} \\(handover\\) dropped`));
    // B, woken, and A, done with its task, both arm the first shard again: whichever comes first is
    // its sentinel, the other covered. A is the second shard's sentinel again.
    await waitUntil(
      async () => {
        const first = [...(await keys(db, pa)), ...(await keys(db, pb))].filter((k) => k.endsWith(` ${one!.shard}`)).sort();
        return first.join('|') === [`arm ${one!.shard}`, `cover ${one!.shard}`].join('|') ? first : undefined;
      },
      'one sentinel and one covered worker on the first shard',
      { timeoutMs: 20_000, intervalMs: 20 },
    );
    await holds(db, pa, `arm ${two!.shard}`, 'worker A');
    // Nobody hands over again: the handovers stop (no handover wakes a sentinel).
    const handovers = (text: string) => text.split('\n').filter((l) => l.includes('(handover) from backend')).length;
    const before = [handovers(a.output()), handovers(b.output())];
    await new Promise((resolve) => setTimeout(resolve, 1_000));
    expect([handovers(a.output()), handovers(b.output())]).toEqual(before);
  });

  // Behind a session pooler the driver's backend PID (psycopg's conn.info.backend_pid) is the
  // pooler's, so step 1 reads the listener's own with pg_backend_pid(), on its session, and both the
  // notifications' filter and the pool's view of the session use it (round 10). Worker A stands in
  // for one behind a pooler: every connection it opens reports PID 2147483000.
  test("behind a session pooler (the driver reports another PID), the listener names its backend by pg_backend_pid(): its keys, its own handover dropped, the pool's view of it", { timeout: 60_000 }, async ({ db, fx, python }) => {
    const pooled = 2147483000;
    const [one, two] = await onShards(db, 2);
    const a = await python.worker(['--queues', `${one!.queue},${two!.queue}`, ...IDLE, '--pooled-pid', String(pooled)], { name: 'worker-a' });
    const pa = await listenerPid(a);
    expect(pa).not.toBe(pooled);
    await holds(db, pa, `arm ${one!.shard}`, 'worker A');
    await holds(db, pa, `arm ${two!.shard}`, 'worker A');
    const b = await python.worker(['--queues', one!.queue, ...IDLE], { name: 'worker-b' });
    await holds(db, await listenerPid(b), `cover ${one!.shard}`, 'worker B');
    // A's task on the second shard: A hands the first over, and drops its own copy by the PID.
    const id = await enqueue(db, two!.queue, 'wake_job', {});
    await waitForEffect(fx, id, 'start', { timeoutMs: 20_000 });
    await b.waitForLine(new RegExp(`notification on ${one!.channel} \\(handover\\) from backend ${pa}`));
    await a.waitForLine(new RegExp(`own notification on ${one!.channel} \\(handover\\) dropped`));
    expect(a.output()).not.toMatch(new RegExp(`notification on ${one!.channel} \\(handover\\) from backend`));
    // The pool sees the session it names (no warning that it can't).
    expect(a.output()).not.toMatch(/can't see the listener's session/);
  });

  // Decided since round 9 (STATUS, "Jitter"): the poll-only loop and the safety poll each wait a
  // uniformly random 0.8 to 1.2 times the poll interval, so a fleet started together doesn't poll in
  // step. Three poll-only workers and one with wake-ups (its safety poll) poll an empty queue every
  // second, and the database logs each claim. Without the jitter every gap between one worker's
  // claims is the interval plus its round trips, over 1 s, and the fleet keeps the phases it started
  // with.
  test("a fleet's polls don't line up: poll-only workers and an armed worker's safety poll wait 0.8 to 1.2 times the interval", { timeout: 120_000 }, async ({ db, python }) => {
    const [q] = await onShards(db, 1);
    await logClaims(db);
    await Promise.all(
      [0, 1, 2, 3].map((i) => python.worker(['--queues', q!.queue, '--poll', '1', '--lease', '10', ...(i < 3 ? ['--no-wake-ups'] : [])], { name: `worker-${i}` })),
    );
    await waitUntil(
      async () => {
        const counts = await db.query<{ n: number }>('select count(*)::int as n from public.claim_log group by worker');
        return counts.length === 4 && counts.every((c) => c.n >= 19) ? true : undefined;
      },
      'nineteen claims from each worker',
      { timeoutMs: 90_000, intervalMs: 500 },
    );
    // The gaps between each worker's claims, its first three (its start) left out.
    const rows = await db.query<{ worker: string; gap: number }>(
      `select worker::text as worker, gap from (
         select worker, extract(epoch from at - lag(at) over w)::float8 as gap, row_number() over w as n
         from public.claim_log window w as (partition by worker order by at)) g
       where n > 3 and n <= 19 order by worker, n`,
    );
    const gaps = new Map<string, number[]>();
    for (const r of rows) gaps.set(r.worker, [...(gaps.get(r.worker) ?? []), r.gap]);
    console.log([...gaps.values()].map((g) => g.map((s) => s.toFixed(3)).join(' ')).join('\n'));
    expect(gaps.size).toBe(4);
    expect(Math.min(...rows.map((r) => r.gap))).toBeLessThan(0.98);
    for (const list of gaps.values()) expect(Math.max(...list) - Math.min(...list)).toBeGreaterThan(0.1);
  });

  // Step 5 sends a flagged shard's release on the listener and its claim on the pool at once (round
  // 10), and the task the claim took starts only once both have answered (step 3). The test's
  // wake_release and claim meet whichever reaches PostgreSQL first (holdReleaseBesideClaim): the
  // release holds its answer while the task is ready, and the claim waits until the release is out.
  // Sent in series, one would wait for the other in vain. Until round 13 the helper recorded nothing
  // when the claim had taken the task before the release began (Astra's round-12 follow-up).
  test('a woken sentinel sends its release beside its claim: the claim takes the task while the release is out, and the handler starts once the release has answered', { timeout: 60_000 }, async ({ db, fx, python }) => {
    const [q] = await onShards(db, 1);
    await holdReleaseBesideClaim(db, q!.queue);
    const worker = await python.worker(['--queues', q!.queue, ...IDLE]);
    await holds(db, await listenerPid(worker), `arm ${q!.shard}`, 'the worker');
    // The key is visible before wake_arm checks for work. Enqueue only after it has answered
    // armed, so this task wakes an idle sentinel and cannot be taken by the initial check.
    await worker.waitForLine(new RegExp(`wake_arm: ${q!.channel} arm armed`), { timeoutMs: 20_000 });
    const id = await enqueue(db, q!.queue, 'wake_job', {});
    const started = await waitForEffect(fx, id, 'start', { timeoutMs: 20_000 });
    await worker.waitForLine(new RegExp(`wake_release: armed \\['${q!.channel}'\\]`));
    const seen = await db.query<{ claimed: boolean; answered: Date }>('select claimed, answered from public.release_seen order by answered');
    expect(seen.map((s) => s.claimed)).toEqual([true]);
    const claims = await db.query<{ saw_release: boolean }>('select saw_release from public.claim_seen order by at');
    expect(claims.map((c) => c.saw_release)).toEqual([true]);
    expect(started.at.getTime()).toBeGreaterThanOrEqual(seen[0]!.answered.getTime());
    await expect.poll(async () => (await taskRow(db, id)).state, { timeout: 20_000 }).toBe('succeeded');
  });

  // Section 7, "The listener session": no statement timeout, whatever the role's, the database's or
  // the DSN's default (wake arming's review 5, Astra, item 4); its calls have the client's 5 s
  // deadline instead. The database's default here is 300 ms, and the test's wake_release takes 1 s.
  test('the listener runs without a statement timeout whatever the database default: a release that takes a second answers', { timeout: 60_000 }, async ({ db, fx, python }) => {
    const [q] = await onShards(db, 1);
    await db.query('alter function durabo_v1.wake_release(text[], text[]) rename to wake_release_real');
    await db.query(
      `create function durabo_v1.wake_release(p_armed text[], p_covered text[]) returns setof text
       language plpgsql volatile security definer set search_path = pg_catalog, durabo, pg_temp as $$
       begin
         perform pg_sleep(1);
         return query select * from durabo_v1.wake_release_real(p_armed, p_covered);
       end $$`,
    );
    await db.query(`alter database ${db.name} set statement_timeout = '300ms'`);
    try {
      const worker = await python.worker(['--queues', q!.queue, ...IDLE]);
      await holds(db, await listenerPid(worker), `arm ${q!.shard}`, 'the worker');
      const id = await enqueue(db, q!.queue, 'wake_job', {});
      await waitForEffect(fx, id, 'start', { timeoutMs: 20_000 });
      await worker.waitForLine(new RegExp(`wake_release: armed \\['${q!.channel}'\\]`), { timeoutMs: 20_000 });
      expect(worker.output()).not.toMatch(/the listener is lost/);
    } finally {
      await db.query(`alter database ${db.name} reset statement_timeout`);
    }
  });

  test("a sentinel drops another's handover: the covered worker acts on it and is covered again", { timeout: 60_000 }, async ({ db, python }) => {
    const [q] = await onShards(db, 1);
    const a = await python.worker(['--queues', q!.queue, ...IDLE], { name: 'worker-a' });
    const pa = await listenerPid(a);
    await holds(db, pa, `arm ${q!.shard}`, 'worker A');
    const b = await python.worker(['--queues', q!.queue, ...IDLE], { name: 'worker-b' });
    const pb = await listenerPid(b);
    await holds(db, pb, `cover ${q!.shard}`, 'worker B');
    // Another backend, standing in for a worker that gave the shard's arm up, hands over: B holds
    // the cover, so the handover is sent.
    const other = await db.session();
    const sent = await other.query<{ handed_over: string }>('select * from durabo_v1.wake_handover($1) as handed_over', [[q!.channel]]);
    expect(sent.rows.map((r) => r.handed_over)).toEqual([q!.channel]);
    const sender = (await other.query<{ pid: number }>('select pg_backend_pid() as pid')).rows[0]?.pid;
    await a.waitForLine(new RegExp(`handover on ${q!.channel} from backend ${sender} dropped: this worker holds the arm`));
    const acted = await b.waitForLine(new RegExp(`notification on ${q!.channel} \\(handover\\) from backend ${sender}`));
    await b.waitForLine(new RegExp(`wake_release: armed \\[\\], covered \\['${q!.channel}'\\]`), { after: acted.seq });
    await b.waitForLine(new RegExp(`wake_arm: ${q!.channel} cover covered`), { after: acted.seq });
    expect(await keys(db, pa)).toEqual([`arm ${q!.shard}`]);
    await holds(db, pb, `cover ${q!.shard}`, 'worker B');
  });

  test('a ready row an open transaction locks keeps the sentinel backing off, holding the arm; after the rollback, which notifies nobody, it claims the row', { timeout: 60_000 }, async ({ db, fx, python }) => {
    const [q] = await onShards(db, 1);
    const worker = await python.worker(['--queues', q!.queue, ...IDLE]);
    const pid = await listenerPid(worker);
    await holds(db, pid, `arm ${q!.shard}`, 'the worker');
    // A ready task in a paused queue, which nothing claims; then a cancellation holds its row, open.
    await db.query('select * from durabo_v1.put_queue($1, $2)', [q!.queue, JSON.stringify({ paused: true })]);
    const id = await enqueue(db, q!.queue, 'wake_job', {});
    const locker = await db.session();
    await locker.query('begin');
    expect((await locker.query<{ cancel: string }>('select * from durabo_v1.cancel($1) as cancel', [id])).rows[0]?.cancel).toBe('cancelled');
    // The unpause wakes the sentinel: its claim skips the locked row, and wake_arm's check reads it
    // committed and ready: it backs off, keeping the arm, instead of sleeping beside it.
    const mark = worker.cursor;
    await db.query('select * from durabo_v1.put_queue($1, $2)', [q!.queue, JSON.stringify({ paused: false })]);
    await worker.waitForLine(new RegExp(`wake_arm: ${q!.channel} arm locked`), { after: mark, timeoutMs: 20_000 });
    await holds(db, pid, `arm ${q!.shard}`, 'the worker');
    await locker.query('rollback');
    const rolledBack = (await db.one<{ now: Date }>('select clock_timestamp() as now')).now;
    // The back-off (10 ms doubling to 1 s) ends, the check finds the row, and the claim takes it.
    const started = await waitForEffect(fx, id, 'start', { timeoutMs: 20_000 });
    expect(started.at.getTime() - rolledBack.getTime()).toBeLessThan(2_500);
    await expect.poll(async () => (await taskRow(db, id)).state, { timeout: 20_000 }).toBe('succeeded');
  });

  test('a database whose default isolation the engine refuses (serializable): the listener opens at READ COMMITTED from its startup options, arms and wakes', { timeout: 60_000 }, async ({ db, fx, python }) => {
    const [q] = await onShards(db, 1);
    await db.query(`alter database ${db.name} set default_transaction_isolation = 'serializable'`);
    try {
      const probe = await db.session();
      expect((await probe.query<{ level: string }>("select current_setting('transaction_isolation') as level")).rows[0]?.level).toBe('serializable');
      const worker = await python.worker(['--queues', q!.queue, ...IDLE]);
      await holds(db, await listenerPid(worker), `arm ${q!.shard}`, 'the worker');
      const id = await enqueue(db, q!.queue, 'wake_job', {});
      expect(await wokenIn(db, fx, id)).toBeLessThan(2_000);
      expect(worker.output()).not.toMatch(/must run READ COMMITTED|SQLSTATE 25000/);
    } finally {
      await db.query(`alter database ${db.name} reset default_transaction_isolation`);
    }
  });

  // The handover fails inside wake_release: notify_enabled(null, 'wake'), which only a handover
  // asks, raises as a full lock table would (53200). A failed release loses the session (decided
  // after wake arming's review 5), so the worker owes the handovers of the shards it passed as armed,
  // and sends them alone once the failure is gone, on its next session, while its one slot is still
  // busy (review 9, L1): B, covered, is idle beside new work meanwhile.
  test('a wake_release that fails closes the listener and sends no handover; the worker owes the handovers, and sends them alone once it can, while its every slot is busy', { timeout: 90_000 }, async ({ db, fx, python }) => {
    const [one, two] = await onShards(db, 2);
    const a = await python.worker(['--queues', `${one!.queue},${two!.queue}`, ...IDLE, '--concurrency', '1'], { name: 'worker-a' });
    const pa = await listenerPid(a);
    await holds(db, pa, `arm ${one!.shard}`, 'worker A');
    await holds(db, pa, `arm ${two!.shard}`, 'worker A');
    const b = await python.worker(['--queues', one!.queue, ...IDLE], { name: 'worker-b' });
    const pb = await listenerPid(b);
    await holds(db, pb, `cover ${one!.shard}`, 'worker B');
    const restore = await failHandovers(db);
    let long = '';
    try {
      // A long task on the second shard: A gives up every key before it runs, and the first shard's
      // handover, B being covered there, fails. A's one slot stays busy for 20 s.
      long = await enqueue(db, two!.queue, 'wake_job', { sleep: 20 });
      await a.waitForLine(/the listener is lost \(wake_release: OutOfMemory: out of shared memory \(SQLSTATE 53200\)\)/, { timeoutMs: 20_000 });
      await waitForEffect(fx, long, 'start', { timeoutMs: 20_000 });
      expect(await keys(db, pa)).not.toContain(`arm ${one!.shard}`);
      expect(b.output()).not.toMatch(new RegExp(`notification on ${one!.channel} \\(handover\\)`));
    } finally {
      await restore();
    }
    // A task on the first shard, while the long one runs: B, handed over to, wakes within 2 s.
    const id2 = await enqueue(db, one!.queue, 'wake_job', {});
    expect(await wokenIn(db, fx, id2)).toBeLessThan(2_000);
    expect(await taskState(db, long)).toBe('running');
    await a.waitForLine(new RegExp(`owed handovers sent on \\S*${one!.channel}\\S* \\(to covered workers on ${one!.channel}\\)`), { timeoutMs: 30_000 });
    await b.waitForLine(new RegExp(`notification on ${one!.channel} \\(handover\\) from backend \\d+`), { timeoutMs: 20_000 });
    // The first shard has a sentinel again (B, or A's listener once its slot is free), and an
    // enqueue there wakes it.
    await waitUntil(
      async () => ([...(await keys(db, pb)), ...(await keys(db, latestPid(a)))].includes(`arm ${one!.shard}`) ? true : undefined),
      'a sentinel on the first shard again',
      { timeoutMs: 20_000, intervalMs: 20 },
    );
    const id3 = await enqueue(db, one!.queue, 'wake_job', {});
    expect(await wokenIn(db, fx, id3)).toBeLessThan(2_000);
  });

  // The old listener goes through a proxy that the test blackholes, so its backend lives on, holding
  // the arm, after the worker gave up on it; the worker connects again directly (the DSN's second
  // host). It ends the old backend from its pool and sends the owed handover only once that backend
  // is gone, while the blackhole still holds it: a handover sent before would wake the covered worker
  // to an arm still held, and it would sleep again with nobody left to hand over.
  test('a listener closed while it was the sentinel owes a handover, sent only after the old backend has ended', { timeout: 90_000 }, async ({ db, network, python }) => {
    const [q] = await onShards(db, 1);
    const proxy = await network.proxy({ name: 'listener-a' });
    const via = new URL(proxy.url);
    const direct = new URL(db.url);
    // Two hosts, tried in order: the proxy, then the server itself once the proxy times out.
    const auth = direct.username ? `${direct.username}${direct.password ? `:${direct.password}` : ''}@` : '';
    const dsn = `postgresql://${auth}${via.hostname}:${via.port},${direct.hostname}:${direct.port || '5432'}${direct.pathname}${direct.search}`;
    const a = await python.worker(['--queues', q!.queue, '--poll', '1', '--lease', '10', '--debug', '--listener-dsn', dsn], { name: 'worker-a' });
    const old = await listenerPid(a);
    await holds(db, old, `arm ${q!.shard}`, "worker A's listener");
    const b = await python.worker(['--queues', q!.queue, ...IDLE], { name: 'worker-b' });
    const pb = await listenerPid(b);
    await holds(db, pb, `cover ${q!.shard}`, 'worker B');
    const mark = a.cursor;
    proxy.blackhole();
    try {
      await a.waitForLine(/the listener is lost/, { after: mark, timeoutMs: 30_000 });
      const fresh = await listenerPid(a, mark);
      expect(fresh).not.toBe(old);
      const ended = await a.waitForLine(new RegExp(`old listener backend ${old} has ended`), { after: mark, timeoutMs: 30_000 });
      const sent = await a.waitForLine(new RegExp(`owed handovers sent on ${q!.channel} \\(to covered workers on ${q!.channel}\\)`), { after: mark, timeoutMs: 30_000 });
      expect(sent.seq).toBeGreaterThan(ended.seq);
      expect(a.output()).toMatch(new RegExp(`old listener backend ${old} still runs: ended it`));
      // Gone, though nothing has crossed the blackhole: the worker ended it.
      expect(await db.query('select 1 from pg_stat_activity where pid = $1', [old])).toEqual([]);
      await b.waitForLine(new RegExp(`notification on ${q!.channel} \\(handover\\) from backend ${fresh}`), { timeoutMs: 20_000 });
      // The shard has a sentinel again: B, or A's new listener.
      await waitUntil(
        async () => ([...(await keys(db, pb)), ...(await keys(db, fresh))].includes(`arm ${q!.shard}`) ? true : undefined),
        'a sentinel on the shard again',
        { timeoutMs: 20_000, intervalMs: 20 },
      );
    } finally {
      proxy.pass();
    }
  });
});
