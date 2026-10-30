// Wake-ups (E07): the Python worker's listener, docs/design/wake-arming.md section 7, against the real
// engine with real worker processes. One test per behaviour section 7's last paragraph lists, and one
// end to end. Workers poll every 30 s, so a task that starts within a second or two was woken; the
// keys each listener holds are read from pg_locks: shard s's arm is the advisory key
// (lock_space(), 1000 + s), held exclusively, its cover (lock_space(), 1100 + s), held shared.

import type { TestDb } from '../../fixtures/index.ts';
import { expect, test } from '../../fixtures/index.ts';
import type { ManagedProcess } from '../../support/processes.ts';
import { waitUntil } from '../../support/wait.ts';
import { shardOf, wakeChannels } from '../notify/helpers.ts';
import { enqueue, taskRow, waitForEffect } from './support.ts';

const IDLE = ['--poll', '30', '--lease', '10', '--concurrency', '2', '--debug'];

/** Queue names on `count` distinct shards, with their channels. */
async function onShards(db: TestDb, count: number): Promise<{ queue: string; channel: string; shard: number }[]> {
  const names = Array.from({ length: 64 }, (_, i) => `wq-${i}`);
  const map = await wakeChannels(db, names);
  const picked: { queue: string; channel: string; shard: number }[] = [];
  for (const queue of names) {
    const channel = map.get(queue) ?? '';
    if (picked.length < count && !picked.some((p) => p.channel === channel)) picked.push({ queue, channel, shard: shardOf(channel) ?? -1 });
  }
  expect(picked).toHaveLength(count);
  return picked;
}

/** The listener backend's PID, from the worker's latest "listening" line (after `after`). */
async function listenerPid(worker: ManagedProcess, after = 0): Promise<number> {
  const line = await worker.waitForLine(/ripresa\.listener: listening for wake-ups on \S+, backend pid (\d+)/, { timeoutMs: 20_000, after });
  return Number(line.match[1]);
}

/** The PID of the worker's current listener backend, from its last "listening" line. */
function latestPid(worker: ManagedProcess): number {
  const found = [...worker.output().matchAll(/ripresa\.listener: listening for wake-ups on \S+, backend pid (\d+)/g)].at(-1);
  return Number(found?.[1] ?? 0);
}

/** The wake keys a backend holds, as "arm <s>" or "cover <s>". */
async function keys(db: TestDb, pid: number): Promise<string[]> {
  const rows = await db.query<{ objid: number; mode: string }>(
    "select objid::int as objid, mode from pg_locks where locktype = 'advisory' and pid = $1 and classid = ripresa.lock_space()::oid and granted order by objid",
    [pid],
  );
  return rows.map((r) => (r.objid >= 1100 ? `cover ${r.objid - 1100}` : `arm ${r.objid - 1000}`));
}

async function holds(db: TestDb, pid: number, key: string, what: string): Promise<void> {
  await waitUntil(async () => ((await keys(db, pid)).includes(key) ? true : undefined), `${what} holding ${key}`, { timeoutMs: 20_000, intervalMs: 20 });
}

/** Milliseconds from the task's enqueue to its handler's first line, both by the database's clock. */
async function wokenIn(db: TestDb, fx: Parameters<typeof waitForEffect>[0], id: string): Promise<number> {
  const started = await waitForEffect(fx, id, 'start', { timeoutMs: 20_000 });
  const row = (await taskRow(db, id)) as unknown as { enqueued_at: string };
  return started.at.getTime() - new Date(row.enqueued_at).getTime();
}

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
    const sent = await other.query<{ handed_over: string }>('select * from ripresa_v1.wake_handover($1) as handed_over', [[q!.channel]]);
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
    await db.query('select * from ripresa_v1.put_queue($1, $2)', [q!.queue, JSON.stringify({ paused: true })]);
    const id = await enqueue(db, q!.queue, 'wake_job', {});
    const locker = await db.session();
    await locker.query('begin');
    expect((await locker.query<{ cancel: string }>('select * from ripresa_v1.cancel($1) as cancel', [id])).rows[0]?.cancel).toBe('cancelled');
    // The unpause wakes the sentinel: its claim skips the locked row, and wake_arm's check reads it
    // committed and ready: it backs off, keeping the arm, instead of sleeping beside it.
    const mark = worker.cursor;
    await db.query('select * from ripresa_v1.put_queue($1, $2)', [q!.queue, JSON.stringify({ paused: false })]);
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
  // asks, raises as a full lock table would (53200). The release gives up its keys all the same and
  // sends nothing, so the worker owes the handover, and sends it alone once the failure is gone.
  test('a wake_release that fails gives up its keys and sends no handover; the worker owes it, and sends it alone once it can', { timeout: 90_000 }, async ({ db, fx, python }) => {
    const [one, two] = await onShards(db, 2);
    const a = await python.worker(['--queues', `${one!.queue},${two!.queue}`, ...IDLE], { name: 'worker-a' });
    const pa = await listenerPid(a);
    await holds(db, pa, `arm ${one!.shard}`, 'worker A');
    await holds(db, pa, `arm ${two!.shard}`, 'worker A');
    const b = await python.worker(['--queues', one!.queue, ...IDLE], { name: 'worker-b' });
    const pb = await listenerPid(b);
    await holds(db, pb, `cover ${one!.shard}`, 'worker B');
    await db.query('alter function ripresa.notify_enabled(text, text) rename to notify_enabled_real');
    await db.query(
      `create function ripresa.notify_enabled(p_queue text, p_kind text) returns boolean language plpgsql as $$
       begin
         if p_queue is null then raise exception 'out of shared memory' using errcode = '53200'; end if;
         return ripresa.notify_enabled_real(p_queue, p_kind);
       end $$`,
    );
    let restored = false;
    const restore = async () => {
      if (restored) return;
      restored = true;
      await db.query('drop function ripresa.notify_enabled(text, text)');
      await db.query('alter function ripresa.notify_enabled_real(text, text) rename to notify_enabled');
    };
    try {
      // A task on the second shard: A gives up every key before it runs, and the first shard's
      // handover, B being covered there, fails.
      const id = await enqueue(db, two!.queue, 'wake_job', {});
      await a.waitForLine(new RegExp(`wake_release failed \\(OutOfMemory: out of shared memory \\(SQLSTATE 53200\\)\\): its keys are given up; the handovers of ${one!.channel} are owed`), { timeoutMs: 20_000 });
      await waitForEffect(fx, id, 'start', { timeoutMs: 20_000 });
      expect(await keys(db, pa)).not.toContain(`arm ${one!.shard}`);
      expect(b.output()).not.toMatch(new RegExp(`notification on ${one!.channel} \\(handover\\)`));
    } finally {
      await restore();
    }
    await a.waitForLine(new RegExp(`owed handovers sent on ${one!.channel} \\(to covered workers on ${one!.channel}\\)`), { timeoutMs: 30_000 });
    await b.waitForLine(new RegExp(`notification on ${one!.channel} \\(handover\\) from backend \\d+`), { timeoutMs: 20_000 });
    // The first shard has a sentinel again (B, or A's listener), and an enqueue there wakes it.
    await waitUntil(
      async () => ([...(await keys(db, pb)), ...(await keys(db, latestPid(a)))].includes(`arm ${one!.shard}`) ? true : undefined),
      'a sentinel on the first shard again',
      { timeoutMs: 20_000, intervalMs: 20 },
    );
    const id2 = await enqueue(db, one!.queue, 'wake_job', {});
    expect(await wokenIn(db, fx, id2)).toBeLessThan(2_000);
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
