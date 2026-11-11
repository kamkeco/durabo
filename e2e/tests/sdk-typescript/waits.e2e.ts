// E06 in the TypeScript SDK (core contract, section "Waits, mailboxes and child workflows (E06)",
// its SDK rules): spawn, child waits, receive, send, continueAsNew and the producer's send, against
// the real engine. Parents run on queue `waits` and children on `kids` (tasks-waits.ts): a test
// starts the children's worker once the parent waits, so the parent suspends and replays.

import { randomUUID } from 'node:crypto';
import { mkdtempSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

import { expect } from '../../fixtures/index.ts';
import type { TestDb } from '../../fixtures/db.ts';
import { attempts, enqueue, fxSummary, taskRow, taskState, test, waitForEffect } from './support.ts';

const lastJson = (stdout: string): unknown => JSON.parse(stdout.trim().split('\n').at(-1) ?? 'null');
const PARENTS = ['--queues', 'waits', '--concurrency', '4'];
const KIDS = ['--queues', 'kids', '--concurrency', '8'];
/** Holds the worker's lease thread back from starting for `ms` (see e2e/workers/typescript/slow-keeper.ts). */
const slowKeeper = (ms: number): Record<string, string> => ({
  NODE_OPTIONS: `--import=${fileURLToPath(new URL('../../workers/typescript/slow-keeper.ts', import.meta.url))}`,
  SLOW_KEEPER_MS: String(ms),
});

async function children(db: TestDb, parent: string): Promise<Array<{ id: string; n: number; state: string }>> {
  return db.query<{ id: string; n: number; state: string }>(
    "select id::text, (payload ->> 'n')::int as n, state from ripresa_test.tasks where parent_id = $1 order by (payload ->> 'n')::int, task",
    [parent],
  );
}

async function checkpoints(db: TestDb, task: string): Promise<Array<{ seq: number; kind: string; name: string; value: unknown }>> {
  return db.query('select seq, kind, name, value from ripresa_test.checkpoints where task_id = $1 order by seq', [task]);
}

test.describe('typescript sdk: waits, mailboxes and child workflows (E06)', () => {
  test('spawn and waitAll: each child once, its outcome in spawn order (a failure included), and the replay across the suspension runs nothing twice', { timeout: 90_000 }, async ({ db, fx, typescript }) => {
    const id = await enqueue(db, 'waits', 'fanout', { kids: [{ n: 1 }, { n: 2, fail: true }, { n: 3 }] });
    await typescript.worker(PARENTS, { name: 'ts-parents' });
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('waiting');
    expect((await checkpoints(db, id)).map((c) => `${c.seq} ${c.kind} ${c.name}`)).toEqual(['0 step before', '1 spawn kid', '2 spawn kid', '3 spawn kid']);

    await typescript.worker(KIDS, { name: 'ts-kids' });
    await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('succeeded');
    const kids = await children(db, id);
    expect(kids.map((k) => [k.n, k.state])).toEqual([[1, 'succeeded'], [2, 'failed'], [3, 'succeeded']]);
    expect((await taskRow(db, id)).result).toEqual({
      outcome: 'value',
      children: [
        { taskId: kids[0]?.id, state: 'succeeded', result: 2 },
        { taskId: kids[1]?.id, state: 'failed', error: expect.objectContaining({ type: 'NonRetryableError', message: 'kid 2 failed' }) },
        { taskId: kids[2]?.id, state: 'succeeded', result: 6 },
      ],
    });
    expect(await fxSummary(fx, id)).toEqual({ 'before/done@1': 1, 'after/done@2': 1 });
    expect(await attempts(db, id)).toEqual([{ epoch: 1, outcome: 'waiting' }, { epoch: 2, outcome: 'succeeded' }]);
    expect((await checkpoints(db, id)).find((c) => c.seq === 4)).toMatchObject({ kind: 'wait', name: 'wait', value: { outcome: 'value', value: { mode: 'all', count: 3 } } });
  });

  test('waitFirst: the first child to finish wins, with its index, whatever the others do later', { timeout: 90_000 }, async ({ db, typescript }) => {
    const hold = join(mkdtempSync(join(tmpdir(), 'ripresa-first-')), 'go');
    const id = await enqueue(db, 'waits', 'fanout', { kids: [{ n: 1, hold }, { n: 2 }], mode: 'first' });
    await typescript.worker(PARENTS, { name: 'ts-parents' });
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('waiting');
    await typescript.worker(KIDS, { name: 'ts-kids' });
    await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('succeeded');
    const kids = await children(db, id);
    expect((await taskRow(db, id)).result).toEqual({ outcome: 'value', index: 1, child: { taskId: kids[1]?.id, state: 'succeeded', result: 4 } });
    // The loser finishes too, or the cascade cancels it first (its parent is final: section
    // "Waits, mailboxes and child workflows (E06)", Ownership); either way the winner stays recorded.
    writeFileSync(hold, 'go');
    await expect.poll(async () => (await children(db, id))[0]?.state, { timeout: 20_000 }).toMatch(/^(succeeded|cancelled)$/);
    expect((await db.query('select idx, child_id::text as child from ripresa_test.wait_results where task_id = $1', [id]))).toEqual([{ idx: 1, child: kids[1]?.id }]);
  });

  test('a child wait that times out: the outcome timeout, and its children cancelled unless cancelOnTimeout is false', { timeout: 90_000 }, async ({ db, typescript }) => {
    // Each parent waits for its child again after the timeout, without one, so it outlives the
    // timeout (a final parent's open children are cancelled anyway, by the cascade).
    const dir = mkdtempSync(join(tmpdir(), 'ripresa-timeout-'));
    const cancelled = await enqueue(db, 'waits', 'fanout', { kids: [{ n: 1, hold: join(dir, 'one') }], timeoutMs: 1_500, rewait: true });
    const kept = await enqueue(db, 'waits', 'fanout', { kids: [{ n: 2, hold: join(dir, 'two') }], timeoutMs: 1_500, cancelOnTimeout: false, rewait: true });
    await typescript.worker(KIDS, { name: 'ts-kids' });
    await typescript.worker(PARENTS, { name: 'ts-parents' });
    await expect.poll(() => taskState(db, cancelled), { timeout: 30_000 }).toBe('succeeded');
    const one = (await children(db, cancelled))[0];
    expect((await taskRow(db, cancelled)).result).toEqual({ first: { outcome: 'timeout' }, then: { outcome: 'value', children: [{ taskId: one?.id, state: 'cancelled', error: null }] } });

    await expect.poll(async () => (await checkpoints(db, kept)).filter((c) => c.kind === 'wait').length, { timeout: 30_000 }).toBe(1); // timed out, waits again
    await expect.poll(() => taskState(db, kept), { timeout: 30_000 }).toBe('waiting');
    expect((await children(db, kept))[0]?.state).toBe('running');
    writeFileSync(join(dir, 'two'), 'go');
    await expect.poll(() => taskState(db, kept), { timeout: 30_000 }).toBe('succeeded');
    const two = (await children(db, kept))[0];
    expect((await taskRow(db, kept)).result).toEqual({ first: { outcome: 'timeout' }, then: { outcome: 'value', children: [{ taskId: two?.id, state: 'succeeded', result: 4 }] } });
  });

  test('a quarantined child is not final: an all-wait times out (and the cascade cancels it), a first-wait takes another child', { timeout: 90_000 }, async ({ db, typescript }) => {
    const all = await enqueue(db, 'waits', 'fanout', { kids: [{ n: 1 }], bad: 1, timeoutMs: 3_000 });
    const first = await enqueue(db, 'waits', 'fanout', { kids: [{ n: 2 }], bad: 1, badFirst: true, mode: 'first' });
    await typescript.worker(KIDS, { name: 'ts-kids' });
    await typescript.worker(PARENTS, { name: 'ts-parents' });
    await expect.poll(() => taskState(db, all), { timeout: 30_000 }).toBe('succeeded');
    expect((await taskRow(db, all)).result).toEqual({ outcome: 'timeout' });
    await expect.poll(async () => (await children(db, all)).map((k) => k.state).sort(), { timeout: 30_000 }).toEqual(['cancelled', 'succeeded']);
    await expect.poll(() => taskState(db, first), { timeout: 30_000 }).toBe('succeeded');
    // The undecodable child, spawned first, was quarantined before the other finished: it didn't win.
    expect((await taskRow(db, first)).result).toMatchObject({ outcome: 'value', index: 1, child: { state: 'succeeded', result: 4 } });
    expect(['quarantined', 'cancelled']).toContain((await db.one<{ state: string }>("select state from ripresa_test.tasks where parent_id = $1 and task = 'bad_kid'", [first])).state);
  });

  test("receive: a message queued before the receive is taken at once; a waiting receive is woken by the producer's send, and a rolled-back send changes nothing", { timeout: 90_000 }, async ({ db, fx, typescript }) => {
    const early = await enqueue(db, 'waits', 'inbox', { topic: 'early' });
    const late = await enqueue(db, 'waits', 'inbox', { topic: 'approve' });
    const sent = lastJson((await typescript.run('producer.ts', ['send', early, 'early', '{"n": 1}'])).stdout) as { rolledBack: unknown; results: unknown[] };
    expect(sent).toEqual({ rolledBack: { taskId: early, delivery: 'queued' }, results: [{ taskId: early, delivery: 'queued' }] });

    await typescript.worker(PARENTS, { name: 'ts-parents' });
    await expect.poll(() => taskState(db, early), { timeout: 20_000 }).toBe('succeeded');
    expect((await taskRow(db, early)).result).toEqual({ outcome: 'value', value: { n: 1 } });
    expect(await attempts(db, early)).toEqual([{ epoch: 1, outcome: 'succeeded' }]); // resolved at once, no suspension

    await expect.poll(() => taskState(db, late), { timeout: 20_000 }).toBe('waiting');
    const woke = lastJson((await typescript.run('producer.ts', ['send', late, 'approve', '{"ok": true}'])).stdout);
    expect(woke).toEqual({ rolledBack: { taskId: late, delivery: 'delivered' }, results: [{ taskId: late, delivery: 'delivered' }] });
    await expect.poll(() => taskState(db, late), { timeout: 20_000 }).toBe('succeeded');
    expect((await taskRow(db, late)).result).toEqual({ outcome: 'value', value: { ok: true } });
    expect(await fxSummary(fx, late)).toEqual({ 'before/done@1': 1, 'after/done@2': 1 });
    expect((await checkpoints(db, late))[1]).toMatchObject({ kind: 'receive', name: 'approve', value: { outcome: 'value', value: { ok: true } } });
  });

  test('receive timeouts: 0 resolves at once without suspending, a later one suspends and resumes with the outcome timeout', { timeout: 60_000 }, async ({ db, typescript }) => {
    const zero = await enqueue(db, 'waits', 'inbox', { topic: 'none', timeoutMs: 0 });
    const later = await enqueue(db, 'waits', 'inbox', { topic: 'none', timeoutMs: 1_500 });
    await typescript.worker(PARENTS, { name: 'ts-parents' });
    for (const id of [zero, later]) {
      await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('succeeded');
      expect((await taskRow(db, id)).result).toEqual({ outcome: 'timeout' });
    }
    expect(await attempts(db, zero)).toEqual([{ epoch: 1, outcome: 'succeeded' }]);
    expect(await attempts(db, later)).toEqual([{ epoch: 1, outcome: 'waiting' }, { epoch: 2, outcome: 'succeeded' }]);
  });

  test("a durable send: delivered to a waiting receive, and not sent again when the sender's replay passes it", { timeout: 60_000 }, async ({ db, fx, typescript }) => {
    const target = await enqueue(db, 'waits', 'inbox', { topic: 'ping' });
    await typescript.worker(PARENTS, { name: 'ts-parents' });
    await expect.poll(() => taskState(db, target), { timeout: 20_000 }).toBe('waiting');
    const id = await enqueue(db, 'waits', 'sender', { target, topic: 'ping', value: [1, 2] });
    await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('succeeded');
    await expect.poll(() => taskState(db, target), { timeout: 30_000 }).toBe('succeeded');
    expect((await taskRow(db, id)).result).toEqual({ taskId: target, delivery: 'delivered' });
    expect((await taskRow(db, target)).result).toEqual({ outcome: 'value', value: [1, 2] });
    // Two attempts recorded what the send did; the second replayed it.
    const sends = (await fx.entries(`${id}/sent`, { phase: 'done' })).map((e) => [e.attempt, e.detail]);
    expect(sends).toEqual([[1, { taskId: target, delivery: 'delivered' }], [2, { taskId: target, delivery: 'delivered' }]]);
    expect(await db.one('select count(*)::int as n from ripresa_test.messages where task_id = $1', [target])).toEqual({ n: 0 });
  });

  test('cancelling a waiting parent cancels it at once, and the cascade cancels its running children', { timeout: 90_000 }, async ({ db, typescript }) => {
    const hold = join(mkdtempSync(join(tmpdir(), 'ripresa-cascade-')), 'never');
    const id = await enqueue(db, 'waits', 'fanout', { kids: [{ n: 1, hold }, { n: 2, hold }] });
    await typescript.worker(KIDS, { name: 'ts-kids' });
    await typescript.worker(PARENTS, { name: 'ts-parents' });
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('waiting');
    await expect.poll(async () => (await children(db, id)).map((k) => k.state), { timeout: 20_000 }).toEqual(['running', 'running']);
    expect(await db.one('select ripresa_v1.cancel($1) as status', [id])).toEqual({ status: 'cancelled' });
    expect(await taskState(db, id)).toBe('cancelled');
    await expect.poll(async () => (await children(db, id)).map((k) => k.state), { timeout: 30_000 }).toEqual(['cancelled', 'cancelled']);
    expect((await checkpoints(db, id)).at(-1)).toMatchObject({ kind: 'wait', value: { outcome: 'cancelled' } });
  });

  test('a wait called while cancellation is requested cancels the task instead of waiting', { timeout: 60_000 }, async ({ db, fx, typescript }) => {
    const go = join(mkdtempSync(join(tmpdir(), 'ripresa-cancel-wait-')), 'go');
    const id = await enqueue(db, 'waits', 'inbox', { topic: 'never', go });
    // A 30 s lease renews every 10 s, but the renewer's first renewal comes within 200 ms of the
    // claim. Wait for that one, so the request below reaches the receive before any renewal reports
    // it (a renewal that reports it aborts the handler while it waits for `go`, before the receive).
    const worker = await typescript.worker([...PARENTS, '--lease', '30000'], { name: 'ts-parents' });
    await waitForEffect(fx, id, 'before');
    const leaseExpiry = async (): Promise<string> =>
      (await db.one<{ e: string }>('select expires_at::text as e from ripresa.leases where task_id = $1', [id])).e;
    const claimed = await leaseExpiry();
    await expect.poll(leaseExpiry, { timeout: 15_000, interval: 25 }).not.toBe(claimed);
    expect(await db.one('select ripresa_v1.cancel($1) as status', [id])).toEqual({ status: 'cancel_requested' });
    writeFileSync(go, 'go');
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('cancelled');
    expect((await checkpoints(db, id))[1]).toMatchObject({ seq: 1, kind: 'receive', name: 'never', value: { outcome: 'cancelled' } });
    expect(await attempts(db, id)).toEqual([{ epoch: 1, outcome: 'cancelled' }]);
    expect(await fxSummary(fx, id)).toEqual({ 'before/done@1': 1 });
    await worker.waitForLine(/cancelled instead of waiting \(a cancellation was pending\)|task \S+ cancelled/, { timeoutMs: 10_000 });
  });

  test('continueAsNew starts a fresh history and keeps the mailbox: messages queued before it reach the next runs, in order', { timeout: 60_000 }, async ({ db, fx, typescript }) => {
    const id = await enqueue(db, 'waits', 'counter', { n: 0, seen: [], upto: 3 });
    for (const n of [1, 2, 3]) {
      expect(await db.one("select status from ripresa_v1.send(jsonb_build_object('task_id', $1::uuid), 'inc', $2::jsonb)", [id, String(n)])).toEqual({ status: 'queued' });
    }
    await typescript.worker(PARENTS, { name: 'ts-parents' });
    await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('succeeded');
    expect((await taskRow(db, id)).result).toEqual({ runs: 3, seen: [1, 2, 3] });
    expect(await fxSummary(fx, id)).toEqual({ 'run0/done@1': 1, 'run1/done@2': 1, 'run2/done@3': 1 });
    expect(await attempts(db, id)).toEqual([{ epoch: 1, outcome: 'succeeded' }, { epoch: 2, outcome: 'succeeded' }, { epoch: 3, outcome: 'succeeded' }]);
    // Only the last run's history is left: its step and its receive, from seq 0.
    expect((await checkpoints(db, id)).map((c) => `${c.seq} ${c.kind} ${c.name}`)).toEqual(['0 step run2', '1 receive inc']);
  });

  test('RP003 is a TaskBoundError: from a spawn beyond the children bound (no durable call may follow it) and from a send beyond the message bound', { timeout: 60_000 }, async ({ db, fx, typescript }) => {
    const id = await enqueue(db, 'waits', 'bounded', { n: 3 });
    await db.query("update ripresa.queues set max_task_children = 2, max_task_messages = 1 where name = 'waits'");
    await typescript.worker(PARENTS, { name: 'ts-parents' });
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    expect((await taskRow(db, id)).result).toBe(2);
    const effects = await fxSummary(fx, id);
    expect(effects).toEqual({ 'bound/done@1': 1, 'next/done@1': 1 });
    expect((await fx.entries(`${id}/bound`, { phase: 'done' }))[0]?.detail).toEqual({ name: 'TaskBoundError', bound: 'children' });
    expect((await fx.entries(`${id}/next`, { phase: 'done' }))[0]?.detail).toMatch(/spawn "kid" at seq 2 failed without a record \(TaskBoundError: .*at most 2 children.*\); this attempt can make no durable call after it/);
    expect((await children(db, id)).length).toBe(2);

    const target = await enqueue(db, 'waits', 'inbox', { topic: 'x' }, { delay_ms: 3_600_000 }); // never runs here
    const sent = lastJson((await typescript.run('producer.ts', ['send', target, 'x', '1', '2'])).stdout) as { results: Array<Record<string, unknown>> };
    expect(sent.results[0]).toEqual({ taskId: target, delivery: 'queued' });
    expect(sent.results[1]).toMatchObject({ name: 'TaskBoundError', bound: 'messages', message: expect.stringMatching(/at most 1 unconsumed messages/) });
  });

  test("RP003 names its bound in the error's CONSTRAINT field (max_task_children, max_task_messages), and the SDK reads the bound there, never in the message", { timeout: 60_000 }, async ({ db, fx, typescript }) => {
    const raised = (what: string): Promise<unknown> => db.query('select ripresa.check_task_bound($1, $2, 2, 2)', [what, randomUUID()])
      .then(() => null, (err: { code?: string; constraint?: string }) => ({ code: err.code, constraint: err.constraint }));
    expect(await raised('children')).toEqual({ code: 'RP003', constraint: 'max_task_children' });
    expect(await raised('messages')).toEqual({ code: 'RP003', constraint: 'max_task_messages' });

    // The same CONSTRAINT under a message that names neither bound: the SDK still tells them apart.
    await db.query(`create or replace function ripresa.check_task_bound(p_what text, p_task_id uuid, p_count bigint, p_max int)
      returns void language plpgsql as $f$
      begin
        if p_count >= p_max then
          raise exception 'task %: a bound of the engine', p_task_id using errcode = 'RP003', constraint = 'max_task_' || p_what;
        end if;
      end $f$`);
    const id = await enqueue(db, 'waits', 'bounded', { n: 3 });
    await db.query("update ripresa.queues set max_task_children = 2, max_task_messages = 1 where name = 'waits'");
    await typescript.worker(PARENTS, { name: 'ts-parents' });
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    expect((await fx.entries(`${id}/bound`, { phase: 'done' }))[0]?.detail).toEqual({ name: 'TaskBoundError', bound: 'children' });
    const target = await enqueue(db, 'waits', 'inbox', { topic: 'x' }, { delay_ms: 3_600_000 }); // never runs here
    const sent = lastJson((await typescript.run('producer.ts', ['send', target, 'x', '1', '2'])).stdout) as { results: Array<Record<string, unknown>> };
    expect(sent.results[0]).toEqual({ taskId: target, delivery: 'queued' });
    expect(sent.results[1]).toMatchObject({ name: 'TaskBoundError', bound: 'messages', message: expect.stringMatching(/a bound of the engine/) });
  });

  test('the stored types of section 6 item 17: task_bound for an RP003 the handler lets through, wait_cancelled (not retried) for a replayed recorded cancellation', { timeout: 60_000 }, async ({ db, typescript }) => {
    const bound = await enqueue(db, 'waits', 'bound_fails', {}, { max_attempts: 1 });
    const waiting = await enqueue(db, 'waits', 'inbox', { topic: 'never' });
    await db.query("update ripresa.queues set max_task_children = 2 where name = 'waits'");
    await typescript.worker(PARENTS, { name: 'ts-parents' });
    await expect.poll(() => taskState(db, bound), { timeout: 20_000 }).toBe('failed');
    expect((await taskRow(db, bound)).error).toMatchObject({ type: 'task_bound', message: expect.stringMatching(/at most 2 children/) });

    await expect.poll(() => taskState(db, waiting), { timeout: 20_000 }).toBe('waiting');
    expect(await db.one('select ripresa_v1.cancel($1) as status', [waiting])).toEqual({ status: 'cancelled' });
    expect(await db.one('select ripresa_v1.resume($1) as status', [waiting])).toEqual({ status: 'resumed' });
    await expect.poll(() => taskState(db, waiting), { timeout: 20_000 }).toBe('failed');
    expect((await taskRow(db, waiting)).error).toMatchObject({ type: 'wait_cancelled', message: expect.stringMatching(/receive "never" \(seq 1\) recorded the outcome cancelled/) });
    expect(await attempts(db, waiting)).toEqual([{ epoch: 1, outcome: 'waiting' }, { epoch: 2, outcome: 'failed' }]);
  });

  test('an attempt whose spawn failed with RP003 may still continue as new (rule 9): the next run starts afresh', { timeout: 60_000 }, async ({ db, typescript }) => {
    const id = await enqueue(db, 'waits', 'spent_continue', { n: 0 });
    await db.query("update ripresa.queues set max_task_children = 2 where name = 'waits'");
    await typescript.worker(PARENTS, { name: 'ts-parents' });
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toMatch(/^(succeeded|failed|quarantined)$/);
    expect(await taskRow(db, id)).toMatchObject({ state: 'succeeded', result: { run: 2, n: 1 } });
    expect(await attempts(db, id)).toEqual([{ epoch: 1, outcome: 'succeeded' }, { epoch: 2, outcome: 'succeeded' }]);
    expect(await checkpoints(db, id)).toEqual([]);
    expect((await children(db, id)).length).toBe(2);
  });

  test('a 1,000-child fan-out: spawned once each, waited for in one wait, its results read in pages', { timeout: 180_000 }, async ({ db, typescript }) => {
    const kids = Array.from({ length: 1000 }, (_, n) => ({ n }));
    const id = await enqueue(db, 'waits', 'fanout', { kids, summary: true });
    const parents = await typescript.worker([...PARENTS, '--page', '250'], { name: 'ts-parents', env: { RIPRESA_LOG_LEVEL: 'debug' } });
    await expect.poll(() => taskState(db, id), { timeout: 90_000 }).toBe('waiting');
    await typescript.worker(['--queues', 'kids', '--concurrency', '32'], { name: 'ts-kids' });
    await expect.poll(() => taskState(db, id), { timeout: 150_000, interval: 500 }).toBe('succeeded');
    expect((await taskRow(db, id)).result).toEqual({ count: 1000, states: { succeeded: 1000 }, sum: 999 * 1000 });
    expect(await db.one("select count(*)::int as n, count(distinct payload ->> 'n')::int as distinct_n from ripresa_test.tasks where parent_id = $1", [id])).toEqual({ n: 1000, distinct_n: 1000 });
    const pages = [...parents.output().matchAll(/loaded (\d+) results of the child wait at seq 1001 after idx (-?\d+)/g)].map((m) => [Number(m[1]), Number(m[2])]);
    expect(pages).toEqual([[250, -1], [250, 249], [250, 499], [250, 749]]);
  });

  test('a worker killed during the spawns: after the takeover every child exists exactly once', { timeout: 120_000 }, async ({ db, fx, typescript }) => {
    const kids = Array.from({ length: 100 }, (_, n) => ({ n }));
    const id = await enqueue(db, 'waits', 'fanout', { kids, summary: true });
    const first = await typescript.worker([...PARENTS, '--lease', '4000'], { name: 'ts-killed' });
    await expect.poll(async () => (await children(db, id)).length, { timeout: 30_000, interval: 20 }).toBeGreaterThanOrEqual(30);
    await first.kill();
    const atKill = (await children(db, id)).length;
    expect(atKill).toBeLessThan(100);
    await typescript.worker(PARENTS, { name: 'ts-takeover' });
    await expect.poll(() => taskState(db, id), { timeout: 40_000 }).toBe('waiting');
    await typescript.worker(KIDS, { name: 'ts-kids' });
    await expect.poll(() => taskState(db, id), { timeout: 60_000 }).toBe('succeeded');
    expect((await taskRow(db, id)).result).toEqual({ count: 100, states: { succeeded: 100 }, sum: 99 * 100 });
    expect(await db.one("select count(*)::int as n, count(distinct payload ->> 'n')::int as distinct_n from ripresa_test.tasks where parent_id = $1", [id])).toEqual({ n: 100, distinct_n: 100 });
    expect((await fxSummary(fx, id))['before/done@1']).toBe(1);
    expect((await attempts(db, id)).map((a) => a.outcome)).toEqual(['lost', 'waiting', 'succeeded']);
  });

  test("a worker killed while children finish and resolve the parent's wait: the parent resumes once, with each child recorded once", { timeout: 120_000 }, async ({ db, fx, typescript }) => {
    const kids = Array.from({ length: 20 }, (_, n) => ({ n }));
    const id = await enqueue(db, 'waits', 'fanout', { kids, summary: true });
    await typescript.worker(PARENTS, { name: 'ts-parents' });
    await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('waiting');
    const killed = await typescript.worker(['--queues', 'kids', '--concurrency', '1', '--lease', '4000'], { name: 'ts-kids-killed' });
    await expect.poll(async () => (await children(db, id)).filter((k) => k.state === 'succeeded').length, { timeout: 30_000, interval: 20 }).toBeGreaterThanOrEqual(5);
    await killed.kill();
    expect(await taskState(db, id)).toBe('waiting');
    await typescript.worker(KIDS, { name: 'ts-kids' });
    await expect.poll(() => taskState(db, id), { timeout: 60_000 }).toBe('succeeded');
    expect((await taskRow(db, id)).result).toEqual({ count: 20, states: { succeeded: 20 }, sum: 19 * 20 });
    expect(await attempts(db, id)).toEqual([{ epoch: 1, outcome: 'waiting' }, { epoch: 2, outcome: 'succeeded' }]);
    expect(await fxSummary(fx, id)).toEqual({ 'before/done@1': 1, 'after/done@2': 1 });
    expect(await db.one('select count(*)::int as n, count(distinct child_id)::int as distinct_n from ripresa_test.wait_results where task_id = $1', [id])).toEqual({ n: 20, distinct_n: 20 });
  });

  // The stall behind the killed-worker test above (its 100 children stopped after exactly 24 = 8 * 2 + 8
  // lease slots under load): handlers that finish before the lease thread confirms their slots leave the
  // claim loop waiting with no free slot, and only a slot coming back may wake it. slow-keeper.ts holds
  // the lease thread back so that every slot is pending at once, on any machine.
  test('a lease thread slow to start: slots it returns later wake the claim loop, and every ready child runs', { timeout: 60_000 }, async ({ db, typescript }) => {
    for (let n = 0; n < 40; n++) await enqueue(db, 'kids', 'kid', { n });
    await typescript.worker(KIDS, { name: 'ts-kids-slow-keeper', env: slowKeeper(1500) });
    const succeeded = async () => (await db.one<{ n: number }>("select count(*)::int as n from ripresa_test.tasks where queue = 'kids' and state = 'succeeded'")).n;
    await expect.poll(succeeded, { timeout: 15_000, interval: 250 }).toBe(40);
  });
});
