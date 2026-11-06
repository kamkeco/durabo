// Durable calls whose engine call fails or is cancelled (core contract, section 6, item 19; review 7,
// F2). With no answer, the history may hold an outcome the handler would never see: the attempt ends
// without recording anything, the error never reaches user code, and the next attempt replays what
// the history holds. Refused with an SQLSTATE, nothing was written: the handler gets the error, and
// every later durable call of that attempt fails at once, so the handler can only return or raise,
// and the retry replays the call. The handler's own cancellation of a durable call is delivered once
// the call's record write has its answer, and no durable call follows it. Before, the handler got
// the error or the cancellation and carried on, while the history might hold the step's result.
// e2e/workers/python/tasks_faults.py arms the faults (worker.py --faults), past the worker's retries.

import type { TestDb } from '../../fixtures/index.ts';
import { expect, test } from '../../fixtures/index.ts';
import { waitUntil } from '../../support/wait.ts';
import { enqueue, fxSummary, taskRow, taskState } from './support.ts';

const WORKER = ['--queues', 'faults', '--lease', '10', '--concurrency', '2', '--poll', '0.1', '--faults'];
const SPENT = "so this attempt can make no durable call after it: the handler can return or raise, and a retry of the task replays that call";

function checkpoints(db: TestDb, id: string): Promise<{ seq: number; kind: string; name: string; value: unknown }[]> {
  return db.query('select seq, kind, name, value from ripresa_v1.checkpoints($1) order by seq', [id]);
}

/** Runs the task's lease out in the database, so the next attempt needn't wait for it. */
async function expireLease(db: TestDb, id: string): Promise<void> {
  const expire = await db.session();
  await expire.query('begin');
  await expire.query('select 1 from ripresa.tasks where id = $1 for no key update', [id]);
  await expire.query("update ripresa.leases set expires_at = clock_timestamp() - interval '1 second' where task_id = $1", [id]);
  await expire.query('commit');
}

/** What each attempt of the task saw, as its handler printed it. */
function reports(stdout: string, id: string): { epoch: number; seen: Record<string, unknown> }[] {
  return stdout
    .split('\n')
    .filter((line) => line.startsWith('{"report"'))
    .map((line) => JSON.parse(line) as { report: string; epoch: number; seen: Record<string, unknown> })
    .filter((line) => line.report === id);
}

function escaped(text: string): string {
  return text.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

test.describe('python sdk: durable calls whose engine call fails', () => {
  for (const task of ['doubt', 'doubt_sync']) {
    test(`a step's record written with no answer ends the attempt without recording anything: the handler never sees the error, and the next attempt replays the stored result (${task})`, { timeout: 60_000 }, async ({ db, fx, python }) => {
      const worker = await python.worker(WORKER);
      const id = await enqueue(db, 'faults', task, { fault: { how: 'lost_reply', call: 'put_checkpoint', name: 'charge' } });
      await worker.waitForLine(new RegExp(`task ${id}: put_checkpoint for step 'charge' at seq 0 failed with no answer .*; the attempt ends without recording anything`), { timeoutMs: 20_000 });
      await expireLease(db, id);
      await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
      expect(await taskRow(db, id)).toMatchObject({ result: 'ok 42', epoch: '2' });
      expect(await checkpoints(db, id)).toEqual([
        { seq: 0, kind: 'step', name: 'charge', value: { ok: 42 } },
        { seq: 1, kind: 'step', name: 'after', value: { ok: 'ok 42' } },
      ]);
      expect(await fxSummary(fx, id)).toEqual({ 'charge/ran@1': 1 });
      expect(worker.output()).not.toMatch(/caught/);
    });
  }

  // Section 6, item 19 (a) (STATUS, "Session-ending errors by class"): an engine call's error of
  // SQLSTATE class 58 or XX is no answer whatever its severity, as for the listener's wake_* calls: a
  // PANIC almost always carries one, and a driver may give only the translated severity. The engine's
  // put_checkpoint is wrapped to raise XX000 once, at step charge of the harness's doubt task, with
  // the server's messages in English and in German (severity FEHLER): the attempt ends without
  // recording anything, the handler never sees the error, and the next attempt runs the step. Before,
  // it was a definite refusal: the handler caught InternalError_ and returned that branch.
  for (const lang of ['C', 'de_DE.UTF-8']) {
    test(`a step's record that fails with XX000 has no answer, whatever its severity says (lc_messages ${lang})`, { timeout: 60_000 }, async ({ db, fx, python }) => {
      await db.query(`do $$ begin execute format('alter database %I set lc_messages = %L', current_database(), '${lang}'); end $$`);
      const probe = await db.session(); // a new session takes the database's setting
      const severity = await probe.query('select 1/0').then(() => 'none', (err: { severity?: string }) => err.severity);
      expect(severity).toBe(lang === 'C' ? 'ERROR' : 'FEHLER');
      await db.query('create sequence public.charge_records'); // a raise rolls back writes, never nextval
      const sig = await db.one<{ args: string; result: string }>(
        "select pg_get_function_identity_arguments(p.oid) as args, pg_get_function_result(p.oid) as result from pg_proc p where p.oid = 'ripresa_v1.put_checkpoint'::regproc",
      );
      const names = sig.args.split(',').map((a) => a.trim().split(' ')[0]);
      await db.query(`alter function ripresa_v1.put_checkpoint(${sig.args}) rename to put_checkpoint_unfailed`);
      await db.query(
        `create function ripresa_v1.put_checkpoint(${sig.args}) returns ${sig.result}
         language plpgsql security definer set search_path = pg_catalog, ripresa, pg_temp as $$
         begin
           if ${names[5]} = 'charge' and nextval('public.charge_records') = 1 then
             raise exception 'the test fails this record' using errcode = 'XX000';
           end if;
           return query select * from ripresa_v1.put_checkpoint_unfailed(${names.join(', ')});
         end $$`,
      );
      const worker = await python.worker(WORKER);
      const id = await enqueue(db, 'faults', 'doubt', {});
      await worker.waitForLine(new RegExp(`task ${id}: put_checkpoint for step 'charge' at seq 0 failed with no answer .*XX000.*; the attempt ends without recording anything`), { timeoutMs: 20_000 });
      await expireLease(db, id);
      await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
      expect(await taskRow(db, id)).toMatchObject({ result: 'ok 42', epoch: '2' });
      expect(await fxSummary(fx, id)).toEqual({ 'charge/ran@1': 1, 'charge/ran@2': 1 });
      expect(worker.output()).not.toMatch(/caught/);
    });
  }

  // Review 8, N1: the worker's retry loop runs for real. Try 1 commits and loses its reply; tries 2
  // to 4 each end with a real 57014. Before, the last try's refusal made the call "wrote nothing": the
  // handler caught QueryCanceled and returned, and the task succeeded in epoch 1 on a branch its
  // history contradicts.
  test("a step's record whose first try committed without an answer, and whose later tries the server refused (57014), has no answer: the attempt ends without recording anything, and the next attempt replays the stored result", { timeout: 60_000 }, async ({ db, fx, python }) => {
    const worker = await python.worker(WORKER);
    const id = await enqueue(db, 'faults', 'doubt_return', { fault: { how: 'lost_reply_refused', call: 'put_checkpoint', name: 'charge' } });
    await worker.waitForLine(
      new RegExp(`task ${id}: put_checkpoint for step 'charge' at seq 0 failed with no answer \\(an earlier try had none: .*; the last try: QueryCanceled: .*SQLSTATE 57014.*; the attempt ends without recording anything`),
      { timeoutMs: 20_000 },
    );
    expect(worker.output()).toMatch(new RegExp(`fault: try 4 of put_checkpoint for task ${id} ends with a real 57014`));
    await expireLease(db, id);
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    expect(await taskRow(db, id)).toMatchObject({ result: 'ok 42', epoch: '2' });
    expect(await checkpoints(db, id)).toEqual([{ seq: 0, kind: 'step', name: 'charge', value: { ok: 42 } }]);
    expect(await fxSummary(fx, id)).toEqual({ 'charge/ran@1': 1 });
    expect(worker.output()).not.toMatch(/leaving no record/);
  });

  test('a page of the history that fails to load inside a durable call ends the attempt without recording anything; the next attempt replays the history', { timeout: 60_000 }, async ({ db, python }) => {
    const worker = await python.worker([...WORKER, '--page', '1']);
    const id = await enqueue(db, 'faults', 'history', { fault: { how: 'lost', call: 'checkpoints', epoch: 2 } });
    await worker.waitForLine(new RegExp(`task ${id}: checkpoints for step 'b' at seq 1 failed with no answer .*; the attempt ends without recording anything`), { timeoutMs: 20_000 });
    await expireLease(db, id);
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    expect(await taskRow(db, id)).toMatchObject({ result: { a: 1, b: 2 }, epoch: '3' });
    expect((await checkpoints(db, id)).map((c) => `${c.seq} ${c.kind} ${c.name}`)).toEqual(['0 step a', '1 step b', '2 sleep sleep']);
  });

  // Review 8, N2: a history read refused with an SQLSTATE wrote nothing, but it didn't return what
  // the history holds either: seq 1 holds b's result. Before, the handler caught QueryCanceled at b
  // and returned, and the task succeeded in epoch 2 on a branch its history contradicts.
  test('a page of the history refused with an SQLSTATE (57014) inside a durable call never reaches the handler: the attempt ends without recording anything, and the next attempt replays the stored result', { timeout: 60_000 }, async ({ db, fx, python }) => {
    const worker = await python.worker([...WORKER, '--page', '1']);
    const id = await enqueue(db, 'faults', 'history_return', { fault: { how: 'refused', call: 'checkpoints', epoch: 2 } });
    await worker.waitForLine(
      new RegExp(`task ${id}: checkpoints for step 'b' at seq 1 failed \\(QueryCanceled: .*SQLSTATE 57014.*\\), so the history, which may hold that call's outcome, can't be read; the attempt ends without recording anything`),
      { timeoutMs: 20_000 },
    );
    await expireLease(db, id);
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    expect(await taskRow(db, id)).toMatchObject({ result: 'replayed b = charged', epoch: '3' });
    expect(await checkpoints(db, id)).toEqual([
      { seq: 0, kind: 'step', name: 'a', value: { ok: 1 } },
      { seq: 1, kind: 'step', name: 'b', value: { ok: 'charged' } },
    ]);
    expect(await fxSummary(fx, id)).toEqual({ 'b/ran@1': 1 });
    expect(worker.output()).not.toMatch(/leaving no record/);
  });

  for (const task of ['refused', 'refused_sync']) {
    test(`a step's record refused with an SQLSTATE reaches the handler, and every later durable call of the attempt fails at once; the retry replays the step (${task})`, { timeout: 60_000 }, async ({ db, fx, python }) => {
      const worker = await python.worker(WORKER);
      const id = await enqueue(db, 'faults', task, { fault: { how: 'refused', call: 'put_checkpoint', name: 'charge' } });
      await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
      expect(await taskRow(db, id)).toMatchObject({ result: { charge: 42, after: 'ran' }, epoch: '2' });
      const [first] = reports(worker.output('out'), id);
      expect(first?.epoch).toBe(1);
      expect(first?.seen.charge).toBe('QueryCanceled');
      expect(first?.seen.after).toMatch(
        new RegExp(`^RipresaError: task ${id}: step 'charge' at seq 0: put_checkpoint failed \\(QueryCanceled: .*SQLSTATE 57014.*\\), leaving no record, ${escaped(SPENT)}$`),
      );
      // The second step's function never ran in the first attempt: its call failed at once.
      expect(await fxSummary(fx, id)).toEqual({ 'charge/ran@1': 1, 'charge/ran@2': 1, 'after/ran@2': 1 });
      expect(await checkpoints(db, id)).toEqual([
        { seq: 0, kind: 'step', name: 'charge', value: { ok: 42 } },
        { seq: 1, kind: 'step', name: 'after', value: { ok: 'ran' } },
      ]);
    });
  }

  // Review 8, C2, a guard: "started" is having looked the seq up in the history. Python cuts there
  // already; the contract now says so, for TypeScript.
  test("after a refusal, a call that had started runs to its end, record included, and one that took its seq before but hadn't started fails at once; the retry replays the started call's record", { timeout: 60_000 }, async ({ db, fx, python }) => {
    const worker = await python.worker(WORKER);
    const id = await enqueue(db, 'faults', 'started_sibling', { fault: { how: 'refused', call: 'put_checkpoint', name: 'charge' } });
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    const [first, second] = reports(worker.output('out'), id);
    expect(first).toMatchObject({ epoch: 1, seen: { charge: 'QueryCanceled', slow: 'slow' } });
    expect(first?.seen.pending).toMatch(
      new RegExp(`^RipresaError: task ${id}: step 'charge' at seq 2: put_checkpoint failed \\(QueryCanceled: .*SQLSTATE 57014.*\\), leaving no record, ${escaped(SPENT)}$`),
    );
    expect(second).toEqual({ report: id, epoch: 2, seen: { slow: 'slow', pending: 1 } });
    expect(await taskRow(db, id)).toMatchObject({ result: { slow: 'slow', pending: 1 }, epoch: '2' });
    // slow's function ran once: its record, written after the refusal, replays in epoch 2.
    expect(await fxSummary(fx, id)).toEqual({ 'slow/ran@1': 1, 'charge/ran@1': 1, 'charge/ran@2': 1, 'pending/ran@2': 1 });
    expect(await checkpoints(db, id)).toEqual([
      { seq: 0, kind: 'step', name: 'pending', value: { ok: 1 } },
      { seq: 1, kind: 'step', name: 'slow', value: { ok: 'slow' } },
      { seq: 2, kind: 'step', name: 'charge', value: { ok: 42 } },
    ]);
  });

  test("the handler's own timeout landing while a step's record is written is delivered once the write has its answer; no durable call follows, and the retry replays the stored result", { timeout: 60_000 }, async ({ db, fx, python }) => {
    const worker = await python.worker(WORKER);
    const id = await enqueue(db, 'faults', 'timeout_write', { fault: { how: 'slow', call: 'put_checkpoint', name: 'charge' } });
    await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('succeeded');
    expect(await taskRow(db, id)).toMatchObject({ result: { charge: 42, after: 'ran' }, epoch: '2' });
    const [first] = reports(worker.output('out'), id);
    expect(first).toMatchObject({ epoch: 1, seen: { charge: 'TimeoutError', replied: true } });
    expect(first?.seen.after).toMatch(
      new RegExp(`^RipresaError: task ${id}: step 'charge' at seq 0: the handler's own code cancelled it while its record was written, ${escaped(SPENT)}$`),
    );
    expect(await fxSummary(fx, id)).toEqual({ 'charge/ran@1': 1, 'after/ran@2': 1 });
    expect((await checkpoints(db, id)).map((c) => [c.name, c.value])).toEqual([['charge', { ok: 42 }], ['after', { ok: 'ran' }]]);
  });

  // Round 8 (decided after review 7): a handler's own cancellation of any durable call spends the
  // attempt, wherever it lands. Before, a timeout landing in a step's function or in a history read
  // reached the handler, which carried on: the first completed in epoch 1 with the step's effect half
  // done, and the second completed in epoch 2 with "TimeoutError" at a step whose result is recorded.
  test("the handler's own timeout landing in a step's function is delivered, and every later durable call of the attempt fails at once; the retry runs the step", { timeout: 60_000 }, async ({ db, fx, python }) => {
    const worker = await python.worker(WORKER);
    const id = await enqueue(db, 'faults', 'timeout_body', {});
    await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('succeeded');
    expect(await taskRow(db, id)).toMatchObject({ result: { slow: 'slow', after: 'ran' }, epoch: '2' });
    const [first] = reports(worker.output('out'), id);
    expect(first).toMatchObject({ epoch: 1, seen: { slow: 'TimeoutError' } });
    expect(first?.seen.after).toMatch(
      new RegExp(`^RipresaError: task ${id}: step 'slow' at seq 0: the handler's own code cancelled it while its function ran, ${escaped(SPENT)}$`),
    );
    expect(await fxSummary(fx, id)).toEqual({ 'slow/ran@1': 1, 'slow/ran@2': 1, 'after/ran@2': 1 });
    expect((await checkpoints(db, id)).map((c) => [c.name, c.value])).toEqual([['slow', { ok: 'slow' }], ['after', { ok: 'ran' }]]);
  });

  test("the handler's own timeout landing in a page of the history a durable call loads is delivered, and every later durable call of the attempt fails at once; the retry replays the stored result", { timeout: 60_000 }, async ({ db, fx, python }) => {
    const worker = await python.worker([...WORKER, '--page', '1']);
    const id = await enqueue(db, 'faults', 'timeout_read', { fault: { how: 'slow', call: 'checkpoints', epoch: 2 } });
    await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('succeeded');
    expect(await taskRow(db, id)).toMatchObject({ result: { b: 'charged', after: 'ran' }, epoch: '3' });
    const [second] = reports(worker.output('out'), id);
    expect(second).toMatchObject({ epoch: 2, seen: { b: 'TimeoutError' } });
    expect(second?.seen.after).toMatch(
      new RegExp(`^RipresaError: task ${id}: step 'b' at seq 1: the handler's own code cancelled it while it read the history, ${escaped(SPENT)}$`),
    );
    expect(await fxSummary(fx, id)).toEqual({ 'b/ran@1': 1, 'after/ran@3': 1 });
    expect((await checkpoints(db, id)).map((c) => [c.name, c.value])).toEqual([['a', { ok: 1 }], ['b', { ok: 'charged' }], ['after', { ok: 'ran' }]]);
  });

  // The COMMIT runs on the application's connection through the test's proxy, held in flight by a
  // deferred trigger (3 s). The proxy holds everything once the COMMIT is in flight, so the
  // cancellation psycopg sends when its task is cancelled can't reach the server: the COMMIT
  // succeeds, and its answer arrives after the handler's timeout (1.5 s). Before, the handler got
  // TimeoutError while the step had committed, and carried on.
  test("the handler's own timeout landing while a transactional step's COMMIT is in flight waits for its answer; no durable call follows, and the retry replays the committed result", { timeout: 60_000 }, async ({ db, network, python }) => {
    await db.query('create table public.tx_ledger (task_id uuid not null, epoch bigint not null, n int not null)');
    await db.query('create function public.tx_slow_commit() returns trigger language plpgsql as $$ begin perform pg_sleep(3); return null; end $$');
    await db.query('create constraint trigger tx_slow_commit after insert on public.tx_ledger deferrable initially deferred for each row execute function public.tx_slow_commit()');
    const proxy = await network.proxy();
    const worker = await python.worker(WORKER);
    const id = await enqueue(db, 'faults', 'timeout_commit', { url: proxy.url, timeout: 1.5 });
    const backend = "select state, query from pg_stat_activity where application_name = 'tx-timeout'";
    await waitUntil(
      async () => ((await db.query<{ state: string; query: string }>(backend)).some((r) => r.state === 'active' && r.query === 'COMMIT') ? true : undefined),
      "the step's COMMIT in flight",
      { timeoutMs: 20_000, intervalMs: 10 },
    );
    proxy.blackhole();
    await waitUntil(
      async () => ((await db.query<{ state: string; query: string }>(backend)).some((r) => r.state === 'idle' && r.query === 'COMMIT') ? true : undefined),
      'the COMMIT done on the server',
      { timeoutMs: 20_000, intervalMs: 20 },
    );
    proxy.pass();
    await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('succeeded');
    expect(await taskRow(db, id)).toMatchObject({ result: { debit: { debited: 1 }, after: 'ran' }, epoch: '2' });
    expect(await db.query('select epoch, n from public.tx_ledger where task_id = $1', [id])).toEqual([{ epoch: '1', n: 1 }]);
    const [first] = reports(worker.output('out'), id);
    expect(first).toMatchObject({ epoch: 1, seen: { debit: 'TimeoutError' } });
    expect(first?.seen.after).toMatch(
      new RegExp(`^RipresaError: task ${id}: transaction 'debit' at seq 0: the handler's own code cancelled it while its record was written, ${escaped(SPENT)}$`),
    );
    expect((await checkpoints(db, id)).map((c) => [c.kind, c.name, c.value])).toEqual([
      ['transaction', 'debit', { ok: { debited: 1 } }],
      ['step', 'after', { ok: 'ran' }],
    ]);
  });
});
