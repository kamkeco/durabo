// hello first on every connection (core contract, section 6, item 1; Astra's audit, PYA-B1). The
// test's database wraps ripresa_v1.hello: each call is logged with its backend's pid and the client it
// names, and raises RP002 while public.hello_refuse holds a row. Before the fix the Python SDK called
// hello nowhere: producers enqueued, a worker ran tasks and committed transactional steps against an
// engine that refused its protocol.

import type { TestDb } from '../../fixtures/index.ts';
import { expect, test } from '../../fixtures/index.ts';
import { uniqueApplicationName } from '../../support/sessions.ts';
import { waitUntil } from '../../support/wait.ts';
import { enqueue, taskState } from './support.ts';

// A row of public.hello_refuse refuses every connection's hello, or, with an application name, only
// that of the connections named so.
async function wrapHello(db: TestDb): Promise<void> {
  await db.query('create table public.hello_log (pid int not null, client jsonb, at timestamptz not null default clock_timestamp())');
  await db.query('create table public.hello_refuse (why text, application text)');
  await db.query('create table public.tx_ledger (task_id uuid not null, epoch bigint not null, n int not null)');
  await db.query('alter function ripresa_v1.hello(int, jsonb) rename to hello_real');
  await db.query(`create function ripresa_v1.hello(p_protocol int, p_client jsonb default '{}')
    returns table (min int, max int, source_hash text, test_install boolean) language plpgsql volatile as $$
    begin
      insert into public.hello_log (pid, client) values (pg_backend_pid(), p_client);
      if exists (select 1 from public.hello_refuse as r where r.application is null or r.application = current_setting('application_name')) then
        raise exception using errcode = 'RP002', message = 'this database speaks protocols 2 to 2';
      end if;
      return query select * from ripresa_v1.hello_real(p_protocol, p_client);
    end $$`);
}

/** The backends of an application name that have run a statement, and whether each called hello. */
function backends(db: TestDb, application: string): Promise<{ pid: number; greeted: boolean }[]> {
  return db.query<{ pid: number; greeted: boolean }>(
    `select a.pid, exists (select 1 from public.hello_log as h where h.pid = a.pid and h.at >= a.backend_start) as greeted
       from pg_stat_activity as a
      where a.datname = current_database() and a.application_name = $1 and a.query <> '' order by a.pid`,
    [application],
  );
}

test.describe('python sdk: hello', () => {
  test('every connection a worker makes calls hello first, each replacement after its backend is killed too, and a replacement the engine refuses stops the worker', { timeout: 120_000 }, async ({ db, python }) => {
    await wrapHello(db);
    const application = uniqueApplicationName('py-hello');
    const url = new URL(db.url);
    url.searchParams.set('application_name', application);
    const worker = await python.worker(['--queues', 'tx', '--lease', '10', '--concurrency', '2', '--poll', '0.1'], { env: { RIPRESA_DSN: url.toString() } });
    for (const round of [1, 2]) {
      const ids = [await enqueue(db, 'tx', 'tx_basic', {}), await enqueue(db, 'tx', 'tx_basic_sync', {})];
      for (const id of ids) await expect.poll(() => taskState(db, id), { timeout: 30_000 }).toBe('succeeded');
      const seen = await backends(db, application);
      expect(seen.length, `round ${round}: the worker's pool, transaction pools, renewal and listener connections`).toBeGreaterThanOrEqual(4);
      expect(seen.filter((b) => !b.greeted), `round ${round}: every connection called hello`).toEqual([]);
      // Replacements next round: every backend of the worker is killed.
      await db.query('select pg_terminate_backend(pid) from pg_stat_activity where datname = current_database() and application_name = $1', [application]);
    }
    const clients = await db.query<{ client: unknown }>('select distinct client from public.hello_log');
    expect(clients).toEqual([{ client: { sdk: 'ripresa-python', version: expect.any(String) } }]);

    // The engine now refuses the protocol: the replacements' hello raises RP002, and the worker stops
    // instead of claiming on.
    await db.query("insert into public.hello_refuse values ('protocol 2 only')");
    await db.query('select pg_terminate_backend(pid) from pg_stat_activity where datname = current_database() and application_name = $1', [application]);
    const id = await enqueue(db, 'tx', 'tx_basic', {});
    await worker.waitForLine(/the database refuses this SDK's protocol 1: this database speaks protocols 2 to 2 \(SQLSTATE RP002\); the worker stops/, { timeoutMs: 30_000 });
    await worker.waitForExit({ timeoutMs: 30_000 });
    expect(await taskState(db, id)).toBe('ready');
    expect((await db.query('select 1 from public.tx_ledger where task_id = $1', [id])).length).toBe(0);
  });

  test('a worker started against an engine that refuses its protocol claims nothing and stops', { timeout: 60_000 }, async ({ db, python }) => {
    await wrapHello(db);
    await db.query("insert into public.hello_refuse values ('protocol 2 only')");
    const id = await enqueue(db, 'tx', 'tx_basic', {});
    const worker = await python.spawn('worker.py', ['--queues', 'tx', '--lease', '10', '--poll', '0.1'], { name: 'worker' });
    const status = await worker.waitForExit({ timeoutMs: 30_000 });
    expect(status.code).not.toBe(0);
    expect(worker.output()).toMatch(/ProtocolMismatch: the database refuses this SDK's protocol 1/);
    expect(await taskState(db, id)).toBe('ready');
    expect((await db.query('select 1 from ripresa.workers')).length).toBe(0);
  });

  test('producers raise ProtocolMismatch before their statement, on their pools and on the caller\'s connection, in its transaction', { timeout: 60_000 }, async ({ db, python }) => {
    await wrapHello(db);
    await db.query("insert into public.hello_refuse values ('protocol 2 only')");
    const run = await python.run('producer.py', ['refused_protocol']);
    expect(run.code).toBe(0);
    expect(JSON.parse(run.stdout.trim().split('\n').at(-1) ?? '{}')).toEqual({
      async: 'ProtocolMismatch',
      sync: 'ProtocolMismatch',
      caller: 'ProtocolMismatch',
      caller_status: 'INERROR',
      info: 'ProtocolMismatch',
    });
    expect((await db.query('select 1 from ripresa.tasks')).length).toBe(0);
  });
});

// PY11-B2 (Astra's focused review of Python round 11): a refusal on any connection of the worker's
// own stops it, as the pool's does: the listener's, the renewal connection and a transaction pool's
// probe, each refused alone. At f9ba44e the listener took RP002 for a lost connection and polled on,
// the renewal connection's was retried as a failed renewal, and the probe's became the step's
// failure; the worker claimed on each time.
test.describe('python sdk: hello refused on one connection of the worker alone', () => {
  const STOPS = /the database refuses this SDK's protocol 1: this database speaks protocols 2 to 2 \(SQLSTATE RP002\); the worker stops/;

  async function refuse(db: TestDb, application: string): Promise<void> {
    await wrapHello(db);
    await db.query('insert into public.hello_refuse (why, application) values ($1, $2)', ['protocol 2 only', application]);
  }

  test('the listener\'s: the worker stops before it claims, neither reconnecting nor polling on', { timeout: 60_000 }, async ({ db, python }) => {
    const listener = uniqueApplicationName('py-hello-listener');
    await refuse(db, listener);
    const id = await enqueue(db, 'tx', 'tx_basic', {});
    const url = new URL(db.url);
    url.searchParams.set('application_name', listener);
    const worker = await python.spawn('worker.py', ['--queues', 'tx', '--lease', '10', '--poll', '0.1', '--listener-dsn', url.toString()], { name: 'worker' });
    const status = await worker.waitForExit({ timeoutMs: 30_000 });
    expect(status.code, worker.output()).not.toBe(0);
    expect(worker.output()).toMatch(new RegExp(`${STOPS.source} \\(the listener's connection\\)`));
    expect(worker.output()).toMatch(/ProtocolMismatch: the database refuses this SDK's protocol 1/);
    expect(await taskState(db, id)).toBe('ready');
  });

  test('the renewal connection\'s: the worker stops as at shutdown, its running task finishing and nothing more claimed', { timeout: 60_000 }, async ({ db, fx: _fx, python }) => {
    const renewal = uniqueApplicationName('py-hello-renewal');
    await refuse(db, renewal);
    const running = await enqueue(db, 'fencing', 'slow', { step_secs: 2, body: 'async' });
    const next = await enqueue(db, 'fencing', 'slow', { step_secs: 0.1, body: 'async' });
    const worker = await python.spawn('worker.py', ['--queues', 'fencing', '--lease', '10', '--poll', '0.1', '--renewal-name', renewal], { name: 'worker' });
    const status = await worker.waitForExit({ timeoutMs: 30_000 });
    expect(status.code, worker.output()).not.toBe(0);
    expect(worker.output()).toMatch(new RegExp(`${STOPS.source} \\(the renewal connection\\)`));
    expect(await taskState(db, running)).toBe('succeeded');
    expect(await taskState(db, next)).toBe('ready');
  });

  test('a transaction pool\'s, for the probe after a COMMIT whose answer is lost: the attempt ends recording nothing, and the worker stops', { timeout: 60_000 }, async ({ db, network, python }) => {
    const pool = uniqueApplicationName('py-hello-tx');
    await refuse(db, pool); // wrapHello made public.tx_ledger
    await db.query('create function public.tx_slow_commit() returns trigger language plpgsql as $$ begin perform pg_sleep(1.5); return null; end $$');
    await db.query('create constraint trigger tx_slow_commit after insert on public.tx_ledger deferrable initially deferred for each row execute function public.tx_slow_commit()');
    const proxy = await network.proxy();
    const worker = await python.spawn('worker.py', ['--queues', 'tx', '--lease', '10', '--concurrency', '2', '--poll', '0.1', '--transactions-name', pool], { name: 'worker' });
    const id = await enqueue(db, 'tx', 'tx_in_doubt', { url: proxy.url });
    await waitUntil(
      async () => ((await db.query("select 1 from pg_stat_activity where application_name = 'tx-in-doubt' and state = 'active' and query = 'COMMIT'")).length > 0 ? true : undefined),
      'the step\'s COMMIT in flight',
      { timeoutMs: 20_000, intervalMs: 10 },
    );
    proxy.reset();
    proxy.pass();
    const status = await worker.waitForExit({ timeoutMs: 30_000 });
    expect(status.code, worker.output()).not.toBe(0);
    expect(worker.output()).toMatch(new RegExp(`${STOPS.source} \\(a transaction pool's connection\\)`));
    expect(worker.output()).toMatch(new RegExp(`task ${id}: the COMMIT of transactional step 'debit' failed with no answer, and so did the call that asks whether it committed \\(ProtocolMismatch`));
    expect(await taskState(db, id)).toBe('running'); // abandoned: nothing recorded, the lease runs out
  });
});
