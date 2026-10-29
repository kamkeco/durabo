// The sessions fixture: forcing sessions through a chosen order, holding one at a lock or a gate,
// and asserting what it waits on.

import { join } from 'node:path';

import pg from 'pg';

import { ADMIN_URL } from '../../fixtures/db.ts';
import { expect, test, type TestDb } from '../../fixtures/index.ts';
import { backendPidOf, closeConnection, signalBackend } from '../../support/backends.ts';
import { SCRIPTS_DIR } from '../../support/paths.ts';
import { backendsNamed, expectBlocked, Sessions, uniqueApplicationName, waitForBackend } from '../../support/sessions.ts';
import { rejection, waitUntil, within } from '../../support/wait.ts';

const PG_QUERY = join(SCRIPTS_DIR, 'pg-query.ts');
const byNumber = (a: number, b: number): number => a - b;

test('a row lock holds a session at a chosen point until the holder commits', async ({ db, sessions }) => {
  await db.query('create table public.counter (id int primary key, v int not null)');
  await db.query('insert into public.counter values (1, 0)');

  const holder = await sessions.holding('holder', 'select v from public.counter where id = 1 for update');
  const writer = await sessions.open('writer');
  const update = writer.start<{ v: number }>('update public.counter set v = v + 1 where id = 1 returning v');

  const state = await writer.expectBlocked({ by: holder, on: 'transactionid' });
  expect(state.blockedBy).toEqual([holder.pid]);
  expect(state.query).toContain('update public.counter');
  expect(update.settled).toBe(false);

  await holder.query('update public.counter set v = v + 10 where id = 1');
  await holder.commit();
  expect(await update).toEqual([{ v: 11 }]);
  expect(await writer.isBlocked()).toBe(false);
});

test('an uncommitted insert of the same key stalls a second insert until it rolls back', async ({ db, sessions }) => {
  await db.query('create table public.checkpoints (task int, seq int, value text, primary key (task, seq))');

  const staller = await sessions.holding('staller', "insert into public.checkpoints values (1, 0, 'staller')");
  const stale = await sessions.open('stale');
  const write = stale.start<{ value: string }>(
    "insert into public.checkpoints values (1, 0, 'stale') on conflict do nothing returning value",
  );
  await stale.expectBlocked({ by: staller, on: 'transactionid' });

  await staller.rollback();
  expect(await write).toEqual([{ value: 'stale' }]);
  expect(await db.query('select value from public.checkpoints')).toEqual([{ value: 'stale' }]);
});

test('a gate holds every participant, then lets them all through at once', async ({ db, sessions }) => {
  await db.query('create table public.passed (label text, at timestamptz not null default clock_timestamp())');
  const gate = await sessions.gate('start');
  const runners = await Promise.all(['a', 'b', 'c'].map((label) => sessions.open(label)));
  const runs = runners.map(async (runner) => {
    await runner.begin();
    await runner.query(gate.sql);
    await runner.query('insert into public.passed (label) values ($1)', [runner.label]);
    await runner.commit();
  });

  const waiting = await gate.waitForWaiters(3);
  expect(waiting).toEqual(runners.map((r) => r.pid).sort(byNumber));
  for (const runner of runners) await runner.expectBlocked({ on: 'advisory' });
  expect(await db.query('select label from public.passed')).toEqual([]);

  const { now: openedAt } = await db.one<{ now: Date }>('select clock_timestamp() as now');
  await gate.open();
  await Promise.all(runs);
  const passed = await db.query<{ label: string; at: Date }>('select label, at from public.passed order by label');
  expect(passed.map((row) => row.label)).toEqual(['a', 'b', 'c']);
  for (const row of passed) expect(row.at.getTime()).toBeGreaterThanOrEqual(openedAt.getTime());
  expect(await gate.waiters()).toEqual([]);

  // Closed again, it holds the next arrival.
  await gate.close();
  const late = await sessions.open('late');
  const lateRun = late.start(gate.sql);
  await late.expectBlocked({ on: 'advisory' });
  await gate.open();
  await lateRun;
});

test('a process waits at a gate until the test opens it', async ({ db, sessions, procs }) => {
  const gate = await sessions.gate('process');
  const participant = await procs.node('participant', PG_QUERY, [`${gate.sql}; select 'passed' as status`], {
    env: { DATABASE_URL: db.url },
  });
  await gate.waitForWaiters(1);
  expect(participant.running).toBe(true);
  expect(participant.output()).toBe('');

  await gate.open();
  expect(await participant.waitForExit()).toEqual({ code: 0, signal: null });
  expect(JSON.parse(participant.output('out'))).toEqual([{ status: 'passed' }]);
});

test('gates made at once get their own keys, and opening or closing one twice is harmless', async ({ sessions }) => {
  // Each gate reserves its id before it awaits anything, so none waits for another's key.
  const [a, b, c] = await within(Promise.all([sessions.gate('a'), sessions.gate('b'), sessions.gate()]), 5_000, 'three gates made at once');
  expect(new Set([a.id, b.id, c.id]).size).toBe(3);
  expect(c.label).toBe(`gate${c.id}`);
  expect([a.isOpen, b.isOpen, c.isOpen]).toEqual([false, false, false]);

  // Two opens at once open it once; two closes at once take its lock once, so one open lets the
  // next participant through.
  await within(Promise.all([a.open(), a.open()]), 5_000, 'opening a gate twice at once');
  expect(a.isOpen).toBe(true);
  await within(Promise.all([a.close(), a.close()]), 5_000, 'closing a gate twice at once');
  expect(a.isOpen).toBe(false);
  const late = await sessions.open('late');
  const passing = late.start(a.sql);
  await late.expectBlocked({ on: 'advisory' });
  await a.open();
  await within(passing, 5_000, 'the late participant passing the reopened gate');

  // A participant still inside a transaction past the gate: close() gives up at its deadline,
  // names it, and leaves the gate open.
  const inside = await sessions.open('inside');
  await inside.begin();
  await inside.query(a.sql);
  expect(await a.inside()).toEqual([inside.pid]);
  const started = Date.now();
  const error = await rejection(within(a.close({ timeoutMs: 300 }), 5_000, 'closing a gate a participant is past'));
  expect(Date.now() - started).toBeLessThan(3_000);
  expect(error.message).toContain(`gate a did not close within 300 ms: participants still inside a transaction past it: pid ${inside.pid}`);
  expect(a.isOpen).toBe(true);
  await inside.commit();
  await within(a.close(), 5_000, 'closing the gate once the participant is through');
  expect(a.isOpen).toBe(false);
});

test("a worker process's backend can be asserted blocked, and a db.session() client adopted", async ({ db, sessions, procs }) => {
  await db.query('create table public.jobs (id int primary key, state text not null)');
  await db.query("insert into public.jobs values (1, 'ready')");
  const holder = await sessions.adopt(await db.session(), 'holder');
  await holder.begin();
  await holder.query('select * from public.jobs where id = 1 for update');

  // Another worktree running this scenario on the shared server: a backend of another database,
  // under the same name, connected first. Only this database's backend is the claimer's.
  const name = uniqueApplicationName('claimer');
  const decoy = new pg.Client({ connectionString: ADMIN_URL, application_name: name });
  decoy.on('error', () => {});
  await decoy.connect();
  try {
    const url = new URL(db.url);
    url.searchParams.set('application_name', name);
    const claimer = await procs.node('claimer', PG_QUERY, ["update public.jobs set state = 'running' where id = 1 returning state"], {
      env: { DATABASE_URL: url.toString() },
    });
    const pid = await waitForBackend(db, name);
    expect(pid === backendPidOf(decoy)).toBe(false);
    await expectBlocked(db, pid, { by: holder, on: 'transactionid' });

    await holder.commit();
    expect(await claimer.waitForExit()).toEqual({ code: 0, signal: null });
    expect(JSON.parse(claimer.output('out'))).toEqual([{ state: 'running' }]);
  } finally {
    await decoy.end().catch(() => {});
  }
});

test('forced orders replay a lost update, and a row lock prevents it', async ({ db, sessions }) => {
  await db.query('create table public.account (id int primary key, balance int not null)');
  await db.query('insert into public.account values (1, 100)');
  const a = await sessions.open('a');
  const b = await sessions.open('b');
  const balance = async (): Promise<number> => (await db.one<{ balance: number }>('select balance from public.account')).balance;

  // Both read, then both write what they read plus their amount: b overwrites a's deposit.
  await a.begin();
  await b.begin();
  const readByA = (await a.one<{ balance: number }>('select balance from public.account where id = 1')).balance;
  const readByB = (await b.one<{ balance: number }>('select balance from public.account where id = 1')).balance;
  await a.query('update public.account set balance = $1 where id = 1', [readByA + 10]);
  await a.commit();
  await b.query('update public.account set balance = $1 where id = 1', [readByB + 20]);
  await b.commit();
  expect(await balance()).toBe(120);

  // The same order with FOR UPDATE: b's read waits for a's commit, and sees its deposit.
  await a.begin();
  await b.begin();
  const lockedByA = (await a.one<{ balance: number }>('select balance from public.account where id = 1 for update')).balance;
  const readLater = b.start<{ balance: number }>('select balance from public.account where id = 1 for update');
  await b.expectBlocked({ by: a });
  await a.query('update public.account set balance = $1 where id = 1', [lockedByA + 10]);
  await a.commit();
  const [row] = await readLater;
  expect(row?.balance).toBe(130);
  await b.query('update public.account set balance = $1 where id = 1', [(row?.balance ?? 0) + 20]);
  await b.commit();
  expect(await balance()).toBe(150);
});

test('expectBlocked fails with the session\'s real state when it is not blocked', async ({ sessions }) => {
  const idle = await sessions.open('idle');
  await idle.query('select 1');
  const error = await rejection(idle.expectBlocked({ timeoutMs: 200 }));
  expect(error.message).toContain(`idle (pid ${idle.pid}) is not blocked on a lock: idle, waiting on Client/ClientRead`);
  expect(error.message).toContain('last statement: select 1');
});

test('a failed statement names its session', async ({ sessions }) => {
  const a = await sessions.open('alpha');
  const error = await rejection(a.query('select * from no_such_table'));
  expect(error.message).toContain('alpha: relation "no_such_table" does not exist');
});

test('a gate made by a second Sessions never takes the key of an open gate', async ({ db, sessions }) => {
  const a = await sessions.gate('a');
  await a.open();
  const b = await new Sessions(db).gate('b');
  expect(b.key).not.toEqual(a.key);
  // Gate a is open, and no closed gate shares its key: its participants pass.
  const participant = await sessions.open('participant');
  await within(participant.query(a.sql), 5_000, 'passing open gate a');
});

test('a gate whose holder goes silent gives up on time, and isOpen stays true to the server', async ({ db, network, sessions }) => {
  // The gate's holder connects through a proxy; everything else connects directly.
  const proxy = await network.proxy({ name: 'holder', url: db.directUrl });
  const opened: pg.Client[] = [];
  const proxied: TestDb = {
    ...db,
    async session() {
      const client = new pg.Client({ connectionString: proxy.url, connectionTimeoutMillis: 5_000 });
      client.on('error', () => {});
      opened.push(client);
      await client.connect();
      return client;
    },
  };
  try {
    const gate = await new Sessions(proxied).gate('silent');
    await gate.open();
    proxy.blackhole();
    const started = Date.now();
    const error = await rejection(within(gate.close({ timeoutMs: 20 }), 10_000, 'closing a gate whose holder is silent'));
    expect(Date.now() - started).toBeLessThan(2_000);
    expect(error.message).toContain('gate silent: no answer from its holder');
    // The partition heals: whatever the old holder sent arrives now, and must change nothing.
    proxy.pass();
    await gate.open();
    expect(gate.isOpen).toBe(true);
    const participant = await sessions.open('participant');
    await within(participant.query(gate.sql), 5_000, 'passing the gate isOpen calls open');
    // And it still works.
    await gate.close({ timeoutMs: 5_000 });
    const passing = participant.start(gate.sql);
    await gate.waitForWaiters(1);
    expect(passing.settled).toBe(false);
    await gate.open();
    await within(passing, 5_000, 'passing the gate opened again');
  } finally {
    proxy.pass();
    await Promise.all(opened.map((client) => closeConnection(client)));
  }
});

test('a gate whose holder dies is open, and its next call says so, even one with nothing to change', async ({ db, sessions }) => {
  const gate = await sessions.gate('dying');
  const [pid] = await backendsNamed(db, 'gate:dying');
  expect(await signalBackend(db.directUrl, pid as number, 'terminate')).toBe(true);
  await waitUntil(async (signal) => ((await backendsNamed(db, 'gate:dying', signal)).length === 0 ? true : undefined), 'the holder should end');
  // Its locks went with it: participants pass the gate that was never opened.
  const participant = await sessions.open('participant');
  await within(participant.query(gate.sql), 5_000, 'passing the gate whose holder died');
  expect(gate.isOpen).toBe(true);
  // Closing it "again" must not look like success.
  const error = await rejection(gate.close({ timeoutMs: 5_000 }));
  expect(error.message).toContain(`gate dying lost its holder (pid ${pid}): `);
  expect(error.message).toContain('so the gate has been open since');
  expect(gate.isOpen).toBe(true);
  // It gets a new holder, and works again.
  await gate.close({ timeoutMs: 5_000 });
  expect(gate.isOpen).toBe(false);
  const passing = participant.start(gate.sql);
  await gate.waitForWaiters(1);
  expect(passing.settled).toBe(false);
  await gate.open();
  await within(passing, 5_000, 'passing the gate opened again');
  // And a holder that dies while the gate is open fails the next open(), which has nothing to do.
  const [next] = await backendsNamed(db, 'gate:dying');
  expect(await signalBackend(db.directUrl, next as number, 'terminate')).toBe(true);
  await waitUntil(async (signal) => ((await backendsNamed(db, 'gate:dying', signal)).includes(next as number) ? undefined : true), 'the new holder should end');
  expect((await rejection(gate.open())).message).toContain(`gate dying lost its holder (pid ${next}): `);
  await gate.open();
  expect(gate.isOpen).toBe(true);
});

test('a closed gate whose holder died unnoticed, behind a blackhole, fails a close() with nothing to change', async ({ db, network, sessions }) => {
  const proxy = await network.proxy({ name: 'holder', url: db.directUrl });
  const opened: pg.Client[] = [];
  const proxied: TestDb = {
    ...db,
    async session() {
      const client = new pg.Client({ connectionString: proxy.url, connectionTimeoutMillis: 5_000 });
      client.on('error', () => {});
      opened.push(client);
      await client.connect();
      return client;
    },
  };
  try {
    const gate = await new Sessions(proxied).gate('unnoticed');
    const [pid] = await backendsNamed(db, 'gate:unnoticed');
    // Its backend ends, and the proxy keeps that from its client.
    proxy.blackhole();
    expect(await signalBackend(db.directUrl, pid as number, 'terminate')).toBe(true);
    const participant = await sessions.open('participant');
    await within(participant.query(gate.sql), 5_000, 'passing the gate whose holder died');
    const error = await rejection(within(gate.close({ timeoutMs: 20 }), 10_000, 'closing a closed gate whose holder died unnoticed'));
    expect(error.message).toContain('gate unnoticed: no answer from its holder');
    proxy.pass();
    await gate.close({ timeoutMs: 5_000 });
    expect(gate.isOpen).toBe(false);
    const passing = participant.start(gate.sql);
    await gate.waitForWaiters(1);
    expect(passing.settled).toBe(false);
    await gate.open();
    await within(passing, 5_000, 'passing the gate opened again');
  } finally {
    proxy.pass();
    await Promise.all(opened.map((client) => closeConnection(client)));
  }
});

test('a gate call gives up at its deadline even while it waits for an earlier one', async ({ sessions }) => {
  const gate = await sessions.gate('busy');
  await gate.open();
  // A participant inside a transaction past the gate: close() waits for it.
  const inside = await sessions.open('inside');
  await inside.begin();
  await inside.query(gate.sql);
  const slow = rejection(gate.close({ timeoutMs: 1_200 }));
  const started = Date.now();
  const quick = await rejection(gate.close({ timeoutMs: 20 }));
  expect(Date.now() - started).toBeLessThan(600);
  expect(quick.message).toBe('closing gate busy did not get its turn within 20 ms: an earlier open() or close() was still running');
  expect((await slow).message).toBe(`gate busy did not close within 1200 ms: participants still inside a transaction past it: pid ${inside.pid}`);
  expect(gate.isOpen).toBe(true);
  await inside.rollback();
  await gate.close({ timeoutMs: 5_000 });
  expect(gate.isOpen).toBe(false);
});

test('a close() that runs out of time names who is inside at its deadline, even with every pool connection busy', async ({ db, sessions }) => {
  const gate = await sessions.gate('crowded');
  await gate.open();
  const inside = await sessions.open('inside');
  await inside.begin();
  await inside.query(gate.sql);
  // Every pool connection waits on a lock that a session holds.
  const blocker = await sessions.holding('blocker', 'select pg_advisory_xact_lock(4242)');
  const hogs = Array.from({ length: 8 }, () => db.query('select pg_advisory_xact_lock(4242) /* hog */'));
  const watcher = await sessions.open('watcher');
  await waitUntil(async () => {
    const row = await watcher.one<{ n: number }>(
      `select count(*)::int as n from pg_stat_activity
        where datname = current_database() and wait_event_type = 'Lock' and query like '%/* hog */%' and pid <> pg_backend_pid()`,
    );
    return row.n === 8 ? true : undefined;
  }, 'all eight pool connections should wait on the lock');
  const error = await within(rejection(gate.close({ timeoutMs: 20 })), 5_000, 'closing the gate with every pool connection busy');
  expect(error.message).toBe(`gate crowded did not close within 20 ms: participants still inside a transaction past it: pid ${inside.pid}`);
  expect(gate.isOpen).toBe(true);
  await blocker.rollback();
  await Promise.all(hogs);
  await inside.rollback();
  await gate.close({ timeoutMs: 5_000 });
});

test('making a gate gives up at its deadline though its holder goes silent at the last step, and cuts that holder off', async ({ db, network }) => {
  const proxy = await network.proxy({ name: 'holder', url: db.directUrl });
  const opened: pg.Client[] = [];
  const proxied: TestDb = {
    ...db,
    async session() {
      const client = new pg.Client({ connectionString: proxy.url, connectionTimeoutMillis: 5_000 });
      client.on('error', () => {});
      opened.push(client);
      await client.connect();
      // The partition starts just before the holder is named: the last step of making a gate.
      const query = client.query.bind(client) as (...args: unknown[]) => unknown;
      (client as unknown as { query: (...args: unknown[]) => unknown }).query = (...args: unknown[]) => {
        if (typeof args[0] === 'string' && args[0].includes("set_config('application_name'")) proxy.blackhole();
        return query(...args);
      };
      return client;
    },
  };
  try {
    const error = await within(rejection(new Sessions(proxied).gate('mute', { timeoutMs: 200 })), 5_000, 'making a gate whose holder goes silent');
    expect(error.message).toBe('making gate mute did not finish within 200 ms (naming its holder)');
    // The holder took the gate's locks before it went silent: they don't outlive the call.
    await waitUntil(async (signal) => {
      const rows = await db.query<{ n: number }>(
        `select count(*)::int as n from pg_locks
          where locktype = 'advisory' and classid in (15015, 15017) and objsubid = 2
            and database = (select oid from pg_database where datname = current_database())`,
        [],
        { signal },
      );
      return rows[0]?.n === 0 ? true : undefined;
    }, 'the abandoned holder should give its locks up');
  } finally {
    proxy.pass();
    await Promise.all(opened.map((client) => closeConnection(client)));
  }
});
