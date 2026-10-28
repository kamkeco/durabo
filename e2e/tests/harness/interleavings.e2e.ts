// The sessions fixture: forcing sessions through a chosen order, holding one at a lock or a gate,
// and asserting what it waits on.

import { join } from 'node:path';

import { expect, test } from '../../fixtures/index.ts';
import { SCRIPTS_DIR } from '../../support/paths.ts';
import { rejection } from '../../support/wait.ts';

const PG_QUERY = join(SCRIPTS_DIR, 'pg-query.ts');
const byNumber = (a: number, b: number): number => a - b;

test('a row lock holds a session at a chosen point until the holder commits', async ({ db, sessions }) => {
  await db.query('create table counter (id int primary key, v int not null)');
  await db.query('insert into counter values (1, 0)');

  const holder = await sessions.holding('holder', 'select v from counter where id = 1 for update');
  const writer = await sessions.open('writer');
  const update = writer.start<{ v: number }>('update counter set v = v + 1 where id = 1 returning v');

  const state = await writer.expectBlocked({ by: holder, on: 'transactionid' });
  expect(state.blockedBy).toEqual([holder.pid]);
  expect(state.query).toContain('update counter');
  expect(update.settled).toBe(false);

  await holder.query('update counter set v = v + 10 where id = 1');
  await holder.commit();
  expect(await update).toEqual([{ v: 11 }]);
  expect(await writer.isBlocked()).toBe(false);
});

test('an uncommitted insert of the same key stalls a second insert until it rolls back', async ({ db, sessions }) => {
  await db.query('create table checkpoints (task int, seq int, value text, primary key (task, seq))');

  const staller = await sessions.holding('staller', "insert into checkpoints values (1, 0, 'staller')");
  const stale = await sessions.open('stale');
  const write = stale.start<{ value: string }>(
    "insert into checkpoints values (1, 0, 'stale') on conflict do nothing returning value",
  );
  await stale.expectBlocked({ by: staller, on: 'transactionid' });

  await staller.rollback();
  expect(await write).toEqual([{ value: 'stale' }]);
  expect(await db.query('select value from checkpoints')).toEqual([{ value: 'stale' }]);
});

test('a gate holds every participant, then lets them all through at once', async ({ db, sessions }) => {
  await db.query('create table passed (label text, at timestamptz not null default clock_timestamp())');
  const gate = await sessions.gate('start');
  const runners = await Promise.all(['a', 'b', 'c'].map((label) => sessions.open(label)));
  const runs = runners.map(async (runner) => {
    await runner.begin();
    await runner.query(gate.sql);
    await runner.query('insert into passed (label) values ($1)', [runner.label]);
    await runner.commit();
  });

  const waiting = await gate.waitForWaiters(3);
  expect(waiting).toEqual(runners.map((r) => r.pid).sort(byNumber));
  for (const runner of runners) await runner.expectBlocked({ on: 'advisory' });
  expect(await db.query('select label from passed')).toEqual([]);

  const { now: openedAt } = await db.one<{ now: Date }>('select clock_timestamp() as now');
  await gate.open();
  await Promise.all(runs);
  const passed = await db.query<{ label: string; at: Date }>('select label, at from passed order by label');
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

test('forced orders replay a lost update, and a row lock prevents it', async ({ db, sessions }) => {
  await db.query('create table account (id int primary key, balance int not null)');
  await db.query('insert into account values (1, 100)');
  const a = await sessions.open('a');
  const b = await sessions.open('b');
  const balance = async (): Promise<number> => (await db.one<{ balance: number }>('select balance from account')).balance;

  // Both read, then both write what they read plus their amount: b overwrites a's deposit.
  await a.begin();
  await b.begin();
  const readByA = (await a.one<{ balance: number }>('select balance from account where id = 1')).balance;
  const readByB = (await b.one<{ balance: number }>('select balance from account where id = 1')).balance;
  await a.query('update account set balance = $1 where id = 1', [readByA + 10]);
  await a.commit();
  await b.query('update account set balance = $1 where id = 1', [readByB + 20]);
  await b.commit();
  expect(await balance()).toBe(120);

  // The same order with FOR UPDATE: b's read waits for a's commit, and sees its deposit.
  await a.begin();
  await b.begin();
  const lockedByA = (await a.one<{ balance: number }>('select balance from account where id = 1 for update')).balance;
  const readLater = b.start<{ balance: number }>('select balance from account where id = 1 for update');
  await b.expectBlocked({ by: a });
  await a.query('update account set balance = $1 where id = 1', [lockedByA + 10]);
  await a.commit();
  const [row] = await readLater;
  expect(row?.balance).toBe(130);
  await b.query('update account set balance = $1 where id = 1', [(row?.balance ?? 0) + 20]);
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
