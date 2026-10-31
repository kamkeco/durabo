// Wake arming, the worker's side (docs/design/wake-arming.md, sections 2, 6 and 7; 620_wake.sql),
// driven through real sessions one step at a time, as the reviews' probes did: wake_arm takes the
// arm or the cover and tests what the worker can claim, wake_check tests again, wake_release gives
// the keys up and hands over. The SDK's filters (its own PID, a handover while it holds the arm)
// are applied by the test's listener (wake.ts), as an SDK applies them.

import pg from 'pg';

import { expect, test } from '../../fixtures/index.ts';
import { waitUntil } from '../../support/wait.ts';
import { quoteIdent, sqlError, withRoles } from '../security/helpers.ts';
import { Engine } from '../engine/helpers.ts';
import { wakeChannels } from './helpers.ts';
import { failing, JOB, WakeListener } from './wake.ts';

const Q = [{ queue: 'q', capabilities: JOB }];

/** The wake channel of queue q, and an engine session that produces and claims (the worker's pool). */
async function setup(db: Parameters<typeof WakeListener.open>[0]) {
  const e = await Engine.open(db);
  const ch = (await wakeChannels(db, ['q'])).get('q') ?? '';
  return { e, ch };
}

for (const end of ['rollback', 'commit'] as const) {
  test(`a ready row an open transaction locks keeps the armed worker backing off; after the ${end} it ${end === 'rollback' ? 'claims the row' : 'sleeps'}`, async ({ db }) => {
    const { e, ch } = await setup(db);
    const w = await WakeListener.open(db, Q, [ch]);
    // The review's schedule. W listens, claims nothing, arms, tests and sleeps.
    expect(await e.claim('q')).toEqual([]);
    expect(await w.arm([ch])).toEqual([{ channel: ch, key: 'arm', state: 'armed' }]);
    // P commits and notifies W.
    const id = await e.enqueue('q', 'job', {});
    await w.settle(e.client);
    expect(w.take(ch)).toEqual({ work: true, handover: false });
    // W wakes and unlocks first: nobody is covered, so no handover.
    expect(await w.release([ch])).toEqual([]);
    // L locks the row: a cancellation, open.
    const l = await Engine.open(db);
    await l.query('begin');
    expect(await l.cancel(id)).toBe('cancelled');
    // W claims nothing (the claim skips the locked row) and arms again. The SKIP LOCKED test finds
    // nothing, the plain read finds the row: back off, keeping the arm, instead of sleeping.
    expect(await e.claim('q')).toEqual([]);
    expect(await w.arm([ch])).toEqual([{ channel: ch, key: 'arm', state: 'locked' }]);
    expect(await w.check([ch])).toEqual([{ channel: ch, state: 'locked' }]);
    await l.query(end);
    // Nobody is notified by L's end...
    await w.settle(e.client);
    expect(w.heard).toEqual([{ channel: ch, payload: '', pid: await e.pid() }]);
    // ... and the back-off's check tells what's left: the row, ready again, or nothing.
    if (end === 'rollback') {
      expect(await w.check([ch])).toEqual([{ channel: ch, state: 'work' }]);
      expect((await e.claim('q')).map((t) => t.task_id)).toEqual([id]);
    } else {
      expect(await w.check([ch])).toEqual([{ channel: ch, state: 'empty' }]);
      expect((await e.task(id)).state).toBe('cancelled');
    }
    expect(await w.locks(db)).toEqual([`${1000 + Number(ch.slice(13))}:ExclusiveLock`]);
  });
}

test("a sentinel's handover reaches its covered worker, and its own copy, which the PID filter drops", async ({ db }) => {
  const { e, ch } = await setup(db);
  const a = await WakeListener.open(db, Q, [ch]);
  const b = await WakeListener.open(db, Q, [ch]);
  expect(await a.arm([ch])).toEqual([{ channel: ch, key: 'arm', state: 'armed' }]);
  expect(await b.arm([ch])).toEqual([{ channel: ch, key: 'cover', state: 'covered' }]);
  const id = await e.enqueue('q', 'job', {});
  const producer = await e.pid();
  await a.settle(e.client);
  await b.settle(e.client);
  // A producer's notification reaches both.
  expect(a.heard).toEqual([{ channel: ch, payload: '', pid: producer }]);
  expect(b.heard).toEqual([{ channel: ch, payload: '', pid: producer }]);

  // The sentinel wakes, unlocks first and hands over: B holds the cover.
  expect(a.take(ch)).toEqual({ work: true, handover: false });
  expect(await a.release([ch])).toEqual([ch]);
  await a.settle(e.client);
  await b.settle(e.client);
  // PostgreSQL delivers the handover to its sender too, with the sender's PID: A drops it.
  expect(a.heard.at(-1)).toEqual({ channel: ch, payload: 'handover', pid: a.pid });
  expect(b.heard.at(-1)).toEqual({ channel: ch, payload: 'handover', pid: a.pid });
  expect(a.take(ch)).toEqual({ work: false, handover: false });
  expect(b.take(ch)).toEqual({ work: true, handover: true });
  // B unlocks its cover and claims; nothing is left for A, which arms and sleeps.
  expect(await b.release([ch])).toEqual([]);
  expect((await e.claim('q')).map((t) => t.task_id)).toEqual([id]);
  expect(await a.arm([ch])).toEqual([{ channel: ch, key: 'arm', state: 'armed' }]);
  expect(await b.locks(db)).toEqual([]);
});

test('claim first (section 7, step 5): a woken sentinel claims holding the arm, so an enqueue meanwhile still notifies; its release after the claim hands over', async ({ db }) => {
  const { e, ch } = await setup(db);
  const arm = `${1000 + Number(ch.replace('ripresa_wake_', ''))}:ExclusiveLock`;
  const a = await WakeListener.open(db, Q, [ch]);
  expect(await a.arm([ch])).toEqual([{ channel: ch, key: 'arm', state: 'armed' }]);
  const first = await e.enqueue('q', 'job', {});
  await a.settle(e.client);
  expect(a.take(ch)).toEqual({ work: true, handover: false });
  // A claims on its pool before it releases: it gets the task with the arm still its own.
  const pool = await Engine.open(db);
  expect((await pool.claim('q')).map((t) => t.task_id)).toEqual([first]);
  expect(await a.locks(db)).toEqual([arm]);
  // B arms meanwhile and covers. A producer that commits before A's release finds the arm held and
  // notifies, so B hears it.
  const b = await WakeListener.open(db, Q, [ch]);
  expect(await b.arm([ch])).toEqual([{ channel: ch, key: 'cover', state: 'covered' }]);
  const second = await e.enqueue('q', 'job', {});
  await b.settle(e.client);
  expect(b.take(ch)).toEqual({ work: true, handover: false });
  // Then A releases, before its handler: the handover reaches B, still covered.
  expect(await a.release([ch])).toEqual([ch]);
  await b.settle(e.client);
  expect(b.heard.at(-1)).toEqual({ channel: ch, payload: 'handover', pid: a.pid });
  expect(b.take(ch)).toEqual({ work: false, handover: true });
  // B gives up its cover and claims the second task; nobody holds a key.
  expect(await b.release([ch])).toEqual([]);
  expect((await e.claim('q')).map((t) => t.task_id)).toEqual([second]);
  expect(await a.locks(db)).toEqual([]);
  expect(await b.locks(db)).toEqual([]);
});

test("a covered worker acts on a handover, and a worker that took the arm meanwhile drops it", async ({ db }) => {
  const { e, ch } = await setup(db);
  const a = await WakeListener.open(db, Q, [ch]);
  const b = await WakeListener.open(db, Q, [ch]);
  const c = await WakeListener.open(db, Q, [ch]);
  expect(await a.arm([ch])).toEqual([{ channel: ch, key: 'arm', state: 'armed' }]);
  expect(await c.arm([ch])).toEqual([{ channel: ch, key: 'cover', state: 'covered' }]);
  // A gives the arm up (its process stops, say), and hands over to C. B, listening with no key,
  // arms at once: whether the handover reaches it before or after, it ends up dropped, since B
  // holds the arm, which is all a handover asks for.
  expect(await a.release([ch])).toEqual([ch]);
  expect(await b.arm([ch])).toEqual([{ channel: ch, key: 'arm', state: 'armed' }]);
  for (const w of [a, b, c]) await w.settle(e.client);
  expect(b.heard).toEqual([{ channel: ch, payload: 'handover', pid: a.pid }]);
  expect(b.take(ch)).toEqual({ work: false, handover: false });
  expect(c.take(ch)).toEqual({ work: false, handover: true });
  // C drops its cover, claims nothing, and is covered again, by B.
  expect(await c.release([ch])).toEqual([]);
  expect(await e.claim('q')).toEqual([]);
  expect(await c.arm([ch])).toEqual([{ channel: ch, key: 'cover', state: 'covered' }]);
  // Producers now notify B (and C, which wakes as on any notification); B's handover reaches C.
  await e.enqueue('q', 'job', {});
  for (const w of [b, c]) await w.settle(e.client);
  expect(b.take(ch)).toEqual({ work: true, handover: false });
  expect(await b.release([ch])).toEqual([ch]);
});

test("a covered worker tests its own claimable set: work only it can claim isn't the sentinel's", async ({ db }) => {
  const e = await Engine.open(db);
  // Two queues of one shard: A serves the first, B the second.
  const names = Array.from({ length: 200 }, (_, i) => `queue-${i}`);
  const map = await wakeChannels(db, names);
  const first = 'queue-0';
  const second = names.find((n) => n !== first && map.get(n) === map.get(first)) ?? '';
  expect(second).not.toBe('');
  const ch = map.get(first) ?? '';
  const a = await WakeListener.open(db, [{ queue: first, capabilities: JOB }], [ch]);
  const b = await WakeListener.open(db, [{ queue: second, capabilities: JOB }], [ch]);
  // No worker armed: the producer decides silently.
  await e.enqueue(second, 'job', {});
  expect(await a.arm([ch])).toEqual([{ channel: ch, key: 'arm', state: 'armed' }]);
  expect(await b.arm([ch])).toEqual([{ channel: ch, key: 'cover', state: 'work' }]);
  // Paused, the queue's rows aren't claimable: nothing to test.
  await e.putQueue(second, { paused: true });
  expect(await b.check([ch])).toEqual([{ channel: ch, state: 'empty' }]);
});

test('S1: wake_arm and wake_check refuse every isolation level but READ COMMITTED, under which their reads would predate the key', async ({ db }) => {
  const { e, ch } = await setup(db);
  const w = await WakeListener.open(db, Q, [ch]);
  // A REPEATABLE READ snapshot taken before the arm: a producer that decided silently and committed
  // after it would be invisible to the test, and the worker would sleep armed beside its row.
  await w.client.query('begin isolation level repeatable read');
  await w.client.query('select 1');
  await e.enqueue('q', 'job', {});
  const err = await sqlError(w.arm([ch]));
  await w.client.query('rollback');
  expect(err).toMatchObject({ code: '25000', message: 'wake_arm: the listener session must run READ COMMITTED, not repeatable read' });
  // A role's or database's default of REPEATABLE READ or SERIALIZABLE is refused too, in autocommit.
  for (const level of ['repeatable read', 'serializable']) {
    await w.client.query(`set default_transaction_isolation = '${level}'`);
    expect(await sqlError(w.arm([ch]))).toMatchObject({ code: '25000', message: `wake_arm: the listener session must run READ COMMITTED, not ${level}` });
    expect(await sqlError(w.check([ch]))).toMatchObject({ code: '25000', message: `wake_check: the listener session must run READ COMMITTED, not ${level}` });
  }
  expect(await w.locks(db)).toEqual([]);
  // An SDK opens the listener with default_transaction_isolation=read committed in its startup
  // options, which win over the database's default.
  await db.query(`alter database ${db.name} set default_transaction_isolation = 'repeatable read'`);
  const sdk = new pg.Client({ connectionString: db.directUrl, options: '-c default_transaction_isolation=read\\ committed' });
  sdk.on('error', () => {});
  await sdk.connect();
  try {
    const { rows } = await sdk.query('select * from ripresa_v1.wake_arm($1, $2)', [[ch], JSON.stringify(Q)]);
    expect(rows).toEqual([{ channel: ch, key: 'arm', state: 'work' }]);
  } finally {
    await sdk.end();
    await db.query(`alter database ${db.name} reset default_transaction_isolation`);
  }
});

test('S2: a wake_arm that fails gives back the keys it took; a wake_release that fails gives up every key, and the handover is repeated alone', async ({ db }) => {
  const e = await Engine.open(db);
  // Four queues on four shards.
  const names = Array.from({ length: 50 }, (_, i) => `queue-${i}`);
  const map = await wakeChannels(db, names);
  const picked: string[] = [];
  for (const n of names) if (picked.length < 4 && !picked.some((p) => map.get(p) === map.get(n))) picked.push(n);
  const [ch1, ch2, ch3, ch4] = picked.map((n) => map.get(n) ?? '') as [string, string, string, string];
  const all = picked.map((queue) => ({ queue, capabilities: JOB }));
  const a = await WakeListener.open(db, all, [ch1, ch2, ch3]);
  const b = await WakeListener.open(db, all, [ch3]);
  const c = await WakeListener.open(db, all, [ch1]);
  const d = await WakeListener.open(db, all, [ch2, ch4]);
  expect(await b.arm([ch3])).toEqual([{ channel: ch3, key: 'arm', state: 'armed' }]);
  expect((await a.arm([ch1, ch2, ch3])).map((r) => r.key)).toEqual(['arm', 'arm', 'cover']);
  expect(await c.arm([ch1])).toEqual([{ channel: ch1, key: 'cover', state: 'covered' }]);

  // The test after the key fails: the call gives back the arm (a free shard) or the cover (a
  // shard A is the sentinel of) that it took, so nothing outlives the error.
  let undo = await failing(db, 'wake_test', 'int, int[], text[], text[], int[]', 'text');
  try {
    expect(await sqlError(d.arm([ch4]))).toMatchObject({ code: '53200' });
    expect(await sqlError(d.arm([ch2]))).toMatchObject({ code: '53200' });
  } finally {
    await undo();
  }
  expect(await d.locks(db)).toEqual([]);
  expect(await d.arm([ch4])).toEqual([{ channel: ch4, key: 'arm', state: 'armed' }]);

  // The first handover fails (C is covered on ch1): every key passed is given up all the same, and
  // the handovers roll back with the error.
  undo = await failing(db, 'notify_enabled', 'text, text', 'boolean');
  try {
    expect(await sqlError(a.release([ch1, ch2, ch3]))).toMatchObject({ code: '53200' });
  } finally {
    await undo();
  }
  expect(await a.locks(db)).toEqual([]);
  await c.settle(e.client);
  expect(c.heard).toEqual([]);
  // So the SDK owes a handover on every armed channel it passed, and repeats it alone: covered
  // workers on ch1 are handed over to, nobody is covered on ch2.
  expect(await a.handOver([ch1, ch2])).toEqual([ch1]);
  await c.settle(e.client);
  expect(c.heard).toEqual([{ channel: ch1, payload: 'handover', pid: a.pid }]);
  expect(c.take(ch1)).toEqual({ work: false, handover: true });
});

test('N3: the SKIP LOCKED test gives up after 100 locked rows and reports locked, without the plain read', async ({ db }) => {
  const { e, ch } = await setup(db);
  const w = await WakeListener.open(db, Q, [ch]);
  const items = Array.from({ length: 1000 }, (_, i) => ({ queue: 'q', task: 'job', payload: { i } }));
  await e.query('select * from ripresa_v1.enqueue_many($1)', [JSON.stringify(items)]);
  // An open transaction locks every ready row (a bulk cancellation, say).
  const l = await db.session();
  await l.query('begin');
  await l.query("select count(*) from (select 1 from ripresa.tasks where state = 'ready' for no key update) as x");
  expect(await w.arm([ch])).toEqual([{ channel: ch, key: 'arm', state: 'locked' }]);
  // What one check reads: the rows its index scans fetch from ripresa.tasks (PostgreSQL counts them
  // on each index), from the backend's pending counts, compared inside one transaction block.
  const fetched = async () =>
    (
      await w.client.query<{ n: number }>(
        "select coalesce(sum(pg_stat_get_xact_tuples_fetched(i.indexrelid)), 0)::int as n from pg_index as i where i.indrelid = 'ripresa.tasks'::regclass",
      )
    ).rows[0]?.n ?? 0;
  await w.client.query('begin');
  const before = await fetched();
  expect(await w.check([ch])).toEqual([{ channel: ch, state: 'locked' }]);
  const read = (await fetched()) - before;
  await w.client.query('commit');
  console.log(`a check over 1,000 locked ready rows read ${read} task rows`);
  // About 100 candidates and 100 lock probes; a test that walked every locked row would read 1,000.
  expect(read).toBeLessThan(400);
  await l.query('rollback');
  expect(await w.check([ch])).toEqual([{ channel: ch, state: 'work' }]);
});

test('wake_arm, wake_check and wake_release validate their input', async ({ db }) => {
  const work = JSON.stringify(Q);
  const cases: [string, unknown[], string][] = [
    ['select * from ripresa_v1.wake_arm($1, $2)', [['ripresa_wake_64'], work], 'channels[0]: must match ^ripresa_wake_([0-9]|[1-5][0-9]|6[0-3])$'],
    ['select * from ripresa_v1.wake_arm($1, $2)', [['ripresa_wake_1', 'ripresa_wake_1'], work], 'channels[1]: must not repeat a channel'],
    ['select * from ripresa_v1.wake_arm($1, $2)', [null, work], 'channels: must be an array of at most 64 wake channels'],
    ['select * from ripresa_v1.wake_arm($1, $2)', [['ripresa_wake_1'], '{}'], 'work: must be a JSON array of at most 1000 {"queue", "capabilities"}'],
    ['select * from ripresa_v1.wake_check($1, $2)', [['ripresa_wake_1'], JSON.stringify([{ queue: 'q' }])], 'work[0].capabilities: must be a JSON array of {"task", "version"}'],
    ['select * from ripresa_v1.wake_check($1, $2)', [['ripresa_wake_1'], JSON.stringify([{ queue: 'q', capabilities: [], extra: 1 }])], 'work[0].extra: is not a known option (known: queue, capabilities)'],
    ['select * from ripresa_v1.wake_release($1, $2)', [['ripresa_wake_1'], ['x']], 'covered[0]: must match ^ripresa_wake_([0-9]|[1-5][0-9]|6[0-3])$'],
  ];
  for (const [sql, params, message] of cases) {
    expect(await sqlError(db.query(sql, params))).toMatchObject({ code: '22023', message });
  }
  // Nothing was taken by the refused calls.
  expect(
    await db.query(
      "select 1 from pg_locks where locktype = 'advisory' and classid = ripresa.lock_space()::oid and database = (select oid from pg_database where datname = current_database())",
    ),
  ).toEqual([]);
});

test("section 7, step 8: the pool ends an old listener backend by its PID and start time only, and tells every other case apart", async ({ db }) => {
  // The statement of step 8, as an SDK sends it, with the start time as text: node-postgres would
  // parse it into a Date, which drops the microseconds the comparison needs.
  const end = async (client: pg.Client, start: string, pid: number) =>
    (
      await client.query<{ backend_start: string | null; ended: string | null }>({
        text: `select backend_start, case when backend_start = $1 then pg_terminate_backend(pid) end as ended
                 from pg_stat_activity where pid = $2`,
        values: [start, pid],
        types: { getTypeParser: () => (value: string) => value },
      })
    ).rows;
  const old = await db.session();
  old.on('error', () => {}); // ended below
  // Step 1's read, on the listener's own session.
  const own = (
    await old.query<{ pid: number; start: string }>(
      'select pg_backend_pid() as pid, backend_start::text as start from pg_stat_activity where pid = pg_backend_pid()',
    )
  ).rows[0];
  if (own === undefined) throw new Error("the listener's session can't see its own row");
  const pool = await db.session();
  const start = (await pool.query<{ s: string }>('select $1::timestamptz::text as s', [own.start])).rows[0]?.s ?? '';
  await withRoles(db, ['blind', 'seer'], async (roles) => {
    await pool.query(`grant pg_read_all_stats to ${quoteIdent(roles.seer ?? '')}`);
    // A pool whose role can't see the session: a null start time, and nothing ended (never by the
    // PID alone): the SDK waits for the PID to go.
    await pool.query(`set role ${quoteIdent(roles.blind ?? '')}`);
    expect(await end(pool, start, own.pid)).toEqual([{ backend_start: null, ended: null }]);
    // One that sees it but can't signal it: an error, and the SDK looks again at its next try.
    await pool.query(`set role ${quoteIdent(roles.seer ?? '')}`);
    expect(await sqlError(pool.query(`select backend_start, case when backend_start = $1 then pg_terminate_backend(pid) end
                                         from pg_stat_activity where pid = $2`, [start, own.pid]))).toMatchObject({ code: '42501' });
    await pool.query('reset role');
  });
  // Another start time, as after a new session reused the PID: the row's own, and nothing ended.
  const other = (await pool.query<{ s: string }>("select ($1::timestamptz - interval '1 microsecond')::text as s", [start])).rows[0]?.s ?? '';
  expect(await end(pool, other, own.pid)).toEqual([{ backend_start: start, ended: null }]);
  // Its PID and its start time: ended, and soon no row has the PID.
  expect(await end(pool, start, own.pid)).toEqual([{ backend_start: start, ended: 't' }]);
  await waitUntil(async () => ((await end(pool, start, own.pid)).length === 0 ? true : undefined), 'the old backend to end', {
    timeoutMs: 20_000,
    intervalMs: 20,
  });
});

test("wake_release and wake_handover commit with the session's synchronous_commit, and write no WAL before their commit record", async ({ db }) => {
  const { e, ch } = await setup(db);
  const a = await WakeListener.open(db, Q, [ch]);
  const b = await WakeListener.open(db, Q, [ch]);
  const setting = async () => (await a.client.query<{ s: string }>("select current_setting('synchronous_commit') as s")).rows[0]?.s;
  await a.client.query('set synchronous_commit = on'); // the session's own setting, whatever the server's
  expect(await a.arm([ch])).toEqual([{ channel: ch, key: 'arm', state: 'armed' }]);
  expect(await b.arm([ch])).toEqual([{ channel: ch, key: 'cover', state: 'covered' }]);
  // Each call in a transaction of its own, to read the setting its commit uses: round 4 set it off
  // for their transaction, which changed nothing (review 4), and round 5 took it out.
  for (const call of [() => a.release([ch]), () => a.handOver([ch])]) {
    await a.client.query('begin');
    expect(await call()).toEqual([ch]);
    expect(await setting()).toBe('on');
    await a.client.query('commit');
    // The handover is delivered at that commit.
    await b.settle(e.client);
    expect(b.heard.at(-1)).toEqual({ channel: ch, payload: 'handover', pid: a.pid });
  }
  // Why: neither writes WAL before its commit record (the NOTIFY takes an XID at commit, but
  // neither it nor the advisory locks write WAL), and PostgreSQL flushes only a commit that did
  // (wake-arming.md, section 3). The calls above warmed the session, whose first reads may prune.
  const wal = async (sql: string) => {
    const [plan] = (await a.client.query<{ 'QUERY PLAN': { Plan: { 'WAL Records': number } }[] }>(`explain (analyze, wal, format json) ${sql}`)).rows[0]?.['QUERY PLAN'] ?? [];
    return plan?.Plan['WAL Records'];
  };
  expect(await a.arm([ch])).toEqual([{ channel: ch, key: 'arm', state: 'armed' }]);
  expect(await wal(`select * from ripresa_v1.wake_release(array['${ch}'], '{}')`)).toBe(0);
  expect(await wal(`select * from ripresa_v1.wake_handover(array['${ch}'])`)).toBe(0);
  await b.settle(e.client);
  expect(b.heard.slice(-2)).toEqual([
    { channel: ch, payload: 'handover', pid: a.pid },
    { channel: ch, payload: 'handover', pid: a.pid },
  ]);
});
