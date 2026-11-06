// The hot path's claim, from the Python SDK, against the real engine (STATUS, once the hot path was
// in main): each claimed row carries now, the database's time the lease was computed from, which
// the SDK takes as the claim's time, and more, true when the claim stopped early after its bound
// on locked heads, on which the SDK claims again at once. A wrapper around the engine's
// ripresa_v1.claim logs every call, and for the first test moves now back an hour, so that which
// time the SDK reads shows; others give up (one row without a task) the way a claim held up by
// locked heads does, on one queue of two in the last test.

import type { TestDb } from '../../fixtures/index.ts';
import { expect, test } from '../../fixtures/index.ts';
import { waitUntil } from '../../support/wait.ts';
import { dbNow, enqueue, failClaimsOn, taskRow, taskState } from './support.ts';

const COLUMNS =
  'task_id uuid, epoch bigint, lease_token uuid, lease_expires_at timestamptz, queue text, task text, handler_version int, payload jsonb, headers jsonb, failures int, max_attempts int, enqueued_at timestamptz, parent_id uuid, root_id uuid, deadline_at timestamptz, now timestamptz, more boolean, run int';

interface ClaimCall {
  readonly n: string;
  readonly at: Date;
  readonly rows: number;
  readonly more: boolean | null;
}

/** Logs every call: `rows` counts the tasks it returned, so a give-up's row without a task counts 0. */
async function wrapClaim(db: TestDb, nowShift = '0'): Promise<void> {
  await db.query('create table public.claim_calls (n bigserial primary key, at timestamptz not null default clock_timestamp(), rows int not null, more boolean)');
  await db.query('alter function ripresa_v1.claim(uuid, text, jsonb, int, int) rename to claim_engine');
  await db.query(`create function ripresa_v1.claim(p_worker_id uuid, p_queue text, p_capabilities jsonb, p_limit int, p_lease_ms int)
    returns table (${COLUMNS}) language sql as $$
      with c as (select * from ripresa_v1.claim_engine(p_worker_id, p_queue, p_capabilities, p_limit, p_lease_ms)),
      logged as (insert into public.claim_calls (rows, more) select count(c.task_id), bool_or(c.more) from c)
      select c.task_id, c.epoch, c.lease_token, c.lease_expires_at, c.queue, c.task, c.handler_version, c.payload,
        c.headers, c.failures, c.max_attempts, c.enqueued_at, c.parent_id, c.root_id, c.deadline_at,
        c.now - interval '${nowShift}', c.more, c.run
      from c
    $$`);
}

/**
 * The claim gives up with nothing taken on its first `times` calls: one row without a task, with
 * `more` and `now` (STATUS, a claim reports work it couldn't take: its bound of 100 heads not taken,
 * locked or parked), then claims as the engine does. Every call is logged.
 */
async function wrapClaimGivingUp(db: TestDb, times: number): Promise<void> {
  await db.query('create table public.claim_calls (n bigserial primary key, at timestamptz not null default clock_timestamp(), rows int not null, more boolean)');
  await db.query('alter function ripresa_v1.claim(uuid, text, jsonb, int, int) rename to claim_engine');
  await db.query(`create function ripresa_v1.claim(p_worker_id uuid, p_queue text, p_capabilities jsonb, p_limit int, p_lease_ms int)
    returns table (${COLUMNS}) language plpgsql as $$
    begin
      if (select count(*) from public.claim_calls) < ${times} then
        insert into public.claim_calls (rows, more) values (1, true);
        return query select null::uuid, null::bigint, null::uuid, null::timestamptz, null::text, null::text, null::int,
          null::jsonb, null::jsonb, null::int, null::int, null::timestamptz, null::uuid, null::uuid, null::timestamptz,
          clock_timestamp(), true, null::int;
      else
        insert into public.claim_calls (rows, more) values (-1, null);
        return query select * from ripresa_v1.claim_engine(p_worker_id, p_queue, p_capabilities, p_limit, p_lease_ms);
      end if;
    end $$`);
}

function calls(db: TestDb): Promise<ClaimCall[]> {
  return db.query<ClaimCall>('select n, at, rows, more from public.claim_calls order by n');
}

/**
 * Two queues: `giveup` gives up on every call (one row without a task, with `more` and `now`, as a
 * claim held up by 100 locked heads does), and `work` claims as the engine does, its rows saying
 * `more` once public.claim_more has a row (the next call that returns rows takes it). Every call is
 * logged with its queue.
 */
async function wrapClaimTwoQueues(db: TestDb): Promise<void> {
  await db.query('create table public.claim_calls (n bigserial primary key, at timestamptz not null default clock_timestamp(), queue text not null, rows int not null, more boolean)');
  await db.query('create table public.claim_more (flag boolean primary key)');
  await db.query('alter function ripresa_v1.claim(uuid, text, jsonb, int, int) rename to claim_engine');
  await db.query(`create function ripresa_v1.claim(p_worker_id uuid, p_queue text, p_capabilities jsonb, p_limit int, p_lease_ms int)
    returns table (${COLUMNS}) language plpgsql as $$
    begin
      if p_queue = 'giveup' then
        insert into public.claim_calls (queue, rows, more) values (p_queue, 0, true);
        return query select null::uuid, null::bigint, null::uuid, null::timestamptz, null::text, null::text, null::int,
          null::jsonb, null::jsonb, null::int, null::int, null::timestamptz, null::uuid, null::uuid, null::timestamptz,
          clock_timestamp(), true, null::int;
        return;
      end if;
      return query
        with c as (select * from ripresa_v1.claim_engine(p_worker_id, p_queue, p_capabilities, p_limit, p_lease_ms)),
        taken as (delete from public.claim_more where exists (select 1 from c) returning 1),
        logged as (insert into public.claim_calls (queue, rows, more)
          select p_queue, count(*), bool_or(c.more) or exists (select 1 from taken) from c)
        select c.task_id, c.epoch, c.lease_token, c.lease_expires_at, c.queue, c.task, c.handler_version, c.payload,
          c.headers, c.failures, c.max_attempts, c.enqueued_at, c.parent_id, c.root_id, c.deadline_at,
          c.now, c.more or exists (select 1 from taken), c.run
        from c;
    end $$`);
}

interface QueueCall extends ClaimCall {
  readonly queue: string;
}

function queueCalls(db: TestDb): Promise<QueueCall[]> {
  return db.query<QueueCall>('select n, at, queue, rows, more from public.claim_calls order by n');
}

/** The first call that matches, once it has been made. */
function callMade(db: TestDb, what: string, match: (call: QueueCall) => boolean): Promise<QueueCall> {
  return waitUntil(async () => (await queueCalls(db)).find(match), what, { timeoutMs: 30_000, intervalMs: 50 });
}

/** The first `count` calls of queue giveup after `after` (from the first call without it), once made. */
function giveUps(db: TestDb, count: number, after?: QueueCall): Promise<QueueCall[]> {
  const from = Number(after?.n ?? 0);
  return waitUntil(
    async () => {
      const found = (await queueCalls(db)).filter((c) => c.queue === 'giveup' && Number(c.n) > from);
      return found.length >= count ? found.slice(0, count) : undefined;
    },
    `${count} claims of queue giveup`,
    { timeoutMs: 30_000, intervalMs: 50 },
  );
}

function msBetween(from: ClaimCall | undefined, to: ClaimCall | undefined): number {
  return (to?.at.getTime() ?? Number.NaN) - (from?.at.getTime() ?? Number.NaN);
}

test.describe('python sdk: the claim', () => {
  // Review of wake arming round 5 (Astra, item 1): a round claims queue by queue, and each task it
  // takes holds a slot and has its lease renewed at once. When a later queue's claim fails, the tasks
  // the round already holds are dispatched all the same (after the keys go), and the failure then
  // takes its own back-off: before, the failure dropped the round, and those tasks were renewed
  // forever without a handler. The first round claims the queues in the order given.
  for (const mode of ['wake-ups', 'poll-only'] as const) {
    test(`a later queue's claim that fails doesn't strand the tasks the round already took: they run, and the failure backs off (${mode})`, { timeout: 60_000 }, async ({ db, python }) => {
      await db.query("select * from ripresa_v1.put_queue('strand-a', '{}')");
      await db.query("select * from ripresa_v1.put_queue('strand-b', '{}')");
      await failClaimsOn(db, 'strand-b');
      const id = await enqueue(db, 'strand-a', 'wake_job', {});
      const worker = await python.worker(['--queues', 'strand-a,strand-b', '--poll', '0.5', '--concurrency', '2', ...(mode === 'poll-only' ? ['--no-wake-ups'] : [])]);
      await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
      await worker.waitForLine(/claim failed: .*the test fails every claim on this queue/, { timeoutMs: 20_000 });
    });
  }

  test("the claim's now is the database's time at the claim: a replayed sleep that wakes after it suspends again", { timeout: 60_000 }, async ({ db, python }) => {
    await wrapClaim(db, '1 hour');
    const worker = await python.worker(['--queues', 'work', '--lease', '10', '--concurrency', '1', '--poll', '0.1']);
    const id = await enqueue(db, 'work', 'short_sleep', { secs: 0.2 });
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    expect(await taskRow(db, id)).toMatchObject({ result: 2, epoch: '2' });
    // The replay's claim said it was an hour earlier, when the sleep hadn't woken yet (its lease
    // expiry, less the lease, said otherwise): the SDK slept again until the wake time, which the
    // engine found past.
    expect(worker.output()).toMatch(new RegExp(`task ${id}: sleep 'sleep' wakes at .*, after this claim: sleeping again until then`));
    expect(worker.output()).toMatch(new RegExp(`task ${id}: sleep 'sleep' at seq 0 is over \\(the engine says it woke at`));
  });

  test('a claim that stopped early after locked heads (more) is made again at once; one that then gives up with nothing taken (one row without a task) is made again after the give-up backoff', { timeout: 60_000 }, async ({ db, python }) => {
    await wrapClaim(db);
    await db.query(
      `select ripresa_v1.enqueue('work', 'pause', '{"secs": 60}', '{"max_attempts": 1}') from generate_series(1, 160)`,
    );
    const holder = await db.session();
    await holder.query('begin');
    // Heads 4 to 153 in claim order are held; 1 to 3 and 154 on are free (as in claims/locked.e2e.ts).
    await holder.query(`select 1 from ripresa.tasks where id = any (array(
      select id from ripresa.tasks where state = 'ready' order by claim_rank, run_at, id offset 3 limit 150)) for update`);
    await python.worker(['--queues', 'work', '--lease', '30', '--concurrency', '10', '--poll', '10']);
    await waitUntil(async () => ((await calls(db)).length >= 3 ? true : undefined), 'three claims', { timeoutMs: 15_000, intervalMs: 50 });
    const [first, second, third] = await calls(db);
    if (first === undefined || second === undefined || third === undefined) throw new Error('three claims expected');
    expect(first).toMatchObject({ rows: 3, more: true });
    // At once, not after the poll interval (10 s) or a freed slot.
    expect(msBetween(first, second)).toBeLessThan(2_000);
    // The engine's claim stopped at its bound of 100 locked heads with nothing taken: one row
    // without a task, saying more (STATUS, a claim reports work it couldn't take).
    expect(second).toMatchObject({ rows: 0, more: true });
    // The give-up backoff (STATUS): at least 10 ms on the database clock (a lower bound: a loaded
    // machine only makes it longer), and long before the poll interval.
    expect(msBetween(second, third)).toBeGreaterThanOrEqual(10);
    expect(msBetween(second, third)).toBeLessThan(5_000);
    await holder.query('rollback');
  });

  test('a claim that gave up with nothing taken (one row without a task) is skipped and made again after a backoff that doubles while it repeats', { timeout: 60_000 }, async ({ db, python }) => {
    await wrapClaimGivingUp(db, 7);
    const id = await enqueue(db, 'work', 'pause', { secs: 0.1 });
    const worker = await python.worker(['--queues', 'work', '--lease', '10', '--concurrency', '2', '--poll', '10']);
    await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe('succeeded');
    expect(await taskRow(db, id)).toMatchObject({ epoch: '1', result: 1 });
    const all = await calls(db);
    expect(all.slice(0, 8).map((c) => c.rows)).toEqual([1, 1, 1, 1, 1, 1, 1, -1]);
    // Each repeat waited at least 10 ms, then 20, 40, ... (database clock, lower bounds only: a
    // loaded machine only makes them longer), and the eighth call came long before the poll
    // interval (10 s) would have brought it.
    for (let i = 1; i < 8; i++) {
      const gap = (all[i]?.at.getTime() ?? 0) - (all[i - 1]?.at.getTime() ?? 0);
      expect(gap).toBeGreaterThanOrEqual(Math.min(10 * 2 ** (i - 1), 1_000) - 2);
    }
    expect((all[7]?.at.getTime() ?? 0) - (all[0]?.at.getTime() ?? 0)).toBeLessThan(8_000);
    // The row without a task started nothing: no slot, no quarantine, no failed claim.
    expect(worker.output()).not.toMatch(/quarantined|claim failed|Traceback/);
  });

  // Review 6, R6-8 (STATUS, "The give-up backoff, in both SDKs"), with the back-off per shard since
  // Python round 11 (section 7, Claims): the wait doubles from 10 ms to 1 s while giveup's shard keeps
  // giving up, whatever another shard's queue returns meanwhile, and starts over when a round that
  // claims giveup's shard fills the slots or a claimed row says more. Queue giveup gives up on every
  // call; queue work, in another shard, and queue work2, put in giveup's shard, get tasks that hold
  // their slots (pause 60 s), so no freed slot ends a wait early, but for the one task that ends after
  // 1 s in step 3. Times are the database's clock at each call.
  test('with two queues, the backoff doubles while one gives up, even when the other returned rows, and starts over when a round that claims its shard fills the slots or says more', { timeout: 90_000 }, async ({ db, python }) => {
    await wrapClaimTwoQueues(db);
    await db.query("select * from ripresa_v1.queue_channels(array['giveup', 'work'])");
    await db.query("insert into ripresa.wake_queue_shards (queue, shard) select 'work2', shard from ripresa.wake_queue_shards where queue = 'giveup'");
    const worker = await python.worker(['--queues', 'giveup,work,work2', '--lease', '30', '--concurrency', '4', '--poll', '10']);

    // 1. Nine rounds bring the wait to 1 s. Then queue work, in another shard, returns a row, fewer
    // than the free slots and without more: giveup's wait stays at 1 s.
    await giveUps(db, 9);
    await enqueue(db, 'work', 'pause', { secs: 60 });
    const claimed = await callMade(db, 'the claim of the first task', (c) => c.queue === 'work' && c.rows === 1);
    const last = (await giveUps(db, 3, claimed))[2];
    const first = (await queueCalls(db)).filter((c) => c.queue === 'giveup' && Number(c.n) <= Number(last?.n));
    // Lower bounds (a loaded machine only makes waits longer): 10, 20, 40, ... 1,000 ms; and never
    // the poll interval (10 s), which a round taken for idle would wait.
    const gaps = first.slice(1).map((call, i) => ({ round: i + 1, gap: msBetween(first[i], call), min: Math.min(10 * 2 ** i, 1_000) - 2 }));
    expect(first.length).toBeGreaterThanOrEqual(12);
    expect(gaps.filter(({ gap, min }) => !(gap >= min && gap < 5_000))).toEqual([]);

    // 2. A row of work2, in the round that claims giveup's shard, says more: the wait starts over at
    // 10 ms, giveup's give-up in that round included.
    await db.query('insert into public.claim_more values (true)');
    await enqueue(db, 'work2', 'pause', { secs: 60 });
    const more = await callMade(db, 'the claim that says more', (c) => c.queue === 'work2' && c.more === true);
    // At once, then after 10, 20, 40 and 80 ms at most, plus the calls' own time; not 1 s apart.
    expect(msBetween(more, (await giveUps(db, 5, more))[4])).toBeLessThan(2_500);

    // 3. Back at 1 s, the slots fill: work2's claim, in a round that claims giveup's shard, takes a
    // task for each of the two free slots, one of which ends after 1 s. The round after its slot
    // frees gives up again, and the waits after it start over at 10 ms (10 + 20 + 40 + 80 + 160 ms,
    // or from 20 ms when giveup's give-up came first in the filling round), not 1 s each.
    await giveUps(db, 10, more);
    await db.query(`select ripresa_v1.enqueue('work2', 'pause', p, '{}') from (values ('{"secs": 1}'::jsonb), ('{"secs": 60}'::jsonb)) as v(p)`);
    const filled = await callMade(db, 'the claim that fills the slots', (c) => c.queue === 'work2' && c.rows === 2);
    const after = await giveUps(db, 6, filled);
    expect(msBetween(after[0], after[5])).toBeLessThan(2_500);
    expect(worker.output()).not.toMatch(/quarantined|claim failed|Traceback/);
  });

  // STATUS, "Section 7, both reviews of wake arming round 5" (section 7, Claims): the give-up back-off
  // is per shard. Queue giveup gives up on every call; queue `other`, in another shard, gives up once
  // when the test asks (its give-up row is logged with more, its empty claims without). Its give-up
  // waits its own 10 ms, not giveup's 1 s; and its next round, without a give-up row, resets its own
  // back-off only: giveup's calls stay 1 s apart, and the task it took doesn't bring giveup into step
  // 3's "claim everything". Before the fix both shards shared one delay, and the other shard's round
  // reset it for both. The poll interval (30 s) keeps the safety poll, which claims early, out of it.
  test('the give-up back-off is per shard: a give-up on one shard neither waits for, nor resets, another\'s', { timeout: 90_000 }, async ({ db, python }) => {
    await wrapClaimTwoQueues(db);
    const candidates = ['other', 'other2', 'other3', 'other4', 'other5', 'other6'];
    const assigned = await db.query<{ queue: string; channel: string }>('select queue, channel from ripresa_v1.queue_channels($1)', [['giveup', ...candidates]]);
    const giveupChannel = assigned.find((a) => a.queue === 'giveup')?.channel;
    const other = assigned.find((a) => a.queue !== 'giveup' && a.channel !== giveupChannel)?.queue;
    if (other === undefined) throw new Error(`no candidate queue outside giveup's shard: ${JSON.stringify(assigned)}`);
    await db.query('create table public.giveup_once (queue text primary key)');
    await db.query(`alter function ripresa_v1.claim(uuid, text, jsonb, int, int) rename to claim_two_queues`);
    await db.query(`create function ripresa_v1.claim(p_worker_id uuid, p_queue text, p_capabilities jsonb, p_limit int, p_lease_ms int)
      returns table (${COLUMNS}) language plpgsql as $$
      begin
        delete from public.giveup_once as g where g.queue = p_queue;
        if found then
          return query select * from ripresa_v1.claim_two_queues(p_worker_id, 'giveup', p_capabilities, p_limit, p_lease_ms);
          update public.claim_calls set queue = p_queue where n = (select max(n) from public.claim_calls);
          return;
        end if;
        return query select * from ripresa_v1.claim_two_queues(p_worker_id, p_queue, p_capabilities, p_limit, p_lease_ms);
      end $$`);
    const worker = await python.worker(['--queues', `giveup,${other}`, '--lease', '30', '--concurrency', '4', '--poll', '30']);
    await giveUps(db, 10); // giveup's delay is at 1 s by now
    await db.query('insert into public.giveup_once values ($1)', [other]);
    await enqueue(db, other, 'pause', { secs: 60 });
    const gaveUp = await callMade(db, `${other}'s give-up`, (c) => c.queue === other && c.rows === 0 && c.more === true);
    const took = await callMade(db, `${other}'s claim after it`, (c) => c.queue === other && c.rows === 1 && Number(c.n) > Number(gaveUp.n));
    expect(msBetween(gaveUp, took)).toBeLessThan(700); // its own 10 ms, not giveup's 1 s
    const later = await giveUps(db, 4, took);
    for (let i = 1; i < later.length; i++) expect(msBetween(later[i - 1], later[i])).toBeGreaterThanOrEqual(998);
    expect(worker.output()).not.toMatch(/quarantined|claim failed|Traceback/);
  });
});
