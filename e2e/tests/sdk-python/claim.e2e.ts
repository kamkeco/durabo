// The hot path's claim, from the Python SDK, against the real engine (STATUS, once the hot path was
// in main): each claimed row carries now, the database's time the lease was computed from, which
// the SDK takes as the claim's time, and more, true when the claim stopped early after its bound
// on locked heads, on which the SDK claims again at once. A wrapper around the engine's
// ripresa_v1.claim logs every call, and for the first test moves now back an hour, so that which
// time the SDK reads shows.

import type { TestDb } from '../../fixtures/index.ts';
import { expect, test } from '../../fixtures/index.ts';
import { waitUntil } from '../../support/wait.ts';
import { dbNow, enqueue, taskRow, taskState } from './support.ts';

const COLUMNS =
  'task_id uuid, epoch bigint, lease_token uuid, lease_expires_at timestamptz, queue text, task text, handler_version int, payload jsonb, headers jsonb, failures int, max_attempts int, enqueued_at timestamptz, parent_id uuid, root_id uuid, deadline_at timestamptz, now timestamptz, more boolean';

interface ClaimCall {
  readonly n: string;
  readonly at: Date;
  readonly rows: number;
  readonly more: boolean | null;
}

async function wrapClaim(db: TestDb, nowShift = '0'): Promise<void> {
  await db.query('create table public.claim_calls (n bigserial primary key, at timestamptz not null default clock_timestamp(), rows int not null, more boolean)');
  await db.query('alter function ripresa_v1.claim(uuid, text, jsonb, int, int) rename to claim_engine');
  await db.query(`create function ripresa_v1.claim(p_worker_id uuid, p_queue text, p_capabilities jsonb, p_limit int, p_lease_ms int)
    returns table (${COLUMNS}) language sql as $$
      with c as (select * from ripresa_v1.claim_engine(p_worker_id, p_queue, p_capabilities, p_limit, p_lease_ms)),
      logged as (insert into public.claim_calls (rows, more) select count(*), bool_or(c.more) from c)
      select c.task_id, c.epoch, c.lease_token, c.lease_expires_at, c.queue, c.task, c.handler_version, c.payload,
        c.headers, c.failures, c.max_attempts, c.enqueued_at, c.parent_id, c.root_id, c.deadline_at,
        c.now - interval '${nowShift}', c.more
      from c
    $$`);
}

function calls(db: TestDb): Promise<ClaimCall[]> {
  return db.query<ClaimCall>('select n, at, rows, more from public.claim_calls order by n');
}

test.describe('python sdk: the claim', () => {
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

  test('a claim that stopped early after locked heads (more) is made again at once; one that gives up with nothing waits as usual', { timeout: 60_000 }, async ({ db, python }) => {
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
    await waitUntil(async () => ((await calls(db)).length >= 2 ? true : undefined), 'two claims', { timeoutMs: 15_000, intervalMs: 50 });
    const [first, second] = await calls(db);
    if (first === undefined || second === undefined) throw new Error('two claims expected');
    expect(first).toMatchObject({ rows: 3, more: true });
    expect(second).toMatchObject({ rows: 0, more: null });
    // At once, not after the poll interval (10 s) or a freed slot.
    expect(second.at.getTime() - first.at.getTime()).toBeLessThan(2_000);
    // The second claim gave up before taking anything: no rows, so the SDK waits as usual.
    await waitUntil(async () => ((await dbNow(db)).getTime() - second.at.getTime() >= 2_500 ? true : undefined), '2.5 s after the second claim', { timeoutMs: 10_000, intervalMs: 100 });
    expect(await calls(db)).toHaveLength(2);
    await holder.query('rollback');
  });
});
