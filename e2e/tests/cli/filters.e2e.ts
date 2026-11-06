// `ripresa tasks list`'s filters of CLI slice 6, item 11, through list_tasks' p_filters: --parent (a
// task's children, by id descending, over tasks_children (parent_id, id)), --worker (running tasks
// only), --error-type, --version, and --enqueued-after/--enqueued-before (an id range on UUIDv7
// ids; for finished tasks with a queue, enqueued_after also bounds finished_at). Each page's cursor
// carries its filters, and a cursor goes on only with the same ones. plans.e2e.ts and
// budget.e2e.ts hold their plan and budget cases. Before this item (8e5ce67) none of the flags existed.

import { expect, test } from '../../fixtures/index.ts';
import type { TestDb } from '../../fixtures/index.ts';
import { cli, json } from './helpers.ts';

const W1 = '00000000-0000-4000-8000-0000000000f1';
const W2 = '00000000-0000-4000-8000-0000000000f2';

interface Lease { task_id: string; epoch: string; lease_token: string }
interface Page { tasks: Array<{ task_id: string; queue: string; state: string; version: number; error_type: string | null }>; next: string | null; capped: boolean }

async function enqueue(db: TestDb, queue: string, n: number, options: Record<string, unknown> = {}): Promise<string[]> {
  return (await db.query<{ task_id: string }>("select (ripresa_v1.enqueue($1, 'job', '{}', $2::jsonb)).task_id from generate_series(1, $3::int)", [queue, JSON.stringify(options), n])).map((r) => r.task_id);
}

async function claim(db: TestDb, worker: string, queue: string, n: number, version = 1): Promise<Lease[]> {
  await db.query('select ripresa_v1.register_worker($1, $2)', [worker, JSON.stringify({ queues: [queue], capabilities: [{ task: 'job', version }] })]);
  return db.query<Lease>('select task_id, epoch, lease_token from ripresa_v1.claim($1, $2, $3::jsonb, $4, 3600000)', [worker, queue, JSON.stringify([{ task: 'job', version }]), n]);
}

/** The database's clock now, as ISO text: UUIDv7 ids take their milliseconds from it. */
async function clock(db: TestDb): Promise<string> {
  await db.query('select pg_sleep(0.005)');
  const [row] = await db.query<{ at: string }>("select to_char(clock_timestamp() at time zone 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"') as at");
  await db.query('select pg_sleep(0.005)');
  return row?.at as string;
}

test('tasks list filters by parent, worker, error type, version and enqueue time, each an index condition where the listing allows, and each page\'s cursor carries them (CLI slice 6, item 11)', async ({ db, procs }) => {
  const list = async (...args: string[]) => json<Page>(await cli(procs, db, ['tasks', 'list', '--json', ...args]));
  const ids = (p: Page) => p.tasks.map((t) => t.task_id);
  const desc = (xs: string[]) => [...xs].sort().reverse();

  // Running tasks: two held by W1, one by W2.
  await enqueue(db, 'fq', 3);
  const byW1 = await claim(db, W1, 'fq', 2);
  const byW2 = await claim(db, W2, 'fq', 1);
  // One of W1's tasks spawns three children in queue kids.
  const parent = byW1[0] as Lease;
  const children = (await db.query<{ child_id: string }>(
    "select s.child_id from generate_series(1, 3) as g, lateral ripresa_v1.spawn($1, $2, $3, g, 'kid-' || g, 'job', '{}', '{\"queue\": \"kids\"}') as s order by g",
    [parent.task_id, parent.epoch, parent.lease_token])).map((r) => r.child_id);
  // Versions: two ready at 1 and three at 2 in qv.
  await enqueue(db, 'qv', 2);
  const v2 = await enqueue(db, 'qv', 3, { handler_version: 2 });
  // Error types: two failed Boom, one failed Other, in qe.
  const failing = await enqueue(db, 'qe', 3);
  const leases = await claim(db, W2, 'qe', 3);
  const boom: string[] = [];
  for (const [i, l] of leases.entries()) {
    const type = i < 2 ? 'Boom' : 'Other';
    if (type === 'Boom') boom.push(l.task_id);
    await db.query(`select ripresa_v1.fail($1, $2, $3, $4::jsonb, false)`, [l.task_id, l.epoch, l.lease_token, JSON.stringify({ type, message: 'x' })]);
  }
  expect(failing).toHaveLength(3);
  // Enqueue times: two in qt before t0, two between t0 and t1, all completed later; one after t1.
  const early = await enqueue(db, 'qt', 2);
  const t0 = await clock(db);
  const middle = await enqueue(db, 'qt', 2);
  const t1 = await clock(db);
  for (const l of await claim(db, W1, 'qt', 4)) await db.query("select ripresa_v1.complete($1, $2, $3, '{}')", [l.task_id, l.epoch, l.lease_token]);
  const late = await enqueue(db, 'qt', 1);

  // --parent: the children, newest first, in pages whose cursor carries the parent.
  expect(ids(await list('--parent', parent.task_id))).toEqual(desc(children));
  const first = await list('--parent', parent.task_id, '--limit', '2');
  expect({ ids: ids(first), next: first.next !== null }).toEqual({ ids: desc(children).slice(0, 2), next: true });
  const second = await list('--parent', parent.task_id, '--limit', '2', '--after', first.next as string);
  expect({ ids: ids(second), next: second.next }).toEqual({ ids: desc(children).slice(2), next: null });
  // A cursor goes on only with its own filters.
  const other = await cli(procs, db, ['tasks', 'list', '--parent', children[0] as string, '--limit', '2', '--after', first.next as string]);
  expect({ code: other.code, error: other.stderr.split('\n')[0] }).toEqual({ code: 2, error: expect.stringContaining('after: must be the cursor of a page of this listing') });
  const plain = await cli(procs, db, ['tasks', 'list', '--limit', '2', '--after', first.next as string]);
  expect(plain.code).toBe(2);

  // --worker: running tasks only, by id.
  expect(ids(await list('--worker', W1))).toEqual(byW1.map((l) => l.task_id).sort());
  expect(ids(await list('--worker', W2, '--state', 'running'))).toEqual(byW2.map((l) => l.task_id));
  const notRunning = await cli(procs, db, ['tasks', 'list', '--worker', W1, '--state', 'ready']);
  expect({ code: notRunning.code, error: notRunning.stderr.split('\n')[0] }).toEqual({ code: 2, error: 'ripresa: --worker lists running tasks only, and --state is ready' });

  // --error-type: with --state, the failed listing; without, every task, checked row by row.
  expect(ids(await list('--error-type', 'Boom', '--state', 'failed')).sort()).toEqual([...boom].sort());
  expect(ids(await list('--error-type', 'Boom')).sort()).toEqual([...boom].sort());

  // --version: tasks_ready's prefix with --queue and --task; otherwise checked row by row.
  expect(ids(await list('--queue', 'qv', '--task', 'job', '--state', 'ready', '--version', '2')).sort()).toEqual([...v2].sort());
  const paged = await list('--queue', 'qv', '--task', 'job', '--state', 'ready', '--version', '2', '--limit', '2');
  const rest = await list('--queue', 'qv', '--task', 'job', '--state', 'ready', '--version', '2', '--limit', '2', '--after', paged.next as string);
  expect([...ids(paged), ...ids(rest)].sort()).toEqual([...v2].sort());
  expect(ids(await list('--version', '2')).sort()).toEqual([...v2].sort());

  // --enqueued-after/--enqueued-before: an id range, on every listing.
  expect(ids(await list('--enqueued-after', t0, '--enqueued-before', t1))).toEqual(desc(middle));
  expect(ids(await list('--queue', 'qt', '--enqueued-after', t1))).toEqual(late);
  expect(ids(await list('--queue', 'qt', '--state', 'succeeded', '--enqueued-after', t0)).sort()).toEqual([...middle].sort());
  expect(ids(await list('--queue', 'qt', '--state', 'succeeded', '--enqueued-before', t0)).sort()).toEqual([...early].sort());
  expect(ids(await list('--queue', 'qt', '--state', 'ready', '--enqueued-before', t1))).toEqual([]);
  const bad = await cli(procs, db, ['tasks', 'list', '--enqueued-after', 'yesterday']);
  expect({ code: bad.code, error: bad.stderr.split('\n')[0] }).toEqual({ code: 2, error: 'ripresa: --enqueued-after "yesterday" is not an ISO 8601 time with Z or an offset' });

  // In words, the next page's command line repeats the filters.
  const human = await cli(procs, db, ['tasks', 'list', '--parent', parent.task_id, '--limit', '1']);
  expect(human.stdout).toMatch(new RegExp(`^more: ripresa tasks list --parent ${parent.task_id} --limit 1 --after \\S+$`, 'm'));
});

test('a task id\'s enqueue time is its UUIDv7 milliseconds: cli_uuid_at gives the lowest id of a millisecond, clamped to 1970 and to 48 bits (CLI slice 6, item 11)', async ({ db }) => {
  const at = async (ts: string) => (await db.query<{ id: string }>('select ripresa.cli_uuid_at($1::timestamptz)::text as id', [ts]))[0]?.id;
  expect(await at('1970-01-01T00:00:00.001Z')).toBe('00000000-0001-0000-0000-000000000000');
  expect(await at('1960-01-01T00:00:00Z')).toBe('00000000-0000-0000-0000-000000000000');
  expect(await at('infinity')).toBe('ffffffff-ffff-0000-0000-000000000000');
  // An id falls within the bounds of its own millisecond, read back from its first 48 bits.
  const [row] = await db.query<{ ok: boolean }>(`select ripresa.cli_uuid_at(t) <= id and id < ripresa.cli_uuid_at(t + interval '1 ms') as ok
    from (select id, to_timestamp(('x' || substr(replace(id::text, '-', ''), 1, 12))::bit(48)::bigint / 1000.0) as t
            from (select ripresa.uuidv7() as id) as g) as s`);
  expect(row?.ok).toBe(true);
});
