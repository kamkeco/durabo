// Lists page by keyset over 10,000 tasks without losing or repeating one, counts stay bounded, and
// a filter the index can't apply ends a page early with a cursor that carries on (E19: every list
// is paginated and backed by an index; nothing counts a whole backlog until E18).

import { expect, test } from '../../fixtures/index.ts';
import type { Processes, TestDb } from '../../fixtures/index.ts';
import { sqlError } from '../security/helpers.ts';
import { cli, enqueue, json } from './helpers.ts';

const TASKS = 10_050;

interface Page {
  tasks: Array<{ task_id: string; queue: string; state: string }>;
  next: string | null;
  scanned: number;
}

/** Every page of `tasks list <args>`, through the CLI. */
async function allPages(procs: Processes, db: TestDb, args: readonly string[]): Promise<Page[]> {
  const pages: Page[] = [];
  let after: string | null = null;
  do {
    const run = await cli(procs, db, ['tasks', 'list', '--json', ...args, ...(after === null ? [] : ['--after', after])]);
    expect(run.code, run.stderr).toBe(0);
    const page: Page = json<Page>(run);
    pages.push(page);
    after = page.next;
    expect(pages.length).toBeLessThan(100);
  } while (after !== null);
  return pages;
}

test('tasks list pages through 10,000 tasks by keyset, newest first or in claim order, losing and repeating none', async ({ db, procs }) => {
  const ids = await enqueue(db, 'bulk', 'job', TASKS);
  const pages = await allPages(procs, db, ['--limit', '500']);
  const seen = pages.flatMap((p) => p.tasks.map((t) => t.task_id));
  expect(pages).toHaveLength(Math.ceil(TASKS / 500));
  expect(new Set(seen).size).toBe(TASKS);
  expect([...seen].sort()).toEqual([...ids].sort());
  // Newest first: ids are UUIDv7, and the page order is the index's.
  expect(seen).toEqual([...seen].sort().reverse());
  expect(Math.max(...pages.map((p) => p.scanned))).toBeLessThanOrEqual(500);

  // Ready tasks of one queue, in claim order (same rank here, so by id), 1,000 a page.
  const ready = await allPages(procs, db, ['--state', 'ready', '--queue', 'bulk', '--limit', '1000']);
  const inClaimOrder = ready.flatMap((p) => p.tasks.map((t) => t.task_id));
  expect(ready).toHaveLength(Math.ceil(TASKS / 1000));
  expect(inClaimOrder).toEqual([...ids].sort());

  // The human table pages the same way, and says how to go on.
  const human = await cli(procs, db, ['tasks', 'list', '--state', 'ready', '--limit', '1000']);
  const rows = human.stdout.split('\n').filter((l) => /^[0-9a-f]{8}-/.test(l));
  expect(rows).toHaveLength(1000);
  expect(human.stdout).toMatch(/\nmore: ripresa tasks list --state ready --limit 1000 --after [A-Za-z0-9_-]+$/);
});

test('counts stop at their cap and say so: 10,000+ tasks ready', async ({ db, procs }) => {
  await enqueue(db, 'bulk', 'job', TASKS);
  const status = json<{ tasks: { ready: { count: number; capped: boolean } }; count_cap: number }>(await cli(procs, db, ['status', '--json']));
  expect({ ready: status.tasks.ready, cap: status.count_cap }).toEqual({ ready: { count: 10_000, capped: true }, cap: 10_000 });
  const human = await cli(procs, db, ['status']);
  expect(human.stdout).toMatch(/\n\s*10,000\+\s+0\s+0/);
  expect(human.stdout).toContain('exact backlog metrics come with E18');
  const queues = json<{ queues: Array<{ counts: { ready: { count: number; capped: boolean } } }>; count_cap: number }>(await cli(procs, db, ['queues', '--json']));
  expect({ ready: queues.queues[0]?.counts.ready, cap: queues.count_cap }).toEqual({ ready: { count: 1000, capped: true }, cap: 1000 });
  expect((await cli(procs, db, ['queues'])).stdout).toMatch(/bulk\s+no\s+1,000\+/);
});

test('workers: --all walks every registration by id, so a heartbeat between pages loses no one; the live list is one page of up to 1,000 and says when it is capped (CLI review 2, N2)', async ({ db, procs }) => {
  const WORKERS = 1_001;
  const idOf = (n: number) => `00000000-0000-4000-8000-${n.toString(16).padStart(12, '0')}`;
  const registered = Array.from({ length: WORKERS }, (_, i) => idOf(i + 1));
  // One after another, in id order, so each is seen a little later than the one before.
  await db.query(`do $$ begin for g in 1 .. ${WORKERS} loop
    perform ripresa_v1.register_worker(('00000000-0000-4000-8000-' || lpad(to_hex(g), 12, '0'))::uuid, '{"queues": ["q"]}');
  end loop; end $$`);
  type WorkersPage = { workers: Array<{ worker_id: string }>; next: string | null; capped: boolean };

  // Every registration, 1,000 a page: a worker the first page didn't show heartbeats before the
  // second, and the second still shows it, once.
  const first = json<WorkersPage>(await cli(procs, db, ['workers', '--all', '--limit', '1000', '--json']));
  const shown = new Set(first.workers.map((w) => w.worker_id));
  const unseen = registered.find((id) => !shown.has(id)) as string;
  await db.query('select ripresa_v1.heartbeat_worker($1)', [unseen]);
  const second = first.next === null ? null : json<WorkersPage>(await cli(procs, db, ['workers', '--all', '--limit', '1000', '--after', first.next, '--json']));
  const walked = [...first.workers, ...(second?.workers ?? [])].map((w) => w.worker_id);
  expect({
    pages: [first.workers.length, second?.workers.length, second?.next],
    byId: walked.every((id, i) => i === 0 || (walked[i - 1] as string) < id),
    heartbeatShown: walked.filter((id) => id === unseen).length,
    missing: registered.filter((id) => !walked.includes(id)),
    repeated: walked.length - new Set(walked).size,
  }).toEqual({ pages: [1000, 1, null], byId: true, heartbeatShown: 1, missing: [], repeated: 0 });
  const human = await cli(procs, db, ['workers', '--all']);
  expect(human.stdout).toMatch(/\nmore: ripresa workers --all --after [A-Za-z0-9_-]+\n?$/);

  // The live list is one page, up to 1,000 by default, and says when more workers are live.
  const live = json<WorkersPage>(await cli(procs, db, ['workers', '--live-ms', '3600000', '--json']));
  expect({ n: live.workers.length, capped: live.capped }).toEqual({ n: 1000, capped: true });
  const liveText = await cli(procs, db, ['workers', '--live-ms', '3600000']);
  expect(liveText.stdout).toContain('more than 1,000 workers are live');
  expect(liveText.stdout).toContain('ripresa workers --all');
});

test('listings by state go by queue descending; a name cursor resumes after any name, and a cursor object of another listing fails with 22023 (CLI review 2, N3 and N4)', async ({ db, procs }) => {
  await enqueue(db, 'a1', 'job', 2, { delay_ms: 3_600_000 });
  await enqueue(db, 'z9', 'job', 2, { delay_ms: 3_600_000 });
  const scheduled = json<Page>(await cli(procs, db, ['tasks', 'list', '--state', 'scheduled', '--json']));
  expect(scheduled.tasks.map((t) => t.queue)).toEqual(['z9', 'z9', 'a1', 'a1']);
  // Name cursors: any name will do, a queue's or schedule's or not.
  const page = async (sql: string, args: unknown[]) => (await db.query<{ page: Record<string, unknown> }>(`${sql} as page`, args))[0]?.page;
  expect(await page('select ripresa_v1.list_queues($1, 5)', ['zz-not-a-queue'])).toEqual({ queues: [], next: null, capped: false });
  expect(((await page('select ripresa_v1.list_queues($1, 5)', ['b-not-a-queue']))?.queues as Array<{ queue: string }>).map((q) => q.queue)).toEqual(['z9']);
  expect(await page('select ripresa_v1.list_schedules($1, 5)', ['zz-not-a-schedule'])).toEqual({ schedules: [], next: null });
  // Cursor objects: one of another listing is refused.
  const workers = '{"all": false, "key": ["2030-01-01T00:00:00.000000Z", "00000000-0000-4000-8000-000000000001"]}';
  for (const [sql, after] of [
    ['select ripresa_v1.list_tasks(null, null, null, $1::jsonb, 5)', workers],
    ['select ripresa_v1.list_workers(true, 30000, $1::jsonb, 5)', workers],
    ['select ripresa_v1.ready_versions(30000, 5, $1::jsonb)', workers],
  ] as const) {
    expect(await sqlError(db.query(sql, [after])), sql).toMatchObject({ code: '22023' });
  }
});

test('a filter the index can\'t apply ends a page at its scan bound, and the cursor carries on', async ({ db, procs }) => {
  const rare = await enqueue(db, 'rare', 'job', 3);
  await enqueue(db, 'bulk', 'job', TASKS);
  // Newest first, the 3 rare tasks come after every bulk one: the first page reads its bound of
  // 10,000 entries and finds none.
  const first = json<Page>(await cli(procs, db, ['tasks', 'list', '--queue', 'rare', '--json']));
  expect({ tasks: first.tasks, scanned: first.scanned, more: first.next !== null }).toEqual({ tasks: [], scanned: 10_000, more: true });
  const pages = await allPages(procs, db, ['--queue', 'rare']);
  expect(pages.flatMap((p) => p.tasks.map((t) => t.task_id)).sort()).toEqual([...rare].sort());
  expect(Math.max(...pages.map((p) => p.scanned))).toBeLessThanOrEqual(10_000);
  const human = await cli(procs, db, ['tasks', 'list', '--queue', 'rare']);
  expect(human.stdout).toContain('no matching tasks in the entries this page read');
  expect(human.stdout).toContain('(this page read 10,000 index entries, its bound, and stopped early)');
  expect(human.stdout).toMatch(/more: ripresa tasks list --queue rare --after \S+/);
  // With a state, the queue is an index condition: one page, no scan beyond the matches.
  const indexed = json<Page>(await cli(procs, db, ['tasks', 'list', '--queue', 'rare', '--state', 'ready', '--json']));
  expect({ n: indexed.tasks.length, scanned: indexed.scanned, next: indexed.next }).toEqual({ n: 3, scanned: 3, next: null });
});
