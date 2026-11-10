// Task lists carry no values (contract, "Operator reads (E19)"): list_tasks and `ripresa tasks
// list` show a task's identity, state, timing and error type, never its payload, headers, result,
// error message or idempotency key. CLI Astra review 1, S5: a mutation that added the payload to
// list_tasks' items passed every CLI and security test. Here distinct markers seeded into each of
// those values appear in no listing, in any state, on any page, as an observer or an
// administrator, through the function and through the CLI in text and JSON, and every item has
// exactly the published fields.

import pg from 'pg';

import { expect, test } from '../../fixtures/index.ts';
import type { TestDb } from '../../fixtures/index.ts';
import { cli, json, WORKER_ID, withLoginRoles } from './helpers.ts';

const PAYLOAD = { 'pk-5a1e': 'pv-5a1e' };
const HEADERS = { 'hk-5a1e': 'hv-5a1e' };
const RESULT = { 'rk-5a1e': 'rv-5a1e' };
const ERROR = { type: 'Boom', message: 'em-5a1e' };
const MARKERS = ['pk-5a1e', 'pv-5a1e', 'hk-5a1e', 'hv-5a1e', 'rk-5a1e', 'rv-5a1e', 'em-5a1e', 'ik-5a1e'];

/** A list item's published fields (docs/cli.md, "tasks list"; the contract's list_tasks). */
const ITEM = ['cancel_requested', 'enqueued_at', 'epoch', 'error_type', 'failures', 'finished_at', 'losses', 'max_attempts', 'parent_id',
  'priority', 'queue', 'run_at', 'started_at', 'state', 'task', 'task_id', 'version'];
const STATES = ['scheduled', 'ready', 'held', 'running', 'waiting', 'quarantined', 'succeeded', 'failed', 'cancelled'];

type Item = Record<string, unknown>;
interface Page { tasks: Item[]; next: unknown; scanned: number; capped: boolean }

const leaks = (doc: unknown): string[] => {
  const text = typeof doc === 'string' ? doc : JSON.stringify(doc);
  return MARKERS.filter((m) => text.includes(m));
};

/** One task in each of the nine states in `queue`, every one carrying the markers. */
async function seed(db: TestDb, queue: string): Promise<void> {
  let n = 0;
  const put = async (task: string, options: Record<string, unknown> = {}): Promise<string> => {
    const opts = { headers: HEADERS, idempotency_key: `ik-5a1e-${queue}-${n++}`, ...options };
    const rows = await db.query<{ task_id: string }>('select task_id from ripresa_v1.enqueue($1, $2, $3::jsonb, $4::jsonb)', [queue, task, JSON.stringify(PAYLOAD), JSON.stringify(opts)]);
    return rows[0]?.task_id as string;
  };
  const lease = async (task: string): Promise<[string, string, string]> => {
    const rows = await db.query<{ task_id: string; epoch: string; lease_token: string }>(
      'select task_id, epoch, lease_token from ripresa_v1.claim($1, $2, $3::jsonb, 1, 3600000)', [WORKER_ID, queue, JSON.stringify([{ task, version: 1 }])]);
    const l = rows[0];
    if (l === undefined) throw new Error(`no ${task} to claim in ${queue}`);
    return [l.task_id, l.epoch, l.lease_token];
  };
  await put('later', { delay_ms: 3_600_000 });
  await put('idle');
  await put('hold', { concurrency_key: 'k' });
  await lease('hold');
  await put('hold', { concurrency_key: 'k' });
  for (const task of ['run', 'wait', 'quar', 'ok', 'fail', 'retry']) await put(task, task === 'retry' ? { max_attempts: 3 } : {});
  await lease('run');
  await db.query("select * from ripresa_v1.receive($1, $2, $3, 0, 'mail', 'topic', 3600000)", await lease('wait'));
  await db.query('select ripresa_v1.quarantine($1, $2, $3, $4::jsonb)', [...(await lease('quar')), JSON.stringify({ ...ERROR, type: 'undecodable_checkpoint' })]);
  await db.query('select ripresa_v1.complete($1, $2, $3, $4::jsonb)', [...(await lease('ok')), JSON.stringify(RESULT)]);
  await db.query('select * from ripresa_v1.fail($1, $2, $3, $4::jsonb, false)', [...(await lease('fail')), JSON.stringify(ERROR)]);
  await db.query('select * from ripresa_v1.fail($1, $2, $3, $4::jsonb, true)', [...(await lease('retry')), JSON.stringify(ERROR)]);
  await db.query(`select ripresa_v1.cancel($1, '{"reason": "drop it"}')`, [await put('drop')]);
}

/** Every page of a listing through list_tasks, `limit` at a time. */
async function walk(c: pg.Client, queue: string | null, state: string | null, limit: number): Promise<Page[]> {
  const pages: Page[] = [];
  let after: unknown = null;
  do {
    const { rows } = await c.query<{ page: Page }>('select ripresa_v1.list_tasks($1, $2, null, $3::jsonb, $4) as page',
      [queue, state, after === null ? null : JSON.stringify(after), limit]);
    const page = rows[0]?.page as Page;
    pages.push(page);
    after = page.next;
    expect(pages.length).toBeLessThan(100);
  } while (after !== null);
  return pages;
}

/** Items whose fields aren't exactly the published ones, by id. */
const misshapen = (items: Item[]): Array<[unknown, string[]]> =>
  items.flatMap((t) => (JSON.stringify(Object.keys(t).sort()) === JSON.stringify(ITEM) ? [] : [[t.task_id, Object.keys(t).sort()]]));

test('task lists carry no values: no payload, headers, result, error message or idempotency key in any state, on any page, for an observer or an administrator, and each item has exactly the published fields (CLI Astra review 1, S5)', { timeout: 180_000 }, async ({ db, procs }) => {
  await db.query('select ripresa_v1.register_worker($1, $2)', [WORKER_ID, JSON.stringify({ queues: ['va', 'vb'], capabilities: [{ task: 'job', version: 1 }] })]);
  for (const queue of ['va', 'vb']) {
    await db.query(`select ripresa_v1.put_queue($1, '{"max_running_per_key": 1}')`, [queue]);
    await seed(db, queue);
  }
  const counts = Object.fromEntries((await db.query<{ state: string; n: number }>('select state, count(*)::int as n from ripresa_test.tasks group by state')).map((r) => [r.state, r.n]));
  for (const state of STATES) expect(counts[state] ?? 0, state).toBeGreaterThanOrEqual(2);
  const ids = (await db.query<{ id: string }>('select id from ripresa_test.tasks order by id')).map((r) => r.id);
  const stateOf = new Map((await db.query<{ id: string; state: string }>('select id, state from ripresa_test.tasks')).map((r) => [r.id, r.state]));
  // The markers are there to find: task_detail shows the error message, and the result to an observer.
  const detail = (await db.query<{ t: unknown }>("select ripresa_v1.task_detail(id) as t from ripresa_test.tasks where state in ('succeeded', 'failed')")).map((r) => r.t);
  expect(leaks(detail)).toEqual(expect.arrayContaining(['rv-5a1e', 'em-5a1e', 'ik-5a1e']));

  await withLoginRoles(db, { watcher: ['observer'], admin: ['administrator'] }, async (urls) => {
    for (const who of ['watcher', 'admin']) {
      const c = new pg.Client({ connectionString: urls[who] as string });
      await c.connect();
      try {
        for (const queue of [null, 'va']) {
          for (const state of [null, ...STATES]) {
            for (const limit of [1, 50]) {
              const pages = await walk(c, queue, state, limit);
              const items = pages.flatMap((p) => p.tasks);
              const where = `${who} queue=${queue} state=${state} limit=${limit}`;
              expect({ leaks: leaks(pages), misshapen: misshapen(items) }, where).toEqual({ leaks: [], misshapen: [] });
              // The pages list the whole listing once.
              const expected = ids.filter((id) => (state === null || stateOf.get(id) === state)).length / (queue === null ? 1 : 2);
              expect(items.length, where).toBe(expected);
              expect(new Set(items.map((t) => t.task_id)).size, where).toBe(items.length);
            }
          }
        }
      } finally {
        await c.end();
      }
    }

    // The CLI, in JSON and in text, each listing and a walk by cursor.
    for (const who of ['watcher', 'admin']) {
      const as = { url: urls[who] as string };
      for (const state of [null, ...STATES]) {
        const args = ['tasks', 'list', ...(state === null ? [] : ['--state', state])];
        const [doc, text] = await Promise.all([cli(procs, null, [...args, '--json'], as), cli(procs, null, args, as)]);
        const page = json<Page>(doc);
        const where = `${who} ${args.join(' ')}`;
        expect({ code: doc.code, stderr: doc.stderr, leaks: leaks(doc.stdout), misshapen: misshapen(page.tasks) }, where).toEqual({ code: 0, stderr: '', leaks: [], misshapen: [] });
        expect(page.tasks.length, where).toBe(ids.filter((id) => state === null || stateOf.get(id) === state).length);
        expect({ code: text.code, leaks: leaks(text.stdout + text.stderr) }, where).toEqual({ code: 0, leaks: [] });
        expect(text.stdout.split('\n').length, where).toBeGreaterThan(page.tasks.length);
      }
      const seen: string[] = [];
      let after: string | null = null;
      do {
        const run = await cli(procs, null, ['tasks', 'list', '--json', '--limit', '7', ...(after === null ? [] : ['--after', after])], as);
        const page = json<Page & { next: string | null }>(run);
        expect({ code: run.code, leaks: leaks(run.stdout), misshapen: misshapen(page.tasks) }).toEqual({ code: 0, leaks: [], misshapen: [] });
        seen.push(...page.tasks.map((t) => t.task_id as string));
        after = page.next;
        expect(seen.length).toBeLessThanOrEqual(ids.length);
      } while (after !== null);
      expect(seen.sort()).toEqual(ids);
      const firstPage = await cli(procs, null, ['tasks', 'list', '--limit', '7'], as);
      expect({ code: firstPage.code, leaks: leaks(firstPage.stdout), more: firstPage.stdout.includes('more: ripresa tasks list --limit 7 --after ') }).toEqual({ code: 0, leaks: [], more: true });
    }
  });
});
