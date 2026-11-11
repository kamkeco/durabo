// `ripresa tasks rerun` and the engine's ripresa_v1.rerun (CLI slice 6, item 10): a finished task
// run again as a new task, with what it was asked to do (queue, task, version, payload, headers but
// the engine's own, priority, attempt and retry settings, deadlines per attempt, concurrency key),
// ready now, without its idempotency key or start and total deadlines, admitted as any enqueue
// (max_outstanding's RP001), audited `rerun` on the new task with the original's id; the original
// as it was. Refused for an unfinished task (exit 7, its state shown), for one retention or purge
// deleted and an unknown id (exit 6), and for roles other than the administrator (exit 5).
// Before this item (971c22b) neither the command nor the function existed.

import { expect, test } from '../../fixtures/index.ts';
import type { TestDb } from '../../fixtures/index.ts';
import { claim, cli, json, stackTraceIn, WORKER_ID, withLoginRoles } from './helpers.ts';

interface Row {
  queue: string; task: string; handler_version: number; payload: unknown; headers: Record<string, string>; priority: number; max_attempts: number;
  retry: unknown; run_ms: string | null; progress_ms: string | null; flow_key: string | null; idempotency_key: string | null; state: string;
  start_deadline_at: string | null; total_deadline_at: string | null; root: boolean; notify_result: boolean;
}

const ROW = `select queue, task, handler_version, payload, headers, priority, max_attempts, retry, run_ms::text, progress_ms::text, flow_key,
                    idempotency_key, state, start_deadline_at::text, total_deadline_at::text, root_id = id as root, notify_result
               from ripresa_test.tasks where id = $1`;

async function enqueue(db: TestDb, queue: string, options: Record<string, unknown> = {}): Promise<string> {
  const rows = await db.query<{ task_id: string }>("select task_id from ripresa_v1.enqueue($1, 'charge', '{\"order\": 1}', $2::jsonb)", [queue, JSON.stringify(options)]);
  return rows[0]?.task_id as string;
}

test('tasks rerun runs a finished task again as a new task, ready now, with what it was asked to do but its idempotency key, its start and total deadlines and the engine\'s headers; audited rerun with the original\'s id, the original left as it was (CLI slice 6, item 10)', async ({ db, procs }) => {
  const options = {
    priority: 5, max_attempts: 7, retry: { kind: 'fixed', delay_ms: 250 }, handler_version: 3, idempotency_key: 'order-1', headers: { 'x-trace': 'abc' },
    deadlines: { start_ms: 1_000, run_ms: 60_000, total_ms: 3_600_000, progress_ms: 30_000 }, concurrency_key: 'customer-9', notify_result: true,
  };
  const id = await enqueue(db, 'qr', options);
  await db.query('select ripresa_v1.cancel($1)', [id]);
  // A schedule occurrence's headers are the engine's: a rerun is no occurrence.
  await db.query(`update ripresa.tasks set headers = headers || '{"ripresa-schedule": "nightly", "ripresa-fire-at": "2030-01-01T03:00:00Z"}' where id = $1`, [id]);
  const before = (await db.query<Row>(ROW, [id]))[0];
  await withLoginRoles(db, { admin: ['administrator'] }, async (urls, roles) => {
    const run = await cli(procs, null, ['tasks', 'rerun', id, '--reason', 'the charge never reached the bank', '--on-behalf-of', 'alice', '--json'], { url: urls.admin as string });
    expect(run.code, run.stderr).toBe(0);
    const out = json<{ task_id: string; status: string; new_task_id: string }>(run);
    expect(out).toEqual({ task_id: id, status: 'rerun', new_task_id: expect.stringMatching(/^[0-9a-f-]{36}$/) });
    expect(out.new_task_id).not.toBe(id);
    expect((await db.query<Row>(ROW, [out.new_task_id]))[0]).toEqual({
      queue: 'qr', task: 'charge', handler_version: 3, payload: { order: 1 }, headers: { 'x-trace': 'abc' }, priority: 5, max_attempts: 7,
      retry: { kind: 'fixed', delay_ms: 250 }, run_ms: '60000', progress_ms: '30000', flow_key: 'customer-9', idempotency_key: null, state: 'ready',
      start_deadline_at: null, total_deadline_at: null, root: true, notify_result: false,
    });
    // The original, and its key's reservation, as they were.
    expect((await db.query<Row>(ROW, [id]))[0]).toEqual(before);
    expect(await db.query("select task_id from ripresa.idempotency_keys where queue = 'qr' and key = 'order-1'")).toEqual([{ task_id: id }]);
    expect(await db.query("select actor, on_behalf_of, task_id, details from ripresa.audit where action = 'rerun'")).toEqual([
      { actor: roles.admin, on_behalf_of: 'alice', task_id: out.new_task_id, details: { rerun_of: id, reason: 'the charge never reached the bank' } },
    ]);
    // Again, in words: another new task, the id printed.
    const again = await cli(procs, null, ['tasks', 'rerun', id], { url: urls.admin as string });
    expect(again.code, again.stderr).toBe(0);
    const [, second] = /^task \S+: rerun as task (\S+) \(ripresa tasks show \S+\)$/.exec(again.stdout.trim()) ?? [];
    expect(second).toMatch(/^[0-9a-f-]{36}$/);
    expect(new Set([id, out.new_task_id, second]).size).toBe(3);
    expect(await db.query("select count(*)::int as n from ripresa.tasks where queue = 'qr' and state = 'ready'")).toEqual([{ n: 2 }]);
  });
});

test('tasks rerun refuses an unfinished task (exit 7, its state shown), one purge deleted and an unknown id (exit 6), a full queue (RP001, exit 7), and every role but the administrator (exit 5) (CLI slice 6, item 10)', async ({ db, procs }) => {
  const ready = await enqueue(db, 'qr');
  // Quarantined by its worker, in a queue of its own.
  await db.query('select ripresa_v1.register_worker($1, $2)', [WORKER_ID, JSON.stringify({ queues: ['qq'], capabilities: [{ task: 'charge', version: 1 }] })]);
  const quarantined = await enqueue(db, 'qq');
  const [lease] = await claim(db, 'qq', 'charge');
  await db.query(`select ripresa_v1.quarantine($1, $2, $3, '{"type": "undecodable_checkpoint", "message": "bad"}')`, [lease?.task_id, lease?.epoch, lease?.lease_token]);
  const purged = await enqueue(db, 'qr');
  await db.query('select ripresa_v1.cancel($1)', [purged]);
  expect(await db.query("select status from ripresa_v1.purge(array[$1::uuid], 'e2e')", [purged])).toEqual([{ status: 'purged' }]);
  // A queue at its max_outstanding: one finished task to rerun, one outstanding.
  await db.query(`select ripresa_v1.put_queue('qf', '{"max_outstanding": 1}')`);
  const full = await enqueue(db, 'qf');
  await db.query('select ripresa_v1.cancel($1)', [full]);
  await enqueue(db, 'qf');
  await withLoginRoles(db, { admin: ['administrator'], watcher: ['observer'], app: ['producer'] }, async (urls) => {
    const admin = { url: urls.admin as string };
    const unfinished = await cli(procs, null, ['tasks', 'rerun', ready, '--json'], admin);
    expect({ code: unfinished.code, out: json(unfinished) }).toEqual({ code: 7, out: { task_id: ready, status: 'not_finished', state: 'ready' } });
    const held = await cli(procs, null, ['tasks', 'rerun', quarantined], admin);
    expect({ code: held.code, out: held.stdout.trim() }).toEqual({
      code: 7, out: `task ${quarantined}: not finished: it is quarantined; only succeeded, failed and cancelled tasks rerun (\`ripresa tasks resume\` resumes a quarantined one)`,
    });
    for (const gone of [purged, '00000000-0000-4000-8000-000000000000']) {
      const run = await cli(procs, null, ['tasks', 'rerun', gone], admin);
      expect({ code: run.code, error: run.stderr.split('\n')[0] }).toEqual({ code: 6, error: `ripresa: no task ${gone}` });
    }
    const refused = await cli(procs, null, ['tasks', 'rerun', full], admin);
    expect({ code: refused.code, stack: stackTraceIn(refused.stderr) }).toEqual({ code: 7, stack: null });
    expect(refused.stderr).toMatch(/^ripresa: the queue refused the new task at [^\n]+: queue qf is full: 1 outstanding tasks, at most 1\n {2}fix: the queue holds as many outstanding tasks as its max_outstanding allows/);
    for (const url of [urls.watcher, urls.app]) {
      const denied = await cli(procs, null, ['tasks', 'rerun', full], { url: url as string });
      expect({ code: denied.code, stack: stackTraceIn(denied.stderr) }).toEqual({ code: 5, stack: null });
    }
  });
  // Nothing was enqueued by any of them.
  expect(await db.query("select count(*)::int as n from ripresa.audit where action = 'rerun'")).toEqual([{ n: 0 }]);
  expect(await db.query('select queue, count(*)::int as n from ripresa_test.tasks group by queue order by queue')).toEqual([{ queue: 'qf', n: 2 }, { queue: 'qq', n: 1 }, { queue: 'qr', n: 1 }]);
});
