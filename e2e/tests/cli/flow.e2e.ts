// The CLI explains a task held by flow control (E09; CLI Astra review 1, S6): `tasks show` names
// the limit holding it, its key's or its queue's own, with the limit, the slots in use, those a
// lowered limit owes and the tasks held for it, and what an operator can do, from that limit's own
// rows (task_detail's flow); `queues` shows each queue's flow settings. At 1887f27 neither said
// anything: a held task showed state=held and nothing else.

import { expect, test } from '../../fixtures/index.ts';
import { claim, cli, enqueue, json, WORKER_ID } from './helpers.ts';

interface Count { count: number; capped: boolean }

test('tasks show names the limit holding a held task, by its key or its queue, with the limit, in use, owed and held, and what to do; queues shows each queue\'s flow settings (CLI Astra review 1, S6)', async ({ db, procs }) => {
  // put_queue changes per-key settings at READ COMMITTED only, as the fixture's sessions run.
  await db.query(`select * from ripresa_v1.put_queue('limited', '{"max_running_per_key": 1}')`);
  await db.query(`select * from ripresa_v1.put_queue('narrow', '{"max_running": 2, "keep_slots": true, "max_outstanding": 50}')`);
  await db.query('select ripresa_v1.register_worker($1, $2)', [WORKER_ID, JSON.stringify({ queues: ['limited', 'narrow'], capabilities: [{ task: 'job', version: 1 }] })]);
  // Astra's case: one task of key customer-a runs, the next of that key is held by the key's limit.
  await enqueue(db, 'limited', 'job', 1, { concurrency_key: 'customer-a' });
  expect(await claim(db, 'limited', 'job', 1)).toHaveLength(1);
  const [byKey] = await enqueue(db, 'limited', 'job', 1, { concurrency_key: 'customer-a' });
  expect(await claim(db, 'limited', 'job', 1)).toEqual([]);
  // Two run under the queue's own limit of 2, which is then lowered to 1: one slot owed, the third held.
  await enqueue(db, 'narrow', 'job', 2);
  expect(await claim(db, 'narrow', 'job', 2)).toHaveLength(2);
  const [byQueue] = await enqueue(db, 'narrow', 'job', 1);
  await db.query(`select * from ripresa_v1.put_queue('narrow', '{"max_running": 1}')`);
  expect(await claim(db, 'narrow', 'job', 1)).toEqual([]);
  expect(await db.query('select id, state from ripresa.tasks where id = any($1::uuid[]) order by id', [[byKey, byQueue]])).toEqual([{ id: byKey, state: 'held' }, { id: byQueue, state: 'held' }].sort((a, b) => (a.id as string).localeCompare(b.id as string)));

  const shown = json<{ task: { state: string; concurrency_key: string | null; flow: Record<string, unknown> & { in_use: Count; owed: Count; held: Count } } }>(
    await cli(procs, db, ['tasks', 'show', byKey as string, '--json']));
  expect(shown.task).toMatchObject({
    state: 'held', concurrency_key: 'customer-a',
    flow: { limit: 'key', queue: 'limited', key: 'customer-a', max_running: 1, keep_slots: false, in_use: { count: 1, capped: false }, owed: { count: 0, capped: false }, held: { count: 1, capped: false } },
  });
  const text = await cli(procs, db, ['tasks', 'show', byKey as string]);
  expect(text.code).toBe(0);
  expect(text.stdout).toMatch(/^concurrency key: +customer-a$/m);
  expect(text.stdout).toMatch(/^held by: +the limit of concurrency key "customer-a" in queue limited: at most 1 running, 1 in use, 0 owed, 1 held for it$/m);
  expect(text.stdout).toContain(`select * from ripresa_v1.put_queue('limited', '{"max_running_per_key": 2}')`);
  expect(text.stdout).toContain(`ripresa tasks cancel ${byKey}`);

  const narrow = json<{ task: { flow: unknown } }>(await cli(procs, db, ['tasks', 'show', byQueue as string, '--json']));
  expect(narrow.task.flow).toEqual({
    limit: 'queue', queue: 'narrow', key: null, max_running: 1, keep_slots: true,
    in_use: { count: 2, capped: false }, owed: { count: 1, capped: false }, held: { count: 1, capped: false },
  });
  const narrowText = (await cli(procs, db, ['tasks', 'show', byQueue as string])).stdout;
  expect(narrowText).toMatch(/^held by: +queue narrow's own limit: at most 1 running, 2 in use, 1 owed, 1 held for it$/m);
  expect(narrowText).toContain('the limit was lowered: tasks that finish pay back the 1 owed slot(s) before any held task starts');
  expect(narrowText).toContain('suspended tasks keep their slots in it (keep_slots)');
  // A task that isn't held has no flow, and says nothing of one.
  const running = (await db.query<{ id: string }>("select id from ripresa.tasks where state = 'running' and queue = 'limited'"))[0]?.id as string;
  expect(json<{ task: { flow: unknown } }>(await cli(procs, db, ['tasks', 'show', running, '--json'])).task.flow).toBeNull();
  expect((await cli(procs, db, ['tasks', 'show', running])).stdout).not.toContain('held by:');

  const queues = json<{ queues: Array<{ queue: string; flow: unknown }> }>(await cli(procs, db, ['queues', '--json']));
  expect(queues.queues.map((q) => [q.queue, q.flow])).toEqual([
    ['limited', { max_running: null, max_running_per_key: 1, keep_slots: false, keep_slots_per_key: false, max_outstanding: null }],
    ['narrow', { max_running: 1, max_running_per_key: null, keep_slots: true, keep_slots_per_key: false, max_outstanding: 50 }],
  ]);
  const table = (await cli(procs, db, ['queues'])).stdout;
  expect(table).toMatch(/\bLIMITS\b/);
  expect(table).toMatch(/^limited .* per key 1 /m);
  expect(table).toMatch(/^narrow .* running 1 \(keeps slots\), outstanding 50 /m);
});
