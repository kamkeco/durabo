// E19's walkthrough with the CLI alone (CLI slice 4, item 8): for each way a task can look stuck,
// the operator finds it with `status`, `tasks list` or `doctor`, sees why with `tasks show`, and
// resolves it with `tasks resume` or `tasks cancel`, or by fixing the cause (a worker that calls
// tick, a worker for the version, an administrator raising a limit or resuming the queue with
// `queues set` and `queues resume`: CLI slice 5, item 5).

import type pg from 'pg';

import { expect, test } from '../../fixtures/index.ts';
import type { TestDb } from '../../fixtures/index.ts';
import { T0 } from '../claims/helpers.ts';
import { claim, cli, enqueue, json, WORKER_ID } from './helpers.ts';

type Show = { task: { state: string; flow: unknown; lease_expired: boolean | null; error: { type: string } | null } };
type Lease = { task_id: string; epoch: string; lease_token: string };

async function register(db: Pick<TestDb, 'query'>, queues: string[], version = 1, id = WORKER_ID): Promise<void> {
  await db.query('select ripresa_v1.register_worker($1, $2)', [id, JSON.stringify({ queues, capabilities: [{ task: 'job', version }] })]);
}

/** A session on the database's virtual clock. */
async function at(db: TestDb, instant: string): Promise<pg.Client> {
  const s = await db.session();
  await s.query("select set_config('ripresa.fake_now', $1, false)", [instant]);
  return s;
}

test('walkthrough: a lease that expired with its worker gone: status and doctor find it, tasks show says the lease expired, and tick takes the task back', async ({ db, procs }) => {
  const s = await at(db, T0);
  await register(s, ['q']);
  await s.query(`select ripresa_v1.enqueue('q', 'job', '{}', '{}')`);
  const lease = (await s.query<Lease>(`select task_id, epoch, lease_token from ripresa_v1.claim($1, 'q', '[{"task": "job", "version": 1}]', 1, 30000)`, [WORKER_ID])).rows[0] as Lease;
  // Ten minutes later the worker is gone: its lease ran out 9 min 30 s ago.
  const later = { PGOPTIONS: '-c ripresa.fake_now=2030-01-01T00:10:00Z' };
  expect((await cli(procs, db, ['status'], { env: later })).stdout).toMatch(/^tick: +running has had 1 expired lease\(s\) due for 9 min 30 s \(run `ripresa doctor`\)$/m);
  const doctor = json<{ checks: Array<{ check: string; status: string; summary: string }> }>(await cli(procs, db, ['doctor', '--json'], { env: later }));
  expect(doctor.checks.find((c) => c.check === 'tick')).toMatchObject({ status: 'problem', summary: expect.stringContaining('its running job is 9 min 30 s behind') });
  expect(json<{ workers: unknown[] }>(await cli(procs, db, ['workers', '--json'], { env: later })).workers).toEqual([]);
  expect(json<{ tasks: Array<{ task_id: string }> }>(await cli(procs, db, ['tasks', 'list', '--state', 'running', '--json'], { env: later })).tasks.map((t) => t.task_id)).toEqual([lease.task_id]);
  // At 1887f27 tasks show gave the lease's end, not that it had passed.
  expect((await cli(procs, db, ['tasks', 'show', lease.task_id], { env: later })).stdout)
    .toMatch(new RegExp(`^worker: +${WORKER_ID}, lease until 2030-01-01 00:00:30Z \\(expired: its worker stopped renewing it; tick takes the task back, and \`ripresa doctor\` says whether tick runs\\)$`, 'm'));
  // The cause: nothing calls tick. A worker does, and the task goes back to be claimed again.
  await s.query("select set_config('ripresa.fake_now', '2030-01-01T00:10:00Z', false)");
  await s.query('select * from ripresa_v1.tick()');
  const after = json<Show>(await cli(procs, db, ['tasks', 'show', lease.task_id, '--json'], { env: later }));
  expect({ state: after.task.state === 'running' ? 'running' : 'taken back', lease: after.task.lease_expired }).toEqual({ state: 'taken back', lease: null });
});

test('walkthrough: held by a queue limit and by a key limit: status and tasks list find them, tasks show names each limit and the command that raises it, and a cancel or queues set raising the limit frees them', async ({ db, procs }) => {
  await db.query(`select * from ripresa_v1.put_queue('narrow', '{"max_running": 1}')`);
  await db.query(`select * from ripresa_v1.put_queue('keyed', '{"max_running_per_key": 1}')`);
  await register(db, ['narrow', 'keyed']);
  await enqueue(db, 'narrow', 'job', 2);
  const [holder] = await claim(db, 'narrow', 'job', 2);
  await enqueue(db, 'keyed', 'job', 2, { concurrency_key: 'customer-a' });
  expect(await claim(db, 'keyed', 'job', 2)).toHaveLength(1);
  const held = (await db.query<{ id: string; queue: string }>("select id, queue from ripresa.tasks where state = 'held' order by queue"));
  expect(held.map((h) => h.queue)).toEqual(['keyed', 'narrow']);
  const [byKey, byQueue] = held.map((h) => h.id) as [string, string];
  expect(json<{ tasks: Record<string, { count: number }> }>(await cli(procs, db, ['status', '--json'])).tasks.held?.count).toBe(2);
  expect(json<{ tasks: Array<{ task_id: string }> }>(await cli(procs, db, ['tasks', 'list', '--state', 'held', '--json'])).tasks.map((t) => t.task_id).sort()).toEqual([byKey, byQueue].sort());
  expect((await cli(procs, db, ['tasks', 'show', byKey])).stdout).toMatch(/^held by: +the limit of concurrency key "customer-a" in queue keyed: at most 1 running, 1 in use, 0 owed, 1 held for it$/m);
  const queueText = (await cli(procs, db, ['tasks', 'show', byQueue])).stdout;
  expect(queueText).toMatch(/^held by: +queue narrow's own limit: at most 1 running, 1 in use, 0 owed, 1 held for it$/m);
  // At 7a19862 the way out was SQL: put_queue.
  expect(queueText).toContain('once an administrator raises the limit (`ripresa queues set narrow max_running=2`)');
  expect((await cli(procs, db, ['tasks', 'show', byKey])).stdout).toContain('(`ripresa queues set keyed max_running_per_key=2`)');
  // The key's: cancelled by the operator.
  expect((await cli(procs, db, ['tasks', 'cancel', byKey])).stdout.trim()).toBe(`task ${byKey}: cancelled`);
  // The queue's: an administrator raises the limit with the CLI, and tick's flow job admits the task.
  expect((await cli(procs, db, ['queues', 'set', 'narrow', 'max_running=2'])).stdout.trim()).toBe('queue narrow: changed\n  max_running: 1 -> 2');
  await db.query('select * from ripresa_v1.tick()');
  const freed = json<Show>(await cli(procs, db, ['tasks', 'show', byQueue, '--json']));
  expect({ state: freed.task.state, flow: freed.task.flow, holder: holder?.task_id !== undefined }).toEqual({ state: 'ready', flow: null, holder: true });
});

test('walkthrough: waiting for a child, a message or a sleep: tasks list finds them, tasks show says what each waits for, the child by id, and tasks cancel ends each', async ({ db, procs }) => {
  await register(db, ['q']);
  await enqueue(db, 'q', 'job', 3);
  const [parent, mail, nap] = await claim(db, 'q', 'job', 3) as [Lease, Lease, Lease];
  const args = (l: Lease) => [l.task_id, l.epoch, l.lease_token];
  const child = (await db.query<{ child_id: string }>("select child_id from ripresa_v1.spawn($1, $2, $3, 0, 'kid', 'job', '{}')", args(parent)))[0]?.child_id as string;
  expect(await db.query("select status from ripresa_v1.wait_tasks($1, $2, $3, 1, 'kids', $4::uuid[])", [...args(parent), [child]])).toEqual([{ status: 'waiting' }]);
  expect(await db.query("select status from ripresa_v1.receive($1, $2, $3, 0, 'mail', 'orders', 3600000)", args(mail))).toEqual([{ status: 'waiting' }]);
  expect(await db.query("select status from ripresa_v1.sleep($1, $2, $3, 0, 'nap', null, 3600000)", args(nap))).toEqual([{ status: 'suspended' }]);
  const listed = async (state: string) => json<{ tasks: Array<{ task_id: string }> }>(await cli(procs, db, ['tasks', 'list', '--state', state, '--json'])).tasks.map((t) => t.task_id).sort();
  expect(await listed('waiting')).toEqual([parent.task_id, mail.task_id].sort());
  expect(await listed('scheduled')).toEqual([nap.task_id]);
  const parentText = (await cli(procs, db, ['tasks', 'show', parent.task_id])).stdout;
  expect(parentText).toMatch(/^waiting: +for all of 1 children \(kids\) since /m);
  expect(parentText).toMatch(new RegExp(`^children: +${child} \\(\`ripresa tasks show <id>\`; a child cancelled or finished counts as done\\)$`, 'm'));
  expect((await cli(procs, db, ['tasks', 'show', mail.task_id])).stdout).toMatch(/^waiting: +for a message on orders \(mail\) since \S+ \S+, until /m);
  expect((await cli(procs, db, ['tasks', 'show', nap.task_id])).stdout).toMatch(new RegExp(`^sleeping: +until \\S+ \\S+ \\(nap\\): it runs again then, or \`ripresa tasks cancel ${nap.task_id}\` ends it$`, 'm'));
  // The child, cancelled, is done: the parent's wait is over.
  expect((await cli(procs, db, ['tasks', 'cancel', child])).code).toBe(0);
  expect(json<Show>(await cli(procs, db, ['tasks', 'show', parent.task_id, '--json'])).task.state).toBe('ready');
  for (const t of [mail, nap]) {
    expect((await cli(procs, db, ['tasks', 'cancel', t.task_id])).stdout.trim()).toBe(`task ${t.task_id}: cancelled`);
  }
});

test('walkthrough: quarantined: doctor finds it, tasks show gives the error, and tasks resume makes it ready', async ({ db, procs }) => {
  await register(db, ['q']);
  await enqueue(db, 'q', 'job', 1);
  const [lease] = await claim(db, 'q', 'job', 1);
  await db.query(`select ripresa_v1.quarantine($1, $2, $3, '{"type": "undecodable_checkpoint", "message": "bad checkpoint"}')`, [lease?.task_id, lease?.epoch, lease?.lease_token]);
  const doctor = json<{ checks: Array<{ check: string; status: string; details: string[] }> }>(await cli(procs, db, ['doctor', '--json']));
  expect(doctor.checks.find((c) => c.check === 'quarantine')).toMatchObject({ status: 'problem', details: [`task ${lease?.task_id} (job@1 in q): ripresa tasks show ${lease?.task_id}`] });
  expect((await cli(procs, db, ['tasks', 'show', lease?.task_id as string])).stdout).toMatch(/^error: +.*undecodable_checkpoint.*bad checkpoint/m);
  expect((await cli(procs, db, ['tasks', 'resume', lease?.task_id as string])).code).toBe(0);
  expect(json<Show>(await cli(procs, db, ['tasks', 'show', lease?.task_id as string, '--json'])).task.state).toBe('ready');
});

test('walkthrough: ready for a handler version no worker serves: doctor finds it, tasks show gives the version, and a worker for it clears doctor', async ({ db, procs }) => {
  await register(db, ['q'], 1);
  const [task] = await enqueue(db, 'q', 'job', 1, { handler_version: 2 });
  const versions = async () => json<{ checks: Array<{ check: string; status: string; details: string[] }> }>(await cli(procs, db, ['doctor', '--json'])).checks.find((c) => c.check === 'versions');
  expect(await versions()).toMatchObject({ status: 'problem', details: [expect.stringMatching(/^queue q: job@2, 1 ready, the oldest enqueued \d{4}-/)] });
  expect((await cli(procs, db, ['tasks', 'show', task as string])).stdout).toMatch(new RegExp(`^task: +${task}  job@2 in queue q$`, 'm'));
  // The cause: no worker registers job@2. One that does clears it.
  await register(db, ['q'], 2, '00000000-0000-4000-8000-0000000000e2');
  expect(await versions()).toMatchObject({ status: 'ok' });
});

test('walkthrough: in a paused queue: queues shows it paused, tasks show says nothing in it is claimed until queues resume, and a cancel or the resume frees the tasks', async ({ db, procs }) => {
  await register(db, ['q']);
  // The queue exists (an enqueue or put_queue made it); an administrator pauses it with the CLI.
  await db.query(`select * from ripresa_v1.put_queue('q')`);
  expect((await cli(procs, db, ['queues', 'pause', 'q'])).code).toBe(0);
  const [first, second] = await enqueue(db, 'q', 'job', 2) as [string, string];
  expect(await claim(db, 'q', 'job', 2)).toEqual([]);
  expect(json<{ queues: Array<{ queue: string; paused: boolean }> }>(await cli(procs, db, ['queues', '--json'])).queues).toEqual([expect.objectContaining({ queue: 'q', paused: true })]);
  expect((await cli(procs, db, ['queues'])).stdout).toMatch(/^q +yes /m);
  expect((await cli(procs, db, ['tasks', 'show', first])).stdout).toMatch(new RegExp(`^queue: +q is paused: nothing in it is claimed until an administrator resumes it \\(\`ripresa queues resume q\`\\), or \`ripresa tasks cancel ${first}\`$`, 'm'));
  expect((await cli(procs, db, ['tasks', 'cancel', first])).stdout.trim()).toBe(`task ${first}: cancelled`);
  // The cause: the pause. An administrator resumes the queue with the CLI, and the other task is claimed.
  expect((await cli(procs, db, ['queues', 'resume', 'q'])).stdout.trim()).toBe('queue q: resumed: its tasks are claimed again\n  paused: true -> false');
  expect((await cli(procs, db, ['tasks', 'show', second])).stdout).not.toContain('is paused');
  expect((await claim(db, 'q', 'job', 1)).map((l) => l.task_id)).toEqual([second]);
});
