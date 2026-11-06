// The CLI's commands (E19, first slice), run as a process against test databases: what each one
// prints by default and with --json, and that its actions go through the engine's audited
// administrative functions.

import { expect, test } from '../../fixtures/index.ts';
import type { TestDb } from '../../fixtures/index.ts';
import { quoteIdent, withRoles, withScratch } from '../security/helpers.ts';
import { claim, cli, enqueue, json, stackTraceIn, WORKER_ID, withLoginRoles } from './helpers.ts';

/** Tasks in most states: 3 ready and 1 running in qa, 2 scheduled in qb, 1 failed, 1 quarantined. */
async function seed(db: TestDb): Promise<{ ready: string[]; failed: string; quarantined: string; running: string; scheduled: string[] }> {
  await db.query(`select ripresa_v1.register_worker($1, $2)`, [
    WORKER_ID, JSON.stringify({ queues: ['qa'], capabilities: [{ task: 'job', version: 1 }], sdk: 'e2e', host: 'test-host', pid: 4242 }),
  ]);
  const failing = await enqueue(db, 'qa', 'boom', 2);
  const leases = await claim(db, 'qa', 'boom', 2);
  const byId = new Map(leases.map((l) => [l.task_id, l]));
  const f = byId.get(failing[0] as string);
  const q = byId.get(failing[1] as string);
  await db.query(`select ripresa_v1.fail($1, $2, $3, '{"type": "Boom", "message": "it broke"}', false)`, [f?.task_id, f?.epoch, f?.lease_token]);
  await db.query(`select ripresa_v1.quarantine($1, $2, $3, '{"type": "undecodable_checkpoint", "message": "bad"}')`, [q?.task_id, q?.epoch, q?.lease_token]);
  const running = (await enqueue(db, 'qa', 'job', 1))[0] as string;
  await claim(db, 'qa', 'job', 1);
  const ready = await enqueue(db, 'qa', 'job', 3);
  const scheduled = await enqueue(db, 'qb', 'later', 2, { delay_ms: 3_600_000 });
  return { ready, failed: failing[0] as string, quarantined: failing[1] as string, running, scheduled };
}

test('status, queues and workers show the engine at a glance, by default and with --json', async ({ db, procs }) => {
  await seed(db);
  const status = await cli(procs, db, ['status', '--json']);
  expect(status.code, status.stderr).toBe(0);
  const doc = json<{ tasks: Record<string, { count: number; capped: boolean }>; queues: { count: number }; workers: { live: number }; count_cap: number; protocol: { cli: number } }>(status);
  expect(doc.tasks).toMatchObject({
    ready: { count: 3, capped: false }, running: { count: 1, capped: false }, scheduled: { count: 2, capped: false },
    failed: { count: 1, capped: false }, quarantined: { count: 1, capped: false }, finished: { count: 1, capped: false },
  });
  expect({ queues: doc.queues.count, live: doc.workers.live, cap: doc.count_cap, protocol: doc.protocol.cli }).toEqual({ queues: 2, live: 1, cap: 10_000, protocol: 1 });
  const human = await cli(procs, db, ['status']);
  expect(human.code).toBe(0);
  expect(human.stdout).toMatch(/ready\s+scheduled\s+running/);
  expect(human.stdout).toContain('counts stop at their cap ("10,000+")');

  const queues = await cli(procs, db, ['queues', '--json']);
  const q = json<{ queues: Array<{ queue: string; counts: Record<string, { count: number }>; retention_ms: number }>; next: string | null }>(queues);
  expect(q.queues.map((x) => [x.queue, x.counts.ready?.count, x.counts.scheduled?.count, x.counts.quarantined?.count])).toEqual([['qa', 3, 0, 1], ['qb', 0, 2, 0]]);
  expect(q.next).toBeNull();
  const firstPage = json<{ queues: Array<{ queue: string }>; next: string }>(await cli(procs, db, ['queues', '--json', '--limit', '1']));
  expect(firstPage.queues.map((x) => x.queue)).toEqual(['qa']);
  const second = json<{ queues: Array<{ queue: string }>; next: string | null }>(await cli(procs, db, ['queues', '--json', '--limit', '1', '--after', firstPage.next]));
  expect(second).toMatchObject({ queues: [{ queue: 'qb' }], next: null });
  expect((await cli(procs, db, ['queues'])).stdout).toMatch(/QUEUE\s+PAUSED\s+READY/);

  const workers = json<{ workers: Array<{ worker_id: string; live: boolean; running: number; host: string; capabilities: unknown }> }>(await cli(procs, db, ['workers', '--json']));
  expect(workers.workers).toEqual([expect.objectContaining({ worker_id: WORKER_ID, live: true, running: 1, host: 'test-host', capabilities: [{ task: 'job', version: 1 }] })]);
  // A worker not seen for longer than --live-ms is gone, and only --all lists it.
  await db.query("update ripresa.workers set last_seen_at = now() - interval '10 minutes'");
  expect(json<{ workers: unknown[] }>(await cli(procs, db, ['workers', '--json'])).workers).toEqual([]);
  expect(json<{ workers: Array<{ live: boolean }> }>(await cli(procs, db, ['workers', '--json', '--all'])).workers).toEqual([expect.objectContaining({ live: false })]);
  expect((await cli(procs, db, ['workers'])).stdout).toContain('no live worker');
});

test('tasks list filters by state, queue and task, and tasks show explains one task', async ({ db, procs }) => {
  const s = await seed(db);
  const failed = json<{ tasks: Array<{ task_id: string; state: string; error_type: string }>; next: unknown; scanned: number }>(
    await cli(procs, db, ['tasks', 'list', '--state', 'failed', '--json']));
  expect(failed).toMatchObject({ tasks: [{ task_id: s.failed, state: 'failed', error_type: 'Boom' }], next: null });
  const ready = json<{ tasks: Array<{ task_id: string }> }>(await cli(procs, db, ['tasks', 'list', '--state', 'ready', '--queue', 'qa', '--task', 'job', '--json']));
  // Claim order: these three share their claim rank, so by id.
  expect(ready.tasks.map((t) => t.task_id)).toEqual([...s.ready].sort());
  const all = json<{ tasks: Array<{ task_id: string }> }>(await cli(procs, db, ['tasks', 'list', '--json']));
  expect(all.tasks).toHaveLength(8);
  const human = await cli(procs, db, ['tasks', 'list', '--queue', 'qb']);
  expect(human.stdout).toMatch(/TASK ID\s+QUEUE\s+TASK\s+STATE/);
  expect(human.stdout.split('\n').filter((l) => l.includes('later@1'))).toHaveLength(2);

  const show = json<{ task: Record<string, unknown> & { attempts: Array<{ outcome: string; error_type: string }> } }>(await cli(procs, db, ['tasks', 'show', s.failed, '--json']));
  expect(show.task).toMatchObject({ task_id: s.failed, state: 'failed', queue: 'qa', task: 'boom', error: { type: 'Boom', message: 'it broke' }, payload_bytes: 2 });
  expect(show.task.attempts).toEqual([expect.objectContaining({ outcome: 'failed', error_type: 'Boom' })]);
  expect(show.task).not.toHaveProperty('payload');
  const shown = await cli(procs, db, ['tasks', 'show', s.running]);
  expect(shown.code).toBe(0);
  expect(shown.stdout).toMatch(/state:\s+running/);
  expect(shown.stdout).toMatch(new RegExp(`worker:\\s+${WORKER_ID}, lease until`));
  expect(shown.stdout).toContain('2 bytes (not shown)');
});

test('tasks cancel and resume act through the audited functions, as an administrator only', async ({ db, procs }) => {
  const s = await seed(db);
  await withLoginRoles(db, { admin: ['administrator'], watcher: ['observer'] }, async (urls, roles) => {
    const denied = await cli(procs, null, ['tasks', 'cancel', s.ready[0] as string], { url: urls.watcher as string });
    expect(denied.code).toBe(5);
    expect(denied.stderr).toContain('permission denied');
    expect(denied.stderr).toContain(`configure_grants('{"observer": ["${roles.watcher}"]}')`);
    expect(stackTraceIn(denied.stderr)).toBeNull();

    const admin = { url: urls.admin as string };
    const cancelled = await cli(procs, null, ['tasks', 'cancel', s.ready[0] as string, '--reason', 'wrong order', '--on-behalf-of', 'alice', '--json'], admin);
    expect({ code: cancelled.code, out: json(cancelled) }).toEqual({ code: 0, out: { task_id: s.ready[0], status: 'cancelled' } });
    const requested = await cli(procs, null, ['tasks', 'cancel', s.running], admin);
    expect(requested.code).toBe(0);
    expect(requested.stdout).toContain('cancellation requested');
    const again = await cli(procs, null, ['tasks', 'cancel', s.failed], admin);
    expect({ code: again.code, out: again.stdout.trim() }).toEqual({ code: 7, out: `task ${s.failed}: already finished: nothing to cancel` });

    const resumed = await cli(procs, null, ['tasks', 'resume', s.quarantined, '--on-behalf-of', 'bob'], admin);
    expect(resumed.code, resumed.stderr).toBe(0);
    expect(resumed.stdout).toContain('resumed');
    const notResumable = await cli(procs, null, ['tasks', 'resume', s.ready[1] as string, '--json'], admin);
    expect({ code: notResumable.code, out: json(notResumable) }).toEqual({ code: 7, out: { task_id: s.ready[1], status: 'not_resumable', state: 'ready' } });
    expect((await cli(procs, null, ['tasks', 'resume', s.ready[1] as string], admin)).stdout).toContain('not resumable: it is ready');

    const audit = await db.query<{ actor: string; on_behalf_of: string | null; action: string; task_id: string; reason: string | null }>(
      "select actor, on_behalf_of, action, task_id, details ->> 'reason' as reason from ripresa.audit where action in ('cancel', 'resume') order by at, id");
    expect(audit).toEqual([
      { actor: roles.admin, on_behalf_of: 'alice', action: 'cancel', task_id: s.ready[0], reason: 'wrong order' },
      { actor: roles.admin, on_behalf_of: expect.any(String), action: 'cancel', task_id: s.running, reason: null },
      { actor: roles.admin, on_behalf_of: 'bob', action: 'resume', task_id: s.quarantined, reason: null },
    ]);
    // The detail shows who acted.
    const detail = json<{ task: { audit: Array<{ action: string; actor: string; on_behalf_of: string }> } }>(await cli(procs, null, ['tasks', 'show', s.ready[0] as string, '--json'], admin));
    expect(detail.task.audit).toEqual([expect.objectContaining({ action: 'cancel', actor: roles.admin, on_behalf_of: 'alice' })]);
  });
});

test('tasks show gives a result to the observer and producer roles and its size to an administrator alone; errors and audit entries to both', async ({ db, procs }) => {
  // Decided (contract, "Operator reads (E19)"): operators act on tasks without reading the data in
  // them; SDK errors carry no values.
  await db.query(`select ripresa_v1.register_worker($1, '{"queues": ["qa"], "capabilities": [{"task": "job", "version": 1}]}')`, [WORKER_ID]);
  const [done, broken, dropped] = (await enqueue(db, 'qa', 'job', 3)) as [string, string, string];
  await db.query(`select ripresa_v1.cancel($1, '{"reason": "a duplicate", "on_behalf_of": "alice"}')`, [dropped]);
  const leases = new Map((await claim(db, 'qa', 'job', 2)).map((l) => [l.task_id, l]));
  const d = leases.get(done);
  const b = leases.get(broken);
  await db.query(`select ripresa_v1.complete($1, $2, $3, '{"answer": 42}')`, [d?.task_id, d?.epoch, d?.lease_token]);
  await db.query(`select ripresa_v1.fail($1, $2, $3, '{"type": "Boom", "message": "it broke"}', false)`, [b?.task_id, b?.epoch, b?.lease_token]);
  await withLoginRoles(db, { watcher: ['observer'], admin: ['administrator'], both: ['observer', 'administrator'], maker: ['producer', 'administrator'] }, async (urls, roles) => {
    const show = async (who: string, id: string): Promise<Record<string, unknown>> => {
      const run = await cli(procs, null, ['tasks', 'show', id, '--json'], { url: urls[who] as string });
      expect(run.code, run.stderr).toBe(0);
      return json<{ task: Record<string, unknown> }>(run).task;
    };
    const seen: Record<string, unknown> = {};
    for (const who of ['watcher', 'admin', 'both', 'maker']) {
      const task = await show(who, done);
      seen[who] = { result: 'result' in task ? task.result : '(absent)', result_bytes: task.result_bytes };
    }
    expect(seen).toEqual({
      watcher: { result: { answer: 42 }, result_bytes: 14 },
      admin: { result: '(absent)', result_bytes: 14 },
      both: { result: { answer: 42 }, result_bytes: 14 },
      maker: { result: { answer: 42 }, result_bytes: 14 },
    });
    for (const who of ['watcher', 'admin']) {
      expect((await show(who, broken)).error, who).toEqual({ type: 'Boom', message: 'it broke' });
      expect((await show(who, dropped)).audit, who).toEqual([
        expect.objectContaining({ action: 'cancel', on_behalf_of: 'alice', details: expect.objectContaining({ reason: 'a duplicate' }) }),
      ]);
    }
    const asAdmin = await cli(procs, null, ['tasks', 'show', done], { url: urls.admin as string });
    expect(asAdmin.stdout).toMatch(/result:\s+14 bytes \(not shown: the observer or producer role shows results\)/);
    expect(asAdmin.stdout).not.toContain('answer');
    expect((await cli(procs, null, ['tasks', 'show', done], { url: urls.watcher as string })).stdout).toMatch(/result:\s+\{"answer":42\}/);
    // Judged by the session's user (CLI review 2, follow-up): a session that may read results and
    // sets its role to an administrator alone still gets them, as a UI switching roles per user would.
    const s = await db.session();
    await s.query(`set role ${quoteIdent(roles.admin as string)}`);
    const switched = (await s.query<{ t: { result?: unknown } }>('select ripresa_v1.task_detail($1) as t', [done])).rows[0]?.t;
    await s.query('reset role');
    expect(switched?.result).toEqual({ answer: 42 });
  });
});

test('schedules: list, show, preview, and pause and resume as an audited administrator', async ({ db, procs }) => {
  await db.query(`select * from ripresa_v1.put_schedule('nightly', '{"cron": "0 3 * * *", "time_zone": "Europe/Rome", "queue": "qa", "task": "report"}')`);
  await db.query(`select * from ripresa_v1.put_schedule('pulse', '{"every_ms": 60000, "queue": "qa", "task": "ping"}')`);
  const list = json<{ schedules: Array<{ name: string; state: string }>; next: string | null }>(await cli(procs, db, ['schedules', '--json']));
  expect(list).toMatchObject({ schedules: [{ name: 'nightly', state: 'active' }, { name: 'pulse', state: 'active' }], next: null });
  expect(json<{ schedules: unknown[] }>(await cli(procs, db, ['schedules', 'list', '--json', '--limit', '1'])).schedules).toHaveLength(1);
  const human = await cli(procs, db, ['schedules']);
  expect(human.stdout).toMatch(/nightly\s+active\s+cron 0 3 \* \* \* Europe\/Rome\s+qa\/report/);

  const show = json<{ schedule: { name: string }; next_fire_times: Array<{ fire_at: string; local_time: string }> }>(await cli(procs, db, ['schedules', 'show', 'nightly', '--json']));
  expect(show.schedule.name).toBe('nightly');
  expect(show.next_fire_times).toHaveLength(5);
  expect(show.next_fire_times.every((f) => /T03:00:00(\.\d+)?\+0[12]:00$/.test(f.local_time))).toBe(true);
  const preview = json<{ fire_times: unknown[] }>(await cli(procs, db, ['schedules', 'preview', 'pulse', '--count', '3', '--json']));
  expect(preview.fire_times).toHaveLength(3);
  const spec = json<{ fire_times: Array<{ local_time: string }> }>(await cli(procs, db, ['schedules', 'preview', '--spec', '{"cron": "30 9 * * 1-5", "time_zone": "UTC"}', '--count', '2', '--json']));
  expect(spec.fire_times.map((f) => f.local_time.slice(11, 16))).toEqual(['09:30', '09:30']);

  await withLoginRoles(db, { ops: ['administrator'] }, async (urls, roles) => {
    const paused = await cli(procs, null, ['schedules', 'pause', 'nightly', '--reason', 'maintenance'], { url: urls.ops as string });
    expect({ code: paused.code, out: paused.stdout.trim() }).toEqual({ code: 0, out: 'schedule nightly: paused: nothing fires until it is resumed' });
    expect((await cli(procs, null, ['schedules', 'pause', 'nightly', '--json'], { url: urls.ops as string })).stdout).toContain('"already_paused"');
    expect((await cli(procs, null, ['schedules', 'resume', 'nightly'], { url: urls.ops as string })).code).toBe(0);
    const audit = await db.query<{ actor: string; action: string }>("select actor, action from ripresa.audit where action in ('pause_schedule', 'resume_schedule') order by at, id");
    expect(audit).toEqual([{ actor: roles.ops, action: 'pause_schedule' }, { actor: roles.ops, action: 'resume_schedule' }]);
  });
  const missing = await cli(procs, db, ['schedules', 'show', 'nope']);
  expect({ code: missing.code, err: missing.stderr }).toEqual({ code: 6, err: expect.stringContaining('no schedule "nope"') });
});

test('schedules list carries no values: a schedule\'s payload, headers and error message stay with schedules show (CLI review 2, N1)', async ({ db, procs }) => {
  await db.query(`select * from ripresa_v1.put_schedule('rv-sched', '{"cron": "0 * * * *", "queue": "f4", "task": "job", "payload": {"card": "4111-1111"}, "options": {"headers": {"x-user": "alice@example.com"}, "priority": 5}, "overlap": "skip"}')`);
  await db.query(`update ripresa.schedules set state = 'quarantined',
    error = '{"type": "maintenance_error", "job": "schedules", "sqlstate": "23514", "message": "failing row contains (4111-1111)"}' where name = 'rv-sched'`);
  const secrets = ['4111-1111', 'card', 'alice@example.com', 'x-user', 'headers', 'failing row'];
  const leaks = (doc: unknown) => secrets.filter((s) => JSON.stringify(doc).includes(s));
  // The review's reproduction, the function itself: the page names none of them anywhere.
  const page = (await db.query<{ page: { schedules: Array<Record<string, unknown>> } }>('select ripresa_v1.list_schedules(null, 5) as page'))[0]?.page;
  expect(leaks(page)).toEqual([]);
  // Its timing, policies and options, the payload's size and the error's type.
  expect(page?.schedules).toEqual([expect.objectContaining({
    name: 'rv-sched', state: 'quarantined', payload_bytes: 21, error_type: 'maintenance_error',
    spec: { cron: '0 * * * *', time_zone: 'UTC', queue: 'f4', task: 'job', options: { priority: 5 }, missed: 'latest', grace_ms: 60_000, overlap: 'skip' },
  })]);
  expect(page?.schedules[0]).not.toHaveProperty('error');
  await withLoginRoles(db, { ops: ['administrator'] }, async (urls) => {
    const asAdmin = { url: urls.ops as string };
    const list = await cli(procs, null, ['schedules', '--json'], asAdmin);
    expect({ code: list.code, leaks: leaks(json(list)), stderr: list.stderr }).toEqual({ code: 0, leaks: [], stderr: '' });
    const table = await cli(procs, null, ['schedules', 'list'], asAdmin);
    expect({ code: table.code, leaks: leaks(table.stdout) }).toEqual({ code: 0, leaks: [] });
    expect(table.stdout).toMatch(/rv-sched\s+quarantined\s+cron 0 \* \* \* \* UTC\s+f4\/job/);
    // The whole spec stays with schedule(name), which shows administrators the payload and headers.
    const show = json<{ schedule: { spec: { payload: unknown; options: { headers: unknown } }; error: { message: string } } }>(
      await cli(procs, null, ['schedules', 'show', 'rv-sched', '--json'], asAdmin));
    expect(show.schedule.spec.payload).toEqual({ card: '4111-1111' });
    expect(show.schedule.spec.options.headers).toEqual({ 'x-user': 'alice@example.com' });
    expect(show.schedule.error.message).toContain('4111-1111');
  });
});

test('migrate installs into an empty database, lists what it would run with --dry-run, finds nothing to run on an engine it installed, and refuses a partial one', async ({ procs }) => {
  await withScratch(async (scratch) => {
    const url = scratch.directUrl;
    const dry = await cli(procs, null, ['migrate', '--dry-run', '--json'], { url });
    expect(dry.code, dry.stderr).toBe(0);
    const plan = json<{ dry_run: boolean; plan: { action: string; steps: Array<{ id: string }> }; result: null }>(dry);
    expect(plan).toMatchObject({ dry_run: true, plan: { action: 'install' }, result: null });
    expect(plan.plan.steps[0]?.id).toBe('000_schemas.sql');
    expect(plan.plan.steps.at(-1)?.id).toBe('990_finish.sql');
    const s = await scratch.session();
    expect((await s.query("select to_regnamespace('ripresa') as n")).rows).toEqual([{ n: null }]);
    const human = await cli(procs, null, ['migrate', '--dry-run'], { url });
    expect(human.stdout).toMatch(/^would install the Ripresa engine/);
    expect(human.stdout).toContain('  run sql/ripresa/930_reads_tasks.sql');
    expect(human.stdout).toContain('nothing was changed (--dry-run)');

    // A role that may not create schemas here can't install: exit 5, and who can.
    await withRoles(scratch, ['installer'], async (roles) => {
      await s.query(`alter role "${roles.installer}" login password 'secret'`);
      const as = new URL(url);
      as.username = roles.installer as string;
      as.password = 'secret';
      const denied = await cli(procs, null, ['migrate'], { url: as.toString() });
      expect({ code: denied.code, stack: stackTraceIn(denied.stderr) }).toEqual({ code: 5, stack: null });
      expect(denied.stderr).toMatch(/^ripresa: can't install into .*: sql\/ripresa\/000_schemas\.sql: permission denied for database .* \(rolled back\)\n {2}fix: run migrate as a role that may create schemas/);
    });

    const installed = await cli(procs, null, ['migrate'], { url });
    expect(installed.code, installed.stderr).toBe(0);
    expect(installed.stdout).toMatch(/^installed the Ripresa engine/);
    expect((await s.query('select test_install, source_hash is not null as hashed from ripresa.installation')).rows).toEqual([{ test_install: false, hashed: true }]);
    const again = json<{ plan: { action: string }; result: { action: string } }>(await cli(procs, null, ['migrate', '--json'], { url }));
    expect({ plan: again.plan.action, result: again.result.action }).toEqual({ plan: 'migrate', result: 'none' });
    expect((await cli(procs, null, ['status'], { url })).code).toBe(0);

    // A partial install is refused, with a fix, dry run or not.
    await s.query('drop function ripresa_v1.list_tasks(text, text, text, jsonb, integer, jsonb)');
    for (const args of [['migrate'], ['migrate', '--dry-run']]) {
      const refused = await cli(procs, null, args, { url });
      expect({ code: refused.code, stack: stackTraceIn(refused.stderr) }).toEqual({ code: 4, stack: null });
      expect(refused.stderr).toContain('lacks ripresa_v1.list_tasks');
      expect(refused.stderr).toContain('fix: ');
    }
  });
});

test('help: the commands, a group\'s, and one command\'s flags and exit codes', async ({ procs }) => {
  const all = await cli(procs, null, ['help'], { url: null });
  expect(all.code).toBe(0);
  for (const name of ['doctor', 'status', 'queues', 'queues pause', 'queues resume', 'queues set', 'workers', 'tasks list', 'tasks show', 'tasks find', 'tasks cancel', 'tasks resume', 'tasks rerun', 'schedules', 'schedules show',
    'schedules pause', 'schedules resume', 'schedules preview', 'migrate', 'version']) {
    expect(all.stdout).toMatch(new RegExp(`^  ${name}\\s{2,}\\S`, 'm'));
  }
  expect(all.stdout).toContain('exit status: 0 ok · 1 doctor found a problem · 2 usage · 3 connection');
  const group = await cli(procs, null, ['tasks', '--help'], { url: null });
  expect({ code: group.code, lines: group.stdout.split('\n').filter((l) => /^ {2}tasks /.test(l)).length }).toEqual({ code: 0, lines: 6 });
  const one = await cli(procs, null, ['tasks', 'list', '--help'], { url: null });
  expect(one.code).toBe(0);
  expect(one.stdout).toMatch(/^usage: ripresa tasks list \[--queue <queue>\] \[--state <state>\] \[--task <name>\] \[--parent <task-id>\] \[--worker <worker-id>\] \[--error-type <type>\] \[--version <n>\] \[--enqueued-after <time>\] \[--enqueued-before <time>\] \[--limit <n>\] \[--after <cursor>\]/);
  expect(one.stdout).toContain('Order: without --state, newest first');
  const bare = await cli(procs, null, [], { url: null });
  expect({ code: bare.code, usage: bare.stdout.startsWith('usage: ripresa <command>') }).toEqual({ code: 2, usage: true });
});

test('version works without a database, and names the server with one', async ({ db, procs }) => {
  const offline = await cli(procs, null, ['version', '--json'], { url: null });
  expect(offline.code).toBe(0);
  expect(json(offline)).toMatchObject({ cli: expect.any(String), protocol: 1, engine_sources: expect.stringMatching(/^[0-9a-f]{16}$/), engine_files: expect.any(Number) });
  const online = json<{ server: { version: string; engine_protocols: number[] } }>(await cli(procs, db, ['version', '--json']));
  expect(online.server.engine_protocols).toEqual([1, 1]);
  expect((await cli(procs, null, ['version'], { url: null })).stdout).toMatch(/^ripresa \S+ \(protocol 1, TypeScript SDK/);
});
