// `ripresa tasks cancel|resume` by filter (CLI slice 6, item 12): without a task id, tasks list's
// filters select the tasks; a run lists up to 1,000 of them through list_tasks, then calls cancel or
// resume once per task, each audited with --on-behalf-of and --reason, and prints the cursor to go
// on from. --dry-run acts on none; more than one task needs --yes, refused (exit 2) before any
// call; none matching is exit 6. Before this item (441a1b6) a task id was required (exit 2).

import { expect, test } from '../../fixtures/index.ts';
import type { TestDb } from '../../fixtures/index.ts';
import { claim, cli, json, WORKER_ID, withLoginRoles } from './helpers.ts';

interface Run { action: string; dry_run: boolean; tasks: Array<{ task_id: string; state: string; status?: string }>; counts: Record<string, number>; next: string | null }

async function enqueueMany(db: TestDb, queue: string, n: number): Promise<string[]> {
  const ids: string[] = [];
  for (let done = 0; done < n; done += 1000) {
    const items = Array.from({ length: Math.min(1000, n - done) }, () => ({ queue, task: 'job', payload: {} }));
    ids.push(...(await db.query<{ task_id: string }>('select task_id from ripresa_v1.enqueue_many($1::jsonb)', [JSON.stringify(items)])).map((r) => r.task_id));
  }
  return ids;
}

const counts = async (db: TestDb, queue: string) => Object.fromEntries((await db.query<{ state: string; n: number }>(
  'select state, count(*)::int as n from ripresa_test.tasks where queue = $1 group by state', [queue])).map((r) => [r.state, r.n]));

test('tasks cancel by filter: a dry run lists and changes nothing, more than one task needs --yes, and a run cancels at most 1,000, each call audited, printing the cursor the next run goes on from (CLI slice 6, item 12)', { timeout: 180_000 }, async ({ db, procs }) => {
  await enqueueMany(db, 'bulk', 1_005);
  await enqueueMany(db, 'other', 2);
  const [one] = await enqueueMany(db, 'single', 1);
  await withLoginRoles(db, { admin: ['administrator'] }, async (urls, roles) => {
    const admin = { url: urls.admin as string };
    const select = ['--queue', 'bulk', '--state', 'ready'];
    // A dry run: the first 1,000, and the cursor; nothing changes.
    const dry = json<Run>(await cli(procs, null, ['tasks', 'cancel', ...select, '--dry-run', '--json'], admin));
    expect({ dry: dry.dry_run, n: dry.tasks.length, next: dry.next !== null, counts: dry.counts }).toEqual({ dry: true, n: 1_000, next: true, counts: {} });
    expect(await counts(db, 'bulk')).toEqual({ ready: 1_005 });
    // Without --yes: refused before any call.
    const refused = await cli(procs, null, ['tasks', 'cancel', ...select], admin);
    expect({ code: refused.code, error: refused.stderr.split('\n')[0] }).toEqual({
      code: 2, error: 'ripresa: 1,000+ tasks match, and `ripresa tasks cancel` acts on more than one only with --yes: nothing was done',
    });
    expect(await counts(db, 'bulk')).toEqual({ ready: 1_005 });
    // With --yes: 1,000 cancelled, each audited, and the cursor; the next run the last 5.
    const first = await cli(procs, null, ['tasks', 'cancel', ...select, '--yes', '--reason', 'a bad deploy', '--on-behalf-of', 'alice'], admin);
    expect(first.code, first.stderr).toBe(0);
    expect(first.stdout).toContain('cancel: 1,000 cancelled');
    const more = /^more: (ripresa tasks cancel .*)$/m.exec(first.stdout)?.[1] as string;
    expect(more).toMatch(/^ripresa tasks cancel --queue bulk --state ready --reason 'a bad deploy' --on-behalf-of alice --yes --after \S+$/);
    const cursor = /--after (\S+)$/.exec(more)?.[1] as string;
    const second = json<Run>(await cli(procs, null, ['tasks', 'cancel', ...select, '--yes', '--reason', 'a bad deploy', '--on-behalf-of', 'alice', '--after', cursor, '--json'], admin));
    expect({ n: second.tasks.length, counts: second.counts, next: second.next }).toEqual({ n: 5, counts: { cancelled: 5 }, next: null });
    expect(await counts(db, 'bulk')).toEqual({ cancelled: 1_005 });
    expect(await db.query("select count(*)::int as n, min(actor) as actor, min(on_behalf_of) as who, min(details ->> 'reason') as reason from ripresa.audit where action = 'cancel'"))
      .toEqual([{ n: 1_005, actor: roles.admin, who: 'alice', reason: 'a bad deploy' }]);
    // Nothing matches now: exit 6. One task needs no --yes.
    const none = await cli(procs, null, ['tasks', 'cancel', ...select], admin);
    expect({ code: none.code, error: none.stderr.split('\n')[0] }).toEqual({ code: 6, error: 'ripresa: no tasks match' });
    const single = json<Run>(await cli(procs, null, ['tasks', 'cancel', '--queue', 'single', '--json'], admin));
    expect({ tasks: single.tasks, counts: single.counts }).toEqual({ tasks: [{ task_id: one, state: 'ready', status: 'cancelled' }], counts: { cancelled: 1 } });
    // The other queue's tasks were never selected.
    expect(await counts(db, 'other')).toEqual({ ready: 2 });
  });
});

test('tasks resume by filter resumes the quarantined tasks of an error type, each audited; a task id with filters, and no id and no filter, are refused (CLI slice 6, item 12)', async ({ db, procs }) => {
  await db.query('select ripresa_v1.register_worker($1, $2)', [WORKER_ID, JSON.stringify({ queues: ['rq'], capabilities: [{ task: 'job', version: 1 }] })]);
  await enqueueMany(db, 'rq', 3);
  const leases = await claim(db, 'rq', 'job', 3);
  for (const [i, l] of leases.entries()) {
    await db.query('select ripresa_v1.quarantine($1, $2, $3, $4::jsonb)', [l.task_id, l.epoch, l.lease_token, JSON.stringify({ type: i < 2 ? 'undecodable_checkpoint' : 'other', message: 'x' })]);
  }
  await withLoginRoles(db, { admin: ['administrator'] }, async (urls) => {
    const admin = { url: urls.admin as string };
    const run = json<Run>(await cli(procs, null, ['tasks', 'resume', '--state', 'quarantined', '--error-type', 'undecodable_checkpoint', '--yes', '--json'], admin));
    expect({ counts: run.counts, n: run.tasks.length, next: run.next }).toEqual({ counts: { resumed: 2 }, n: 2, next: null });
    expect(await counts(db, 'rq')).toEqual({ ready: 2, quarantined: 1 });
    expect(await db.query("select count(*)::int as n from ripresa.audit where action = 'resume'")).toEqual([{ n: 2 }]);
    const both = await cli(procs, null, ['tasks', 'resume', leases[2]?.task_id as string, '--state', 'quarantined'], admin);
    expect({ code: both.code, error: both.stderr.split('\n')[0] }).toEqual({ code: 2, error: 'ripresa: `ripresa tasks resume <task-id>` acts on that task alone, so --state has nothing to select' });
    const neither = await cli(procs, null, ['tasks', 'resume'], admin);
    expect({ code: neither.code, error: neither.stderr.split('\n')[0] }).toEqual({ code: 2, error: 'ripresa: `ripresa tasks resume` needs a task id, or filters to select tasks (--queue, --state, --task, --parent, ...)' });
  });
});
