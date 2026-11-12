// `ripresa doctor` against a seeded broken setup for each check that a test database can have:
// each problem is found, with its own fix, never with a stack trace. Not seeded: a PostgreSQL
// version outside 15 to 18 (the suite runs on 15 to 18 only, where the check must say ok).

import { ADMIN_URL, POOLER_URL } from '../../fixtures/db.ts';
import { expect, test } from '../../fixtures/index.ts';
import type { Processes, TestDb } from '../../fixtures/index.ts';
import { T0 } from '../claims/helpers.ts';
import { quoteIdent, withScratch } from '../security/helpers.ts';
import { claim, cli, enqueue, json, stackTraceIn, WORKER_ID, withLoginRoles } from './helpers.ts';
import { startTransactionPooler } from './pooler.ts';

interface Check {
  check: string;
  status: 'ok' | 'warn' | 'problem' | 'skip';
  summary: string;
  details: string[];
  fix?: string;
}

interface Report {
  checks: Check[];
  problems: number;
  warnings: number;
}

/** doctor --json, its exit code, and its human rendering, which must agree. */
async function doctor(procs: Processes, url: string, env: Record<string, string> = {}): Promise<{ code: number | null; report: Report; by: Record<string, Check>; text: string }> {
  const run = await cli(procs, null, ['doctor', '--json'], { url, env });
  const human = await cli(procs, null, ['doctor'], { url, env });
  for (const r of [run, human]) expect(stackTraceIn(r.stdout + r.stderr), r.stdout + r.stderr).toBeNull();
  const report = json<Report>(run);
  expect(human.code).toBe(run.code);
  for (const c of report.checks.filter((x) => x.status === 'problem')) {
    expect(c.fix, c.check).toEqual(expect.any(String));
    expect(human.stdout).toMatch(new RegExp(`^PROBLEM\\s+${c.check}\\s`, 'm'));
  }
  expect(run.code).toBe(report.problems > 0 ? 1 : 0);
  return { code: run.code, report, by: Object.fromEntries(report.checks.map((c) => [c.check, c])), text: human.stdout };
}

const statuses = (by: Record<string, Check>) => Object.fromEntries(Object.entries(by).map(([k, v]) => [k, v.status]));

test('a healthy engine: every check ok, the superuser connection a warning', async ({ db, procs }) => {
  const { code, by, text } = await doctor(procs, db.directUrl);
  expect(code).toBe(0);
  expect(statuses(by)).toEqual({
    postgres: 'ok', engine: 'ok', privileges: 'warn', schema: 'ok', listen: 'ok', pooler: 'ok', tick: 'ok', quarantine: 'ok', versions: 'ok', workers: 'ok', retention: 'ok',
  });
  expect(by.postgres?.summary).toMatch(/^PostgreSQL 1[5-8]\.\S* .*\(15 to 18 supported\)$/);
  expect(by.engine?.summary).toMatch(/^installed, protocols 1 to 1 \(this CLI speaks 1\)/);
  expect(text).toMatch(/\nno problems, 1 warning\n?$/);
});

test('no engine, a partial one, and one of another protocol are each found, with a fix', async ({ db, procs }) => {
  await withScratch(async (scratch) => {
    const empty = await doctor(procs, scratch.directUrl);
    expect(empty.by.engine).toMatchObject({ status: 'problem', summary: 'no Ripresa engine in this database', fix: expect.stringContaining('ripresa migrate') });
    expect(statuses(empty.by)).toMatchObject({ tick: 'skip', quarantine: 'skip', versions: 'skip', retention: 'skip' });
  });
  await db.query('drop function ripresa_v1.ready_versions(integer, integer, jsonb)');
  const partial = await doctor(procs, db.directUrl);
  expect(partial.by.engine).toMatchObject({ status: 'problem', summary: expect.stringContaining('lacks functions this CLI and the SDKs call: ripresa_v1.ready_versions') });
  expect(partial.code).toBe(1);
  await db.query(`create or replace function ripresa_v1.protocol_range() returns table (min int, max int)
                  language sql stable security definer set search_path = pg_catalog, ripresa, pg_temp as $$ select 2, 2 $$`);
  const other = await doctor(procs, db.directUrl);
  expect(other.by.engine).toMatchObject({ status: 'problem', summary: expect.stringContaining('this installation speaks protocols 2 to 2, not 1'), fix: expect.stringContaining('release') });
  await db.query('drop schema ripresa_v1 cascade');
  expect((await doctor(procs, db.directUrl)).by.engine).toMatchObject({ status: 'problem', summary: expect.stringContaining('only one of the ripresa and ripresa_v1 schemas') });
});

test('the connecting role against the role map: unmapped, drifted, producer only, observer', async ({ db, procs }) => {
  await withLoginRoles(db, { nobody: [], drift: ['observer'], app: ['producer'], watcher: ['observer'] }, async (urls, roles) => {
    const nobody = await doctor(procs, urls.nobody as string);
    expect(nobody.by.privileges).toMatchObject({
      status: 'problem', summary: `role ${roles.nobody} can use nothing in ripresa_v1: it isn't mapped to any Ripresa role`,
      fix: expect.stringContaining(`configure_grants('{"observer": ["${roles.nobody}"]}')`),
    });
    expect(statuses(nobody.by)).toMatchObject({ engine: 'skip', tick: 'skip', quarantine: 'skip' });

    await db.query(`revoke execute on function ripresa_v1.list_tasks(text, text, text, jsonb, integer, jsonb) from "${roles.drift}"`);
    const drift = await doctor(procs, urls.drift as string);
    expect(drift.by.privileges).toMatchObject({
      status: 'problem', summary: `role ${roles.drift} lacks 1 function(s) its Ripresa roles give it`,
      details: ['mapped to: observer', 'observer: ripresa_v1.list_tasks(text,text,text,jsonb,integer,jsonb)'],
      fix: expect.stringContaining("configure_grants('{}')"),
    });

    const app = await doctor(procs, urls.app as string);
    expect(app.by.privileges).toMatchObject({ status: 'warn', summary: expect.stringContaining('need observer or administrator') });
    expect(app.by.quarantine?.status).toBe('skip');

    const watcher = await doctor(procs, urls.watcher as string);
    expect(watcher.by.privileges).toMatchObject({ status: 'ok', details: ['mapped to: observer', expect.stringContaining('need administrator')] });
    expect(statuses(watcher.by)).toMatchObject({ engine: 'ok', tick: 'ok', quarantine: 'ok', versions: 'ok', retention: 'ok' });
    expect(watcher.code).toBe(0);
  });
});

test('a mapped role dropped before configure_grants forgets it: every caller\'s own answer stays right, and the owner is told to re-run configure_grants', async ({ db, procs }) => {
  // CLI review 1, F8: the mapping keeps a dropped role's name until configure_grants runs again.
  await withLoginRoles(db, { watcher: ['observer'], gone: ['observer'] }, async (urls, roles) => {
    await db.query(`drop owned by ${quoteIdent(roles.gone as string)}`);
    await db.query(`drop role ${quoteIdent(roles.gone as string)}`);
    const watcher = await doctor(procs, urls.watcher as string);
    expect(watcher.by.privileges).toMatchObject({ status: 'ok', details: ['mapped to: observer', expect.stringContaining('need administrator')] });
    expect(watcher.code).toBe(0);

    // db.directUrl is a superuser's, which can read the mapping as the owner can.
    const owner = await doctor(procs, db.directUrl);
    expect(owner.by.privileges).toMatchObject({
      status: 'problem', summary: `the role mapping names a role that no longer exists: ${roles.gone}`,
      details: [`observer: ${roles.gone} (dropped)`, expect.stringContaining('which can call everything')],
      fix: expect.stringContaining("configure_grants('{}'), which forgets dropped roles"),
    });
    expect(owner.code).toBe(1);
    await db.query("select * from ripresa_v1.configure_grants('{}')");
    expect((await doctor(procs, db.directUrl)).by.privileges?.status).toBe('warn');
  });
});

/** A session on the database's virtual clock. */
async function at(db: TestDb, instant: string) {
  const s = await db.session();
  await s.query("select set_config('ripresa.fake_now', $1, false)", [instant]);
  return s;
}

test('tick not being called: its jobs fall behind, and doctor says by how much', async ({ db, procs }) => {
  const s = await at(db, T0);
  await s.query(`select ripresa_v1.enqueue('q', 'job', '{}', '{"delay_ms": 60000}')`);
  const late = await doctor(procs, db.directUrl, { PGOPTIONS: '-c ripresa.fake_now=2030-01-01T00:10:00Z' });
  expect(late.by.tick).toMatchObject({
    status: 'problem', summary: "tick isn't being called, or not often enough: its promote job is 9 min behind",
    details: [expect.stringMatching(/^promote: scheduled task \S+, due 2030-01-01 00:01:00Z, 9 min ago$/)],
    fix: expect.stringContaining('ripresa_v1.tick()'),
  });
  // A once-a-minute cron leaves its jobs up to a minute behind: unhealthy, since the contract says to
  // call tick at least once a second, and the fix says so (decided after CLI review 1).
  const cron = await doctor(procs, db.directUrl, { PGOPTIONS: '-c ripresa.fake_now=2030-01-01T00:01:45Z' });
  expect(cron.by.tick).toMatchObject({
    status: 'problem', summary: expect.stringContaining('its promote job is 45 s behind'),
    fix: expect.stringContaining("the contract says to call tick at least once a second (section 6, item 4), so a once-a-minute cron isn't enough"),
  });
  // On time, the same task is no problem.
  expect((await doctor(procs, db.directUrl, { PGOPTIONS: '-c ripresa.fake_now=2030-01-01T00:01:10Z' })).by.tick?.status).toBe('ok');
});

test('quarantined tasks, ready versions no live worker serves, and retention, each with a fix', async ({ db, procs }) => {
  const [poisoned] = await enqueue(db, 'q', 'job', 1);
  const [lease] = await claim(db, 'q', 'job', 1);
  await db.query(`select ripresa_v1.quarantine($1, $2, $3, '{"type": "undecodable_checkpoint", "message": "bad"}')`, [lease?.task_id, lease?.epoch, lease?.lease_token]);
  await db.query(`select ripresa_v1.register_worker($1, '{"queues": ["q"], "capabilities": [{"task": "job", "version": 1}]}')`, [WORKER_ID]);
  await enqueue(db, 'q', 'job', 2, { handler_version: 2 });
  // E11: the check reads the version inventory, so a version with only scheduled (or sleeping, or
  // waiting) tasks and no worker is stranded too, not only one with ready tasks.
  await enqueue(db, 'q', 'job', 1, { handler_version: 3, delay_ms: 3_600_000 });
  await db.query(`select * from ripresa_v1.put_queue('fleeting', '{"retention_ms": 0}')`);
  const r = await doctor(procs, db.directUrl);
  expect(r.by.quarantine).toMatchObject({
    status: 'problem', summary: '1 quarantined task(s): an operator must look at them',
    details: [`task ${poisoned} (job@1 in q): ripresa tasks show ${poisoned}`], fix: expect.stringContaining('ripresa tasks resume <id>'),
  });
  expect(r.by.versions).toMatchObject({
    status: 'problem', summary: '2 version(s) have live tasks and no live worker to run them',
    details: [expect.stringMatching(/^queue q: job@2, 2 ready, the oldest enqueued \d{4}-/), expect.stringMatching(/^queue q: job@3, 1 scheduled, the oldest enqueued \d{4}-/)],
    fix: expect.stringContaining('ripresa workers'),
  });
  expect(r.by.retention).toMatchObject({ status: 'warn', summary: expect.stringContaining('fleeting deletes finished tasks at once') });
  // The worker serving version 1 goes quiet: then version 1 has no live worker either... once
  // there are ready tasks of it.
  await enqueue(db, 'q', 'job', 1);
  await db.query("update ripresa.workers set last_seen_at = now() - interval '5 minutes'");
  expect((await doctor(procs, db.directUrl)).by.versions?.details).toEqual([expect.stringContaining('job@1'), expect.stringContaining('job@2'), expect.stringContaining('job@3')]);
});

test('retention falling behind: finished tasks outlive their queue\'s retention', async ({ db, procs }) => {
  const s = await at(db, T0);
  await s.query(`select ripresa_v1.enqueue('q', 'job', '{}', '{}')`);
  const { rows } = await s.query<{ task_id: string; epoch: string; lease_token: string }>(
    `select task_id, epoch, lease_token from ripresa_v1.claim($1, 'q', '[{"task": "job", "version": 1}]', 1, 30000)`, [WORKER_ID]);
  await s.query("select ripresa_v1.complete($1, $2, $3, '{}')", [rows[0]?.task_id, rows[0]?.epoch, rows[0]?.lease_token]);
  // Seven days of retention, and eight days later.
  const r = await doctor(procs, db.directUrl, { PGOPTIONS: '-c ripresa.fake_now=2030-01-09T00:00:00Z' });
  expect(r.by.retention).toMatchObject({
    status: 'problem', summary: "retention is 24 h behind: finished tasks outlive their queue's retention", fix: expect.stringContaining('tick runs retention'),
  });
  expect(r.by.retention?.details[0]).toMatch(/^oldest past retention: task \S+ of queue q, due 2030-01-08 00:00:00Z$/);
});

test('retention\'s probe, its twenty heads all set aside, says it can\'t see past them, and doctor warns instead of "retention keeps up" (CLI Astra review 1, S3)', async ({ db, procs }) => {
  // Astra's probe, on the virtual clock: 21 tasks finished with the default 7 days of retention, the
  // first 20 in expiry order at T0 and set aside by retention (the row-delete cursor's deferrals,
  // E17), the 21st an hour
  // later and not set aside; eight days later all 21 are past their expiry.
  const s = await at(db, T0);
  const finished = async (n: number): Promise<string[]> => {
    const ids = (await s.query<{ id: string }>("select (ripresa_v1.enqueue('q', 'job', '{}', '{}')).task_id as id from generate_series(1, $1::int)", [n])).rows.map((r) => r.id);
    await s.query('select count(ripresa_v1.cancel(id)) from unnest($1::uuid[]) as id', [ids]);
    return ids;
  };
  const heads = await finished(20);
  await s.query("select set_config('ripresa.fake_now', '2030-01-01T01:00:00Z', false)");
  await finished(1);
  await s.query("insert into ripresa.retention_deferred (task_id, recheck_at) select id, '2030-02-01T00:00:00Z' from unnest($1::uuid[]) as id", [heads]);
  const later = { PGOPTIONS: '-c ripresa.fake_now=2030-01-09T00:00:00Z' };
  await s.query("select set_config('ripresa.fake_now', '2030-01-09T00:00:00Z', false)");
  // At 1887f27: no row at all, and doctor said "retention keeps up in 1 queue(s)".
  expect((await s.query("select job, due_at, lag_ms, capped, item from ripresa_v1.maintenance_lag() where job = 'retention'")).rows).toEqual([{
    job: 'retention', due_at: null, lag_ms: null, capped: true,
    item: 'the first 20 finished tasks in expiry order are all set aside by retention (retention_deferred, until they can go); the probe reads no further, so whether a task behind them is overdue is unknown',
  }]);
  const blind = await doctor(procs, db.directUrl, later);
  expect({ code: blind.code, retention: blind.by.retention }).toMatchObject({
    code: 0,
    retention: {
      status: 'warn', summary: expect.stringMatching(/^whether retention keeps up is unknown: /),
      details: [expect.stringMatching(/^retention's probe: the first 20 finished tasks in expiry order are all set aside/), 'queue q: finished tasks kept 7 d'],
      fix: expect.stringContaining('from ripresa.retention_deferred order by recheck_at'),
    },
  });
  // One head no longer set aside: the probe finds it, a day past its expiry, and nothing is unknown.
  await s.query('delete from ripresa.retention_deferred where task_id = $1', [heads[19]]);
  const seen = await doctor(procs, db.directUrl, later);
  expect(seen.by.retention).toMatchObject({ status: 'problem', summary: "retention is 24 h behind: finished tasks outlive their queue's retention" });
  expect(seen.by.retention?.details.filter((d) => d.startsWith('retention\'s probe'))).toEqual([]);
});

// CLI slice 5, item 8. At 7a19862 doctor had no schema check.
test('CLI slice 5, item 8: doctor reports the schema version, a migration registered but not applied, and migrations a newer release registered that this CLI\'s bundle doesn\'t know, telling the operator to upgrade the CLI before migrating', async ({ db, procs }) => {
  expect((await doctor(procs, db.directUrl)).by.schema).toMatchObject({ status: 'ok', summary: 'schema version 1, the latest of this CLI\'s bundle', details: [] });
  // A newer release's loop registered migration 2 (migrate_load records it unapplied), and applied it.
  await db.query(`insert into ripresa.migrations (version, name, checksum, steps, recorded_by, registered_at)
                  values (2, 'a newer release''s change', repeat('a', 64), 1, 'load', '2030-01-01T00:00:00Z')`);
  const newer = await doctor(procs, db.directUrl);
  expect(newer.by.schema).toMatchObject({
    status: 'warn',
    summary: 'schema version 1, and 1 migration(s) this CLI\'s bundle doesn\'t know (it carries 1 to 1): a newer release registered them',
    details: ['migration 2 (a newer release\'s change): registered 2030-01-01 00:00:00Z, not applied'],
    fix: expect.stringContaining('upgrade this CLI (`ripresa version` names it) to the release that registered them before running `ripresa migrate`'),
  });
  expect(newer.code).toBe(0);
  await db.query("update ripresa.migrations set applied_at = '2030-01-01T00:01:00Z' where version = 2");
  expect((await doctor(procs, db.directUrl)).by.schema).toMatchObject({ status: 'warn', summary: expect.stringMatching(/^schema version 2, and 1 migration/), details: ['migration 2 (a newer release\'s change): registered 2030-01-01 00:00:00Z, applied 2030-01-01 00:01:00Z'] });
  // This bundle's own migration 1 with another checksum is another release's too; an observer sees all of it.
  await db.query("update ripresa.migrations set checksum = repeat('b', 64) where version = 1");
  await withLoginRoles(db, { watcher: ['observer'] }, async (urls) => {
    const seen = (await doctor(procs, urls.watcher as string)).by.schema;
    expect(seen).toMatchObject({ status: 'warn', summary: expect.stringContaining('2 migration(s) this CLI\'s bundle doesn\'t know') });
    expect(seen?.details[0]).toMatch(/^migration 1 \(.*\): registered .*, applied .*, a checksum other than this CLI's$/);
  });
});

// CLI slice 5, item 9. At 7a19862 doctor had no workers check.
test('CLI slice 5, item 9: doctor reports silent workers, draining ones and stale registrations on the database clock, each with its fix', async ({ db, procs }) => {
  const seenAt = async (instant: string, id: string, info: Record<string, unknown>, draining = false) => {
    const s = await db.session();
    await s.query("select set_config('ripresa.fake_now', $1, false)", [instant]);
    await s.query('select ripresa_v1.register_worker($1, $2)', [id, JSON.stringify({ queues: ['q'], capabilities: [{ task: 'job', version: 1 }], ...info })]);
    if (draining) await s.query('select ripresa_v1.heartbeat_worker($1, true)', [id]);
  };
  const now = '2030-01-01T00:10:00Z';
  const at = { PGOPTIONS: `-c ripresa.fake_now=${now}` };
  const id = (n: string) => `00000000-0000-4000-8000-0000000000${n}`;
  await seenAt(now, id('e1'), { host: 'host-live', pid: 11 });
  await seenAt('2030-01-01T00:09:50Z', id('d1'), { host: 'host-drain', pid: 12, sdk: 'ripresa-python 1.0' }, true);
  await seenAt('2030-01-01T00:05:00Z', id('51'), { host: 'host-silent', pid: 13 });
  await seenAt('2029-12-31T20:00:00Z', id('5e'), { host: 'host-gone', pid: 14 });
  const r = await doctor(procs, db.directUrl, at);
  expect(r.by.workers).toMatchObject({
    status: 'warn',
    summary: '2 live; 1 silent (registered, no heartbeat within 30 s), 1 draining, 1 stale registration(s) (not seen for 1 h)',
    details: [
      `silent: worker ${id('51')} on host-silent (pid 13), last seen 5 min ago`,
      `draining: worker ${id('d1')} on host-drain (pid 12), ripresa-python 1.0, last seen 10 s ago`,
      `stale: worker ${id('5e')} on host-gone (pid 14), last seen 4 h 10 min ago; retention deletes it from 2030-01-07 20:00:00Z`,
    ],
  });
  expect(r.by.workers?.fix).toContain('a silent worker stopped heartbeating');
  expect(r.by.workers?.fix).toContain('a draining worker claims nothing more and exits once its running tasks finish');
  // CLI slice 8, item 4: retention deletes registrations a week after they were last seen (ws/tick-jobs
  // rounds 4 to 6), so doctor says when, not how to delete them. At 80bb66e2 it gave the owner a DELETE.
  expect(r.by.workers?.fix).toContain("tick's retention deletes it a week after it was last seen, at its first call after (the oldest from 2030-01-07 20:00:00Z), while tick runs (see tick); nothing to do");
  expect(r.by.workers?.fix).not.toMatch(/delete from|owner/);
  // The silent one heartbeats again, the draining one exits and is silent, the stale one is still there.
  await seenAt(now, id('51'), { host: 'host-silent', pid: 13 });
  const later = await doctor(procs, db.directUrl, { PGOPTIONS: '-c ripresa.fake_now=2030-01-01T00:10:40Z' });
  expect(later.by.workers?.summary).toBe('0 live; 3 silent (registered, no heartbeat within 30 s), 1 stale registration(s) (not seen for 1 h)');
  // Retention deletes it when doctor said, and only it: the others were seen a week ago less 4 h.
  const ticker = await db.session();
  await ticker.query("select set_config('ripresa.fake_now', '2030-01-07T20:00:00.001Z', false)");
  for (let i = 0; i < 5; i++) await ticker.query('select * from ripresa_v1.tick(null, 60000)');
  expect((await db.query<{ id: string }>('select id from ripresa.workers order by id')).map((w) => w.id)).toEqual([id('51'), id('d1'), id('e1')]);
  // Gone, the stale registration leaves only the others; with none at all, ok.
  await db.query('delete from ripresa.workers');
  expect((await doctor(procs, db.directUrl, at)).by.workers).toMatchObject({ status: 'ok', summary: 'no worker registered' });
});

// CLI Astra review 3, S11. At e1099db: ok, "1,000+ live worker(s), none silent, draining or stale",
// with a draining worker behind the 1,001 live ones read; and a draining count of 1,001.
test('a draining worker behind the 1,001 live workers worker_health reads: doctor says whether any is draining is unknown, never "none draining", and the draining count stops at 1,000 (CLI Astra review 3, S11)', { timeout: 120_000 }, async ({ db, procs }) => {
  const now = '2030-01-01T00:10:00Z';
  const at = { PGOPTIONS: `-c ripresa.fake_now=${now}` };
  // 1,001 live workers seen now, written directly, and a draining one seen 10 s before them: the 1,002nd most recently seen.
  await db.query(`insert into ripresa.workers (id, queues, capabilities, host, pid, registered_at, last_seen_at)
                  select ('00000000-0000-4000-8000-' || lpad(to_hex(g), 12, '0'))::uuid, '{q}', '[{"task": "job", "version": 1}]', 'host-live', g, $1, $1
                    from generate_series(1, 1001) as g`, [now]);
  const hidden = '00000000-0000-4000-9000-000000000001';
  await db.query(`insert into ripresa.workers (id, queues, capabilities, host, pid, draining, registered_at, last_seen_at)
                  values ($1, '{q}', '[{"task": "job", "version": 1}]', 'host-drain', 7, true, $2::timestamptz - interval '10 s', $2::timestamptz - interval '10 s')`, [hidden, now]);
  const observe = async () => {
    const s = await db.session();
    await s.query("select set_config('ripresa.fake_now', $1, false)", [now]);
    const { rows } = await s.query<{ h: { live: unknown; draining: { count: number; capped: boolean } } }>('select ripresa_v1.worker_health(30000, 3600000, 10) as h');
    const h = rows[0]?.h;
    return { live: h?.live, draining: { count: h?.draining.count, capped: h?.draining.capped }, check: (await doctor(procs, db.directUrl, at)).by.workers };
  };
  const behind = await observe();
  // Seen again now, it sorts first (ties by id, descending) and is found.
  await db.query('update ripresa.workers set last_seen_at = $2 where id = $1', [hidden, now]);
  const found = await observe();
  // Every live worker draining: 1,001 read, counted to 1,000.
  await db.query('update ripresa.workers set draining = true');
  const all = await observe();
  expect({ behind, found, all }).toMatchObject({
    behind: {
      live: { count: 1000, capped: true }, draining: { count: 0, capped: true },
      check: {
        status: 'warn', summary: '1,000+ live; whether any is draining is unknown beyond the 1,000 most recently seen, none of which is',
        details: ['draining: none among the 1,000 most recently seen live workers, unknown beyond them; every registration: ripresa workers --all'],
        fix: 'more workers are live than one call reads: `ripresa workers --all` pages through every registration by worker id, and its STATE column shows the draining ones',
      },
    },
    found: {
      draining: { count: 1, capped: true },
      check: { status: 'warn', summary: '1,000+ live; 1+ draining', details: [expect.stringMatching(new RegExp(`^draining: worker ${hidden} on host-drain \\(pid 7\\), last seen `))] },
    },
    all: {
      draining: { count: 1000, capped: true },
      check: { status: 'warn', summary: '1,000+ live; 1,000+ draining', details: expect.arrayContaining(['draining: 990+ more']) },
    },
  });
  expect(all.check?.details).toHaveLength(11);
});


test('a quarantined schedule at position 1,001 is found, and past the bound of 10,000 schedules doctor says unknown beyond it, never "none" (CLI Astra review 1, S4)', { timeout: 120_000 }, async ({ db, procs }) => {
  await db.query(`select * from ripresa_v1.put_schedule('s00000', '{"cron": "0 * * * *", "queue": "q", "task": "job", "payload": {}}')`);
  // Copies of it under the names that follow, written directly: a put_schedule each would take long.
  const copies = (from: number, to: number) => db.query(`insert into ripresa.schedules
      select (jsonb_populate_record(null::ripresa.schedules, to_jsonb(s) || jsonb_build_object('name', 's' || lpad(g::text, 5, '0')))).*
        from ripresa.schedules as s, generate_series($1::int, $2::int) as g where s.name = 's00000'`, [from, to]);
  const error = '{"type": "maintenance_error", "job": "schedules", "sqlstate": "XX000", "message": "e2e"}';
  await copies(1, 1000);
  await db.query("update ripresa.schedules set state = 'quarantined', error = $1::jsonb where name = 's01000'", [error]);
  // At 1887f27: "no quarantined task or schedule", from the first 1,000 schedules alone.
  const found = await doctor(procs, db.directUrl);
  expect(found.by.quarantine).toMatchObject({
    status: 'problem', summary: '1 quarantined schedule(s): an operator must look at them', details: ['schedule s01000: ripresa schedules show s01000'],
  });
  // 10,001 schedules, none quarantined among the first 10,000 by name: the check stops there and says so.
  await copies(1001, 10000);
  await db.query("update ripresa.schedules set state = 'active', error = null where name = 's01000'");
  for (const quarantined of [null, 's10000']) {
    if (quarantined !== null) await db.query("update ripresa.schedules set state = 'quarantined', error = $1::jsonb where name = $2", [error, quarantined]);
    const bounded = await doctor(procs, db.directUrl);
    expect({ quarantined, code: bounded.code, check: bounded.by.quarantine }).toMatchObject({
      quarantined, code: 0,
      check: {
        status: 'warn', summary: 'no quarantined task, and no quarantined schedule among the first 10,000: unknown beyond 10,000',
        details: [expect.stringMatching(/^schedules: unknown beyond the first 10,000 by name, where the check stops; the rest: ripresa schedules --after \S+$/)],
      },
    });
  }
});

test('3,001 running tasks, only the last one\'s lease expired: the running probe stops at its budget, and doctor and status say it is unknown whether tick keeps up, not that nothing is overdue (CLI Astra review 1, S4)', { timeout: 180_000 }, async ({ db, procs }) => {
  const s = await at(db, T0);
  await s.query(`select ripresa_v1.register_worker($1, '{"queues": ["busy"], "capabilities": [{"task": "job", "version": 1}]}')`, [WORKER_ID]);
  for (let done = 0; done < 3001; done += 1000) {
    const items = Array.from({ length: Math.min(1000, 3001 - done) }, () => ({ queue: 'busy', task: 'job', payload: {} }));
    await s.query('select count(*) from ripresa_v1.enqueue_many($1::jsonb)', [JSON.stringify(items)]);
  }
  for (let running = 0; running < 3001;) {
    const { rows } = await s.query<{ n: string }>(`select count(*) as n from ripresa_v1.claim($1, 'busy', '[{"task": "job", "version": 1}]', 1000, 3600000)`, [WORKER_ID]);
    expect(Number(rows[0]?.n)).toBeGreaterThan(0);
    running += Number(rows[0]?.n);
  }
  // Hour-long leases, but the running task with the highest id, past the probe's 2,501, had 30 s.
  await s.query(`update ripresa.leases set expires_at = '2030-01-01T00:00:30Z'
                  where task_id = (select t.id from ripresa.tasks as t where t.state = 'running' order by t.id desc limit 1)`);
  const later = { PGOPTIONS: '-c ripresa.fake_now=2030-01-01T00:10:00Z' };
  await s.query("select set_config('ripresa.fake_now', '2030-01-01T00:10:00Z', false)");
  // The worker heartbeats at the later time too: doctor's versions check reads the version inventory
  // (E11), where 3,001 running tasks with no live worker would be stranded work.
  await s.query('select ripresa_v1.heartbeat_worker($1, false)', [WORKER_ID]);
  const probe = (await s.query("select job, due_at, lag_ms, capped, item from ripresa_v1.maintenance_lag() where job = 'running'")).rows;
  expect(probe).toEqual([{ job: 'running', due_at: null, lag_ms: null, capped: true, item: "no expired lease among the first 2500 running tasks; the call's budget stopped it there" }]);
  // At 1887f27: doctor said "nothing is overdue", and status "tick: nothing overdue".
  const r = await doctor(procs, db.directUrl, later);
  expect({ code: r.code, tick: r.by.tick }).toMatchObject({
    code: 0,
    tick: {
      status: 'warn', summary: "whether tick keeps up is unknown: its running probe stopped at the call's budget before it found anything due",
      details: ["running: no expired lease among the first 2500 running tasks; the call's budget stopped it there"],
      fix: expect.stringContaining('select count(*) from ripresa.leases where expires_at < now()'),
    },
  });
  const text = await cli(procs, db, ['status'], { env: later });
  expect(text.code).toBe(0);
  expect(text.stdout).toContain([
    'tick:       nothing overdue found, but not everything was looked at:',
    "            unknown: running: no expired lease among the first 2500 running tasks; the call's budget stopped it there (run `ripresa doctor`)",
  ].join('\n'));
  const doc = json<{ maintenance: unknown[] }>(await cli(procs, db, ['status', '--json'], { env: later }));
  expect(doc.maintenance).toEqual([{ job: 'running', due_at: null, lag_ms: null, item: "no expired lease among the first 2500 running tasks; the call's budget stopped it there", capped: true }]);
});

test('a transaction-pooling pooler: LISTEN never delivers, and doctor says how it knows, whether the pooler hands out server connections in turn or LIFO', async ({ db, procs }) => {
  // In turn, one connection's transactions move between server processes. LIFO, PgBouncer's
  // default, gives a client alone on the pooler the server connection it just used, which hides
  // that (CLI review 1, F1); doctor's two connections then share it.
  const signs = {
    turn: [/^how: the server process changed between transactions on one connection/, /^how: a session setting didn't survive into the next transaction/],
    lifo: [/^how: one server process served both of doctor's connections/, /^how: a session setting made on one of doctor's connections was seen on the other/],
  };
  for (const mode of ['turn', 'lifo'] as const) {
    const pooler = await startTransactionPooler(ADMIN_URL, 2, mode);
    try {
      const r = await doctor(procs, pooler.url(db.name));
      expect(r.by.listen, mode).toMatchObject({ status: 'problem', summary: expect.stringContaining('never arrived'), fix: expect.stringContaining('session-mode pool') });
      expect(r.by.pooler, mode).toMatchObject({ status: 'problem', summary: 'a transaction-pooling pooler sits between this client and PostgreSQL', fix: expect.stringContaining('pool_mode = session') });
      expect(r.by.pooler?.details, mode).toEqual(expect.arrayContaining(signs[mode].map((re) => expect.stringMatching(re))));
      if (mode === 'lifo') expect(r.by.pooler?.details.filter((d) => signs.turn.some((re) => re.test(d))), 'LIFO hides the one-connection signs').toEqual([]);
      expect(pooler.stats.transactions).toBeGreaterThan(10);
    } finally {
      await pooler.close();
    }
  }
  // A run whose processes go through a real pooler (CI's PgBouncer job): db.url is its URL.
  if (POOLER_URL !== undefined) {
    const r = await doctor(procs, db.url);
    expect(r.by.listen?.status).toBe('problem');
    expect(['problem', 'warn']).toContain(r.by.pooler?.status);
  }
});
