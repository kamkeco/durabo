// `ripresa migrate` as the runner of E17's migration loop (contract, "Upgrades and history (E17)"),
// run as a process: a fresh install that records the base migration; an upgrade over a bundle
// with every step kind; a run killed during a nontx step and resumed with its cleanup; a second run
// told the lock is held, then --takeover, also of a stuck session of its own login role; a role
// that isn't the owner refused; a tampered bundle refused; a dry run against what the run does; and
// a migration that can never complete, fixed by a release that replaces it. RIPRESA_BUNDLE gives
// the CLI the test's bundle, built from the release bundle as e2e/tests/migrations' tests build it.

import pg from 'pg';

import { expect, test } from '../../fixtures/index.ts';
import type { TestDb } from '../../fixtures/index.ts';
import { DEMO, FINISH, bundleFile, bundleWith, checksum, gone, indexState, releaseBundle, steps, waitingOn, withLoginRoles as migratorLogins } from '../migrations/helpers.ts';
import type { Bundle, Step } from '../migrations/helpers.ts';
import { withScratch } from '../security/helpers.ts';
import { cli, finished, json, stackTraceIn, startCli, withLoginRoles } from './helpers.ts';

const BUILD: Step = {
  kind: 'nontx',
  statement: 'create index concurrently e17_tasks_probe on ripresa.tasks (queue, id)',
  verify: { index_valid: 'ripresa.e17_tasks_probe' },
  cleanup: 'drop index concurrently if exists ripresa.e17_tasks_probe',
  cleanup_effect: 'undoes',
  locks: 'ShareUpdateExclusiveLock',
  lock_budget_ms: 0,
  timeout_ms: 600_000,
};

interface Run {
  dry_run: boolean;
  plan: { action: string };
  result: {
    action: string;
    lock: { status: string; from: number | null };
    migrations: Array<{ version: number; status: string }>;
    plan: Array<{ version: number; step: number; kind: string; next: string; locks: string; lock_budget_ms: number | null; estimate_ms: number }>;
    steps: Array<{ version: number; step: number; kind: string; phase: string; status: string; message_ms?: number }>;
    schema_version: number;
  } | null;
}

const outcome = (run: Run): string[] => (run.result?.steps ?? []).map((e) => `${e.version}.${e.step} ${e.phase} ${e.status}`);

/** RIPRESA_BUNDLE for the release bundle followed by `migrations`, while `fn` runs. */
async function withBundle<T>(db: TestDb, migrations: readonly { name: string; steps: readonly Step[] }[], fn: (env: Record<string, string>, bundle: Bundle) => Promise<T>): Promise<T> {
  const bundle = await bundleWith(db, migrations);
  const file = bundleFile(bundle);
  try {
    return await fn({ RIPRESA_BUNDLE: file.path }, bundle);
  } finally {
    file.cleanup();
  }
}

async function tasks(db: TestDb, n: number): Promise<void> {
  for (let done = 0; done < n; done += 1000) {
    await db.query(`select count(*) from ripresa_v1.enqueue_many((select jsonb_agg(jsonb_build_object('queue', 'e17', 'task', 'job', 'payload', '{}'::jsonb))
                    from generate_series(1, $1::int)))`, [Math.min(1000, n - done)]);
  }
}

/** A transaction whose snapshot a CREATE INDEX CONCURRENTLY waits for, until `release`. */
async function oldSnapshot(db: TestDb): Promise<{ release: () => Promise<void> }> {
  const old = await db.session();
  await old.query('begin isolation level repeatable read');
  await old.query('select 1');
  return { release: async () => void (await old.query('rollback')) };
}

test('migrate installs into an empty database as the owner it sets its role to; the install records the base migration, which the loop finds installed', async ({ procs }) => {
  await withScratch(async (scratch) => {
    const run = json<Run>(await cli(procs, null, ['migrate', '--role', scratch.owner, '--json'], { url: scratch.directUrl }));
    expect({ plan: run.plan.action, result: run.result?.action, migrations: run.result?.migrations.map((m) => `${m.version} ${m.status}`), version: run.result?.schema_version, steps: run.result?.steps })
      .toEqual({ plan: 'install', result: 'installed', migrations: ['1 installed'], version: 1, steps: [] });
    const s = await scratch.session();
    expect((await s.query("select nspname as schema, pg_get_userbyid(nspowner) as owner from pg_namespace where nspname in ('ripresa', 'ripresa_v1') order by 1")).rows)
      .toEqual([{ schema: 'ripresa', owner: scratch.owner }, { schema: 'ripresa_v1', owner: scratch.owner }]);
    expect((await s.query('select version, checksum, recorded_by, applied_at is not null as applied from ripresa.migrations')).rows)
      .toEqual([{ version: 1, checksum: releaseBundle().migrations[0]?.checksum, recorded_by: 'install', applied: true }]);
    expect((await s.query('select source_hash is not null as hashed from ripresa.installation')).rows).toEqual([{ hashed: true }]);
    const again = await cli(procs, null, ['migrate', '--role', scratch.owner], { url: scratch.directUrl });
    expect({ code: again.code, out: again.stdout }).toEqual({ code: 0, out: 'migration machinery 1\nmigrations: 1 installed\nnothing to run: the database is at schema version 1' });
  });
});

test('migrate upgrades an install over a bundle with every step kind: a write-blocking tx step in one message, nontx, batch until done, check, a function placed in the role map, the finish', async ({ db, procs }) => {
  await tasks(db, 1_200);
  await withBundle(db, [{ name: 'every kind', steps: DEMO }], async (env) => {
    const run = json<Run>(await cli(procs, db, ['migrate', '--json'], { env }));
    expect({ action: run.result?.action, version: run.result?.schema_version, migrations: run.result?.migrations.map((m) => `${m.version} ${m.status}`), steps: outcome(run) }).toEqual({
      action: 'migrated', version: 2, migrations: ['1 installed', '2 registered'],
      steps: ['2.1 run done', '2.2 run done', '2.3 run done', '2.4 run done', '2.5 run done', '2.6 run applied'],
    });
    // Only the step whose lock blocks writes went in one message with its report and COMMIT.
    expect(run.result?.steps.map((e) => e.message_ms !== undefined)).toEqual([true, false, false, false, false, false]);
  });
  expect(await indexState(db, 'ripresa.e17_tasks_bucket')).toBe('valid');
  expect(await db.query('select count(*)::int as n from ripresa.tasks where e17_bucket is null')).toEqual([{ n: 0 }]);
  expect(await db.query('select version, applied_at is not null as applied from ripresa.migrations order by version')).toEqual([{ version: 1, applied: true }, { version: 2, applied: true }]);
  expect(await db.query('select min, max from ripresa_v1.protocol_range()')).toEqual([{ min: 1, max: 2 }]);
  expect(await db.query("select count(*)::int as n from ripresa.role_functions where signature = 'e17_ping()'")).toEqual([{ n: 2 }]);
});

test('migrate killed (SIGKILL) while a nontx step builds leaves the step started, and the next run resumes with its cleanup', async ({ db, procs }) => {
  await tasks(db, 200);
  await withBundle(db, [{ name: 'probe index', steps: [BUILD, FINISH] }], async (env) => {
    const old = await oldSnapshot(db);
    const first = await startCli(procs, db, ['migrate'], { env });
    const build = await waitingOn(db, 'ripresa-migrate', 'create index concurrently');
    first.signal('SIGKILL');
    await first.waitForExit();
    // The server ends the statement of a client that has gone (client_connection_check_interval).
    await gone(db, build);
    await old.release();
    expect(await indexState(db, 'ripresa.e17_tasks_probe')).toBe('invalid');
    expect(await steps(db, 2)).toEqual([
      { step: 1, started: true, done: false, attempts: 1, cleanups: 0 },
      { step: 2, started: false, done: false, attempts: 0, cleanups: 0 },
    ]);
    const second = await cli(procs, db, ['migrate'], { env });
    expect({ code: second.code, stderr: second.stderr }).toEqual({ code: 0, stderr: '' });
    expect([...second.stdout.matchAll(/^(\d+\.\d+ \w+ \w+): (\w+) in/gm)].map((m) => `${m[1]} ${m[2]}`)).toEqual(['2.1 nontx cleanup undone', '2.1 nontx run done', '2.2 tx run applied']);
    expect(await indexState(db, 'ripresa.e17_tasks_probe')).toBe('valid');
    expect(await steps(db, 2)).toEqual([
      { step: 1, started: true, done: true, attempts: 2, cleanups: 1 },
      { step: 2, started: false, done: true, attempts: 1, cleanups: 0 },
    ]);
  });
});

test('a second migrate while one runs is told the lock is held, with the engine\'s advice, and exits 6; --takeover ends the first and resumes its step with the cleanup', async ({ db, procs }) => {
  await tasks(db, 200);
  await withBundle(db, [{ name: 'probe index', steps: [BUILD, FINISH] }], async (env) => {
    const old = await oldSnapshot(db);
    const first = await startCli(procs, db, ['migrate'], { env });
    const pid = await waitingOn(db, 'ripresa-migrate', 'create index concurrently');
    const advice = `session ${pid} of the owner holds Ripresa's migration lock (advisory key (1380536402, 70)): another migration, a maintenance pass, ` +
      `or a client that lost its connection. Wait for it, or end it with select pg_terminate_backend(${pid}), or take over (the owner may end its own sessions)`;
    const held = await cli(procs, db, ['migrate', '--lock-wait-ms', '1500'], { env });
    expect({ code: held.code, stack: stackTraceIn(held.stdout + held.stderr) }).toEqual({ code: 6, stack: null });
    expect(held.stdout).toContain(`\nwaiting for the migration lock: ${advice}`);
    expect(held.stderr).toMatch(/^ripresa: the migration lock at 127\.0\.0\.1:\d+, database \S+, user \S+ is held: session \d+ of the owner [^\n]+\n {2}fix: [^\n]*`ripresa migrate --takeover`/);
    expect(held.stderr).toContain(advice);
    const heldJson = await cli(procs, db, ['migrate', '--lock-wait-ms', '0', '--json'], { env });
    expect({ code: heldJson.code, stdout: heldJson.stdout, error: JSON.parse(heldJson.stderr).error }).toEqual({
      code: 6, stdout: '', error: { kind: 'held', message: expect.stringContaining(advice), fix: expect.stringContaining('--takeover'), exit: 6 },
    });

    // --takeover ends the first run's session, which says its connection was lost, and resumes.
    const takeover = await startCli(procs, db, ['migrate', '--takeover', '--json'], { env });
    const ended = await finished(first);
    expect({ code: ended.code, stack: stackTraceIn(ended.stderr) }).toEqual({ code: 3, stack: null });
    expect(ended.stderr).toContain('fix: run `ripresa migrate` again: the engine recorded every step that finished');
    await gone(db, pid);
    await old.release();
    const run = json<Run>(await finished(takeover));
    expect({ lock: run.result?.lock, steps: outcome(run) }).toEqual({ lock: { status: 'taken over', from: pid }, steps: ['2.1 cleanup undone', '2.1 run done', '2.2 run applied'] });
  });
});

test('--takeover as a login that is a member of the owner ends a stuck session of that login (held by your login role) as the login role', async ({ procs }) => {
  await withScratch(async (scratch) => {
    await scratch.install();
    const admin = await scratch.session();
    const migration = { version: 2, name: 'noop', steps: [FINISH] };
    const sum = (await admin.query<{ sum: string }>('select ripresa.migration_checksum($1::jsonb) as sum', [JSON.stringify(migration)])).rows[0]?.sum;
    const bundle = releaseBundle();
    bundle.migrations.push({ ...migration, checksum: sum });
    const file = bundleFile(bundle);
    try {
      await migratorLogins(scratch, ['member'], async ({ member }) => {
        await admin.query(`grant "${scratch.owner}" to "${member?.name}"`);
        const options = { url: member?.url as string, env: { RIPRESA_BUNDLE: file.path } };
        const stuck = new pg.Client({ connectionString: member?.url, application_name: 'e17-stuck' });
        stuck.on('error', () => {});
        await stuck.connect();
        try {
          await stuck.query("select set_config('role', $1, false)", [scratch.owner]);
          const pid = (await stuck.query<{ pid: number }>('select pg_backend_pid() as pid')).rows[0]?.pid;
          expect((await stuck.query('select status from ripresa.migrate_lock()')).rows).toEqual([{ status: 'acquired' }]);
          const held = await cli(procs, null, ['migrate', '--role', scratch.owner, '--lock-wait-ms', '1000'], options);
          expect(held.code).toBe(6);
          expect(held.stderr).toContain(`is held: session ${pid} of role ${member?.name}, a member of the owner, likely a migration client that set its role to the owner`);
          const run = await cli(procs, null, ['migrate', '--role', scratch.owner, '--takeover'], options);
          expect({ code: run.code, stderr: run.stderr }).toEqual({ code: 0, stderr: '' });
          expect(run.stdout).toContain(`\nending session ${pid} of this login role, which holds the migration lock with its role set to the owner\n`);
          expect(run.stdout).toContain(`\ntook the migration lock over from session ${pid}\n`);
          expect(run.stdout).toContain('migrated to schema version 2: 1 migration(s) applied');
          expect((await admin.query('select 1 from pg_stat_activity where pid = $1', [pid])).rows).toEqual([]);
        } finally {
          await stuck.end().catch(() => {});
        }
      });
    } finally {
      file.cleanup();
    }
  });
});

test('a role that isn\'t the owner is refused, with --role to a role it isn\'t a member of too: exit 5', async ({ db, procs }) => {
  await withLoginRoles(db, { ops: ['administrator'] }, async (urls) => {
    const run = await cli(procs, null, ['migrate'], { url: urls.ops as string });
    expect({ code: run.code, stack: stackTraceIn(run.stderr) }).toEqual({ code: 5, stack: null });
    expect(run.stderr).toMatch(/^ripresa: only the owner of Ripresa's schemas migrates \(127\.0\.0\.1:\d+, database \S+, user \S+\): [^\n]+\n {2}fix: run migrate as the owner of the ripresa and ripresa_v1 schemas, or as a member of it with --role <owner>$/);
    const role = await cli(procs, null, ['migrate', '--role', 'ripresa'], { url: urls.ops as string });
    expect({ code: role.code, stack: stackTraceIn(role.stderr) }).toEqual({ code: 5, stack: null });
    expect(role.stderr).toMatch(/^ripresa: can't set the role to ripresa at [^\n]+: permission denied to set role "ripresa"\n/);
  });
  expect(await db.query('select version from ripresa.migrations')).toEqual([{ version: 1 }]);
});

test('a tampered bundle is refused before anything runs, dry run or not: exit 4, and the migration whose content doesn\'t hash to its checksum is named', async ({ db, procs }) => {
  // Edited under its checksum (a copy: the bundle's steps are DEMO's own array).
  const bundle = structuredClone(await bundleWith(db, [{ name: 'every kind', steps: DEMO }]));
  ((bundle.migrations[1] as { steps: Step[] }).steps)[0] = { ...DEMO[0], statement: 'alter table ripresa.tasks add column e17_other int' };
  const file = bundleFile(bundle);
  try {
    for (const args of [['migrate'], ['migrate', '--dry-run']]) {
      const run = await cli(procs, db, args, { env: { RIPRESA_BUNDLE: file.path } });
      expect({ args, code: run.code, stack: stackTraceIn(run.stderr) }).toEqual({ args, code: 4, stack: null });
      expect(run.stderr).toMatch(/^ripresa: the engine refused the bundle: migrate_load failed at [^\n]+: 22023: migration 2: the bundle says checksum [0-9a-f]{64}, its content hashes to [0-9a-f]{64}: the bundle is damaged\n {2}fix: run the bundle this CLI carries, unchanged \(unset RIPRESA_BUNDLE\)/);
    }
  } finally {
    file.cleanup();
  }
  expect(await db.query('select version from ripresa.migrations')).toEqual([{ version: 1 }]);
  expect(await db.query("select count(*)::int as n from pg_attribute where attrelid = 'ripresa.tasks'::regclass and attname like 'e17%'")).toEqual([{ n: 0 }]);
});

test('a dry run lists every step with its kind, locks, lock budget and estimate, writes nothing and releases the lock; the run then takes those steps in that order', async ({ db, procs }) => {
  await tasks(db, 1_200);
  await withBundle(db, [{ name: 'every kind', steps: DEMO }], async (env) => {
    const dry = json<Run>(await cli(procs, db, ['migrate', '--dry-run', '--json'], { env }));
    const plan = dry.result?.plan ?? [];
    expect(plan.map((s) => [`${s.version}.${s.step}`, s.kind, s.next, s.locks, s.lock_budget_ms])).toEqual([
      ['2.1', 'tx', 'run', 'AccessExclusiveLock', 300],
      ['2.2', 'nontx', 'run', 'ShareUpdateExclusiveLock', null],
      ['2.3', 'batch', 'run', 'RowExclusiveLock', null],
      ['2.4', 'check', 'run', 'AccessShareLock', null],
      ['2.5', 'tx', 'run', 'RowExclusiveLock', null],
      ['2.6', 'tx', 'run', 'RowExclusiveLock', null],
    ]);
    expect([plan[0]?.estimate_ms, (plan[1]?.estimate_ms ?? 0) >= 50]).toEqual([5, true]);
    expect({ action: dry.result?.action, migrations: dry.result?.migrations.map((m) => `${m.version} ${m.status}`), steps: dry.result?.steps })
      .toEqual({ action: 'planned', migrations: ['1 installed', '2 registered'], steps: [] });
    // Nothing written, and the migration lock released.
    expect(await db.query('select version from ripresa.migrations')).toEqual([{ version: 1 }]);
    expect(await db.query("select count(*)::int as n from pg_attribute where attrelid = 'ripresa.tasks'::regclass and attname = 'e17_bucket'")).toEqual([{ n: 0 }]);
    expect(await db.query(`select count(*)::int as n from pg_locks where locktype = 'advisory' and classid = 1380536402 and objid in (70, 71)
                             and database = (select oid from pg_database where datname = current_database())`)).toEqual([{ n: 0 }]);
    const human = await cli(procs, db, ['migrate', '--dry-run'], { env });
    expect(human.stdout).toMatch(/^would migrate the Ripresa engine with the bundle of RIPRESA_BUNDLE \([^)]+\), at [^\n]+:\nmigration machinery 1\nmigrations: 1 installed, 2 registered\nSTEP +KIND +NEXT +LOCKS +LOCK BUDGET +TIMEOUT +ESTIMATE +TRIED +STATEMENT\n/);
    expect(human.stdout).toMatch(/\n2\.1 +tx +run +AccessExclusiveLock +300 ms +5 s +5 ms +- +alter table ripresa\.tasks add column e17_bucket int\n/);
    expect(human.stdout).toMatch(/\nschema version 1: 6 step\(s\) not done, which the run takes in this order\nnothing was changed \(--dry-run\)$/);

    const run = await cli(procs, db, ['migrate'], { env });
    expect({ code: run.code, stderr: run.stderr }).toEqual({ code: 0, stderr: '' });
    const taken = [...run.stdout.matchAll(/^(\d+)\.(\d+) (\w+) run: (?:done|applied) in/gm)].map((m) => [Number(m[1]), Number(m[2]), m[3]]);
    expect(taken).toEqual(plan.map((s) => [s.version, s.step, s.kind]));
    expect(run.stdout).toMatch(/\n2\.1 tx run: done in \d+ ms \(its statement, report and COMMIT in one message of \d+ ms, the longest it held its lock\)\n/);
    expect(run.stdout).toContain('\n2.3 batch run: again, 1 run(s) so far, 500 row(s) changed\n');
    expect(run.stdout).toMatch(/\nmigrated to schema version 2: 1 migration\(s\) applied, 6 statement\(s\) run$/);
  });
});

test('a migration that can never complete stops each run at its step (exit 7), until a release whose migration replaces it migrates the database', async ({ db, procs }) => {
  // A gate on data that never clears: a check that fails while a task is ready.
  await tasks(db, 1);
  const gate: Step = { kind: 'check', statement: "select 1 where not exists (select 1 from ripresa.tasks where state = 'ready')", message: 'ready tasks remain', locks: 'AccessShareLock', lock_budget_ms: 0, timeout_ms: 10_000 };
  const broken = await bundleWith(db, [{ name: 'gated', steps: [gate, FINISH] }]);
  const brokenFile = bundleFile(broken);
  try {
    for (let i = 0; i < 2; i += 1) {
      const run = await cli(procs, db, ['migrate'], { env: { RIPRESA_BUNDLE: brokenFile.path } });
      expect({ code: run.code, stack: stackTraceIn(run.stderr) }).toEqual({ code: 7, stack: null });
      expect(run.stderr).toMatch(/^ripresa: migration 2 step 1 \(check, run\) failed at [^\n]+: 55000: [^\n]*ready tasks remain\n {2}fix: [^\n]*a migration that can never complete here needs a release that replaces it/);
    }
  } finally {
    brokenFile.cleanup();
  }
  // The release that fixes it: the same migration with a gate that holds, replacing the old checksum.
  const fixed = { version: 2, name: 'gated, fixed', replaces: [broken.migrations[1]?.checksum], steps: [{ ...gate, statement: 'select 1' }, FINISH] };
  const release = releaseBundle();
  release.migrations.push({ ...fixed, checksum: await checksum(db, fixed) });
  const file = bundleFile(release);
  try {
    const run = json<Run>(await cli(procs, db, ['migrate', '--json'], { env: { RIPRESA_BUNDLE: file.path } }));
    expect({ migrations: run.result?.migrations.map((m) => `${m.version} ${m.status}`), steps: outcome(run), version: run.result?.schema_version })
      .toEqual({ migrations: ['1 installed', '2 replaced'], steps: ['2.1 run done', '2.2 run applied'], version: 2 });
  } finally {
    file.cleanup();
  }
  expect(await db.query('select version, old_checksum from ripresa.migration_replacements')).toEqual([{ version: 2, old_checksum: broken.migrations[1]?.checksum }]);
});
