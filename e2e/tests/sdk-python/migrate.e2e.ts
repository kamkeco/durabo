// E17's migration client in the Python SDK (core contract, "Upgrades and history (E17)", the loop):
// durabo.migrate() and python -m durabo migrate, driven by e2e/workers/python/migrator.py, over the
// migration tests' bundles (e2e/tests/migrations/helpers.ts). The engine plans and records every step;
// these tests hold the client to the loop: calls 1 to 7 and every status, migrate_begin first in each
// step's transaction, a write-blocking step's statement, report and COMMIT in one message, every
// statement on the session that holds the lock, held and the two takeovers, a dry run that writes
// nothing, the session closed on every exit, and call 6's count of errors in a row.

import { execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, readdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import pg from 'pg';

import { ADMIN_URL, REPO_ROOT, urlFor } from '../../fixtures/db.ts';
import type { TestDb } from '../../fixtures/index.ts';
import { expect, test } from '../../fixtures/index.ts';
import { uniqueApplicationName } from '../../support/sessions.ts';
import { DEMO, FINISH, bundleFile, bundleWith, checksum, gone, indexState, releaseBundle, steps, waitingOn, withLoginRoles } from '../migrations/helpers.ts';
import type { Bundle, Step } from '../migrations/helpers.ts';
import { withScratch } from '../security/helpers.ts';
import type { PythonScripts } from '../../fixtures/python.ts';

type Out = Record<string, unknown> & { ran?: { version: number; step: number; kind: string; phase: string; answer: string }[] };

const BUILD: Step = {
  kind: 'nontx',
  statement: 'create index concurrently e17_py_probe on durabo.tasks (queue, id)',
  verify: { index_valid: 'durabo.e17_py_probe' },
  cleanup: 'drop index concurrently if exists durabo.e17_py_probe',
  cleanup_effect: 'undoes',
  locks: 'ShareUpdateExclusiveLock',
  lock_budget_ms: 0,
  timeout_ms: 600_000,
};

function last(stdout: string): Out {
  return JSON.parse(stdout.trim().split('\n').at(-1) ?? '{}') as Out;
}

function urlWith(base: string, application: string): string {
  const url = new URL(base);
  url.searchParams.set('application_name', application);
  return url.toString();
}

async function migrator(python: PythonScripts, url: string, args: string[], timeoutMs = 150_000): Promise<{ code: number | null; out: Out; log: string }> {
  const run = await python.run('migrator.py', args, { env: { DURABO_DSN: url }, timeoutMs });
  return { code: run.code, out: last(run.stdout), log: run.process.output() };
}

const ran = (out: Out): string[] => (out.ran ?? []).map((r) => `${r.version}.${r.step} ${r.kind} ${r.phase} ${r.answer}`);

async function lockIsFree(db: TestDb): Promise<void> {
  const session = await db.session();
  try {
    expect((await session.query('select status from durabo.migrate_lock()')).rows).toEqual([{ status: 'acquired' }]);
    await session.query('select durabo.migrate_unlock()');
  } finally {
    await session.end();
  }
}

async function withEmptyDatabase<T>(fn: (url: string) => Promise<T>): Promise<T> {
  const name = `t_${Date.now()}_pye17${Math.random().toString(16).slice(2, 8)}`;
  const admin = new pg.Client({ connectionString: ADMIN_URL });
  await admin.connect();
  try {
    await admin.query(`create database "${name}"`);
    return await fn(urlFor(name));
  } finally {
    await admin.query(`drop database if exists "${name}" with (force)`).catch(() => {});
    await admin.end();
  }
}

test.describe('python sdk: migrate (E17)', () => {
  test('a fresh install records the base, then the loop runs the bundle\'s later migrations; a second run has nothing to do', { timeout: 180_000 }, async ({ db, python }) => {
    const file = bundleFile(await bundleWith(db, [{ name: 'noop', steps: [FINISH] }]));
    try {
      await withEmptyDatabase(async (url) => {
        const first = await migrator(python, url, ['--options', JSON.stringify({ bundle: file.path })]);
        expect(first.code, first.log).toBe(0);
        expect(first.out).toMatchObject({
          installed: true,
          adopted: false,
          migrations: [{ version: 1, status: 'installed' }, { version: 2, name: 'noop', status: 'registered' }],
          schema_version: 2,
        });
        expect(ran(first.out)).toEqual(['2.1 tx run applied']);
        const client = new pg.Client({ connectionString: url });
        await client.connect();
        try {
          const rows = await client.query('select version, recorded_by, applied_at is not null as applied from durabo.migrations order by version');
          expect(rows.rows).toEqual([{ version: 1, recorded_by: 'install', applied: true }, { version: 2, recorded_by: 'load', applied: true }]);
        } finally {
          await client.end();
        }
        const second = await migrator(python, url, ['--options', JSON.stringify({ bundle: file.path })]);
        expect(second.out).toMatchObject({ installed: false, migrations: [{ status: 'installed' }, { status: 'applied' }], ran: [], schema_version: 2 });
      });
    } finally {
      file.cleanup();
    }
  });

  test('an upgrade over a bundle with every step kind: the write-blocking step goes as one message with its report and COMMIT, on the session that holds the lock, and backs off from its lock timeout', { timeout: 180_000 }, async ({ db, python }) => {
    await db.query("select durabo_v1.put_queue('e17')");
    await db.query("select durabo_v1.enqueue('e17', 'job', '{}') from generate_series(1, 1200)");
    const file = bundleFile(await bundleWith(db, [{ name: 'demo', steps: DEMO }]));
    const holder = await db.session();
    try {
      await holder.query('begin');
      await holder.query('select 1 from durabo.tasks limit 1'); // AccessShareLock: the ALTER waits on it
      const application = uniqueApplicationName('py-e17-demo');
      const proc = await python.spawn('migrator.py', ['--options', JSON.stringify({ bundle: file.path })], { env: { DURABO_DSN: urlWith(db.directUrl, application) } });
      const pid = await waitingOn(db, application, 'alter table durabo.tasks add column e17_bucket');
      const [activity] = await db.query<{ query: string }>('select query from pg_stat_activity where pid = $1', [pid]);
      expect(activity?.query).toBe(`${String(DEMO[0]?.statement)}\n;\nselect durabo.migrate_done(2, 1);\ncommit`);
      expect(await db.query("select 1 from pg_locks where locktype = 'advisory' and classid = 1146442305 and objid = 70 and granted and pid = $1", [pid])).toHaveLength(1);
      // Its lock_timeout (300 ms) ends the statement: 55P03, recorded; the client backs off and tries again.
      await expect.poll(async () => (await db.query<{ e: string | null }>('select last_error as e from durabo.migration_steps where version = 2 and step = 1'))[0]?.e ?? '', { timeout: 30_000 }).toMatch(/^55P03: /);
      await holder.query('rollback');
      const exit = await proc.waitForExit({ timeoutMs: 120_000 });
      expect(exit.code, proc.output()).toBe(0);
      const out = last(proc.output('out'));
      expect(ran(out)).toEqual(['2.1 tx run done', '2.2 nontx run done', '2.3 batch run again', '2.3 batch run again', '2.3 batch run again', '2.3 batch run done', '2.4 check run done', '2.5 tx run done', '2.6 tx run applied']);
      expect(out).toMatchObject({ schema_version: 2, migrations: [{ version: 1, status: 'installed' }, { version: 2, status: 'registered' }] });
      expect(await indexState(db, 'durabo.e17_tasks_bucket')).toBe('valid');
      expect(await db.one('select count(*)::int as n from durabo.tasks where e17_bucket is distinct from 0')).toEqual({ n: 0 });
      expect(await db.one('select * from durabo_v1.protocol_range()')).toEqual({ min: 1, max: 2 });
    } finally {
      await holder.end().catch(() => {});
      file.cleanup();
    }
  });

  test('a client killed while its nontx step waits is resumed by the next run: the cleanup, then the statement', { timeout: 180_000 }, async ({ db, python }) => {
    await db.query("select durabo_v1.put_queue('e17')");
    await db.query("select durabo_v1.enqueue('e17', 'job', '{}') from generate_series(1, 50)");
    const file = bundleFile(await bundleWith(db, [{ name: 'probe index', steps: [BUILD, FINISH] }]));
    const old = await db.session();
    try {
      await old.query('begin isolation level repeatable read');
      await old.query('select 1'); // an old snapshot: CREATE INDEX CONCURRENTLY waits for it
      const application = uniqueApplicationName('py-e17-kill');
      const proc = await python.spawn('migrator.py', ['--cli', 'migrate', '--json', '--bundle', file.path], { env: { DURABO_DSN: urlWith(db.directUrl, application) } });
      const build = await waitingOn(db, application, 'create index concurrently');
      expect(await db.query("select 1 from pg_locks where locktype = 'advisory' and classid = 1146442305 and objid = 70 and granted and pid = $1", [build])).toHaveLength(1);
      proc.signal('SIGKILL');
      await proc.waitForExit();
      await gone(db, build); // client_connection_check_interval: the server ends the statement of a client gone
      await old.query('rollback');
      expect(await indexState(db, 'durabo.e17_py_probe')).toBe('invalid');
      expect((await steps(db, 2)).map((s) => ({ step: s.step, started: s.started, done: s.done }))).toEqual([
        { step: 1, started: true, done: false },
        { step: 2, started: false, done: false },
      ]);
      const again = await migrator(python, db.directUrl, ['--options', JSON.stringify({ bundle: file.path })]);
      expect(ran(again.out)).toEqual(['2.1 nontx cleanup undone', '2.1 nontx run done', '2.2 tx run applied']);
      expect(await indexState(db, 'durabo.e17_py_probe')).toBe('valid');
    } finally {
      await old.end().catch(() => {});
      file.cleanup();
    }
  });

  test('a second migrator is told the lock is held, with the engine\'s advice, until its deadline; with takeover it ends the stuck session of the owner and migrates', { timeout: 180_000 }, async ({ db, python }) => {
    const file = bundleFile(await bundleWith(db, [{ name: 'noop', steps: [FINISH] }]));
    const stuck = await db.session();
    try {
      const { pid } = (await stuck.query<{ pid: number }>('select pg_backend_pid() as pid')).rows[0]!;
      expect((await stuck.query('select status from durabo.migrate_lock()')).rows).toEqual([{ status: 'acquired' }]);
      const held = await migrator(python, db.directUrl, ['--options', JSON.stringify({ bundle: file.path, lock_wait: 1.5 })]);
      expect(held.code).toBe(1);
      expect(held.out).toMatchObject({ error: 'MigrationLockHeld', sqlstate: '55P03', call: 'migrate_lock', pid });
      expect(String(held.out.advice)).toContain(`session ${pid} of the owner`);
      expect(held.log).toContain(`waiting for the migration lock: ${String(held.out.advice)}`);
      const taken = await migrator(python, db.directUrl, ['--options', JSON.stringify({ bundle: file.path, takeover: true })]);
      expect(taken.out).toMatchObject({ schema_version: 2 });
      expect(taken.log).toContain(`took the migration lock over from session ${pid}`);
      await gone(db, pid);
    } finally {
      await stuck.end().catch(() => {});
      file.cleanup();
    }
  });

  test('a stuck client of the same login, its role set to the owner, is ended by a takeover as the login role; another login only waits', { timeout: 180_000 }, async ({ python }) => {
    await withScratch(async (scratch) => {
      await scratch.install();
      const admin = await scratch.session();
      const migration = { version: 2, name: 'noop', steps: [FINISH] };
      const sum = (await admin.query<{ sum: string }>('select durabo.migration_checksum($1::jsonb) as sum', [JSON.stringify(migration)])).rows[0]!.sum;
      const bundle: Bundle = releaseBundle();
      bundle.migrations.push({ ...migration, checksum: sum });
      const file = bundleFile(bundle);
      try {
        await withLoginRoles(scratch, ['member'], async ({ member }) => {
          await admin.query(`grant "${scratch.owner}" to "${member!.name}"`);
          const stuck = new pg.Client({ connectionString: member!.url });
          stuck.on('error', () => {});
          await stuck.connect();
          try {
            await stuck.query("select set_config('role', $1, false)", [scratch.owner]);
            const { pid } = (await stuck.query<{ pid: number }>('select pg_backend_pid() as pid')).rows[0]!;
            expect((await stuck.query('select status from durabo.migrate_lock()')).rows).toEqual([{ status: 'acquired' }]);
            const options = { bundle: file.path, role: scratch.owner, takeover: true };
            const other = await migrator(python, scratch.directUrl, ['--options', JSON.stringify({ ...options, lock_wait: 1.5 })]);
            expect(other.out).toMatchObject({ error: 'MigrationLockHeld', sqlstate: '55P03', pid });
            expect((await admin.query('select 1 from pg_stat_activity where pid = $1', [pid])).rows).toHaveLength(1);
            const own = await migrator(python, member!.url, ['--options', JSON.stringify(options)]);
            expect(own.out).toMatchObject({ schema_version: 2 });
            expect(own.log).toContain(`ending session ${pid} of this client's login role`);
            expect(own.log).toContain(`took the migration lock over from session ${pid}`);
            expect((await admin.query('select 1 from pg_stat_activity where pid = $1', [pid])).rows).toHaveLength(0);
          } finally {
            await stuck.end().catch(() => {});
          }
        });
      } finally {
        file.cleanup();
      }
    });
  });

  // Python round 12, item 10 (decided): the own-login takeover sends pg_terminate_backend without
  // its 5,000 ms timeout and polls pg_stat_activity every 50 ms, so lock_wait's deadline holds. The
  // stuck session runs COPY TO PROGRAM with a program that ignores SIGTERM for 3 s: its backend
  // waits in pclose() for the program, so it outlives the signal (which PostgreSQL sends to the
  // backend's process group, the program included) by about 3 s. At f9ba44e
  // pg_terminate_backend(pid, 5000) waited for that end, 2 s past the deadline, and the run then
  // took the lock and migrated.
  test('a takeover of a stuck client of the same login keeps the deadline: a session that outlives its termination is given up at lock_wait, within about 100 ms', { timeout: 180_000 }, async ({ python }) => {
    await withScratch(async (scratch) => {
      await scratch.install();
      const admin = await scratch.session();
      const migration = { version: 2, name: 'noop', steps: [FINISH] };
      const sum = (await admin.query<{ sum: string }>('select durabo.migration_checksum($1::jsonb) as sum', [JSON.stringify(migration)])).rows[0]!.sum;
      const bundle: Bundle = releaseBundle();
      bundle.migrations.push({ ...migration, checksum: sum });
      const file = bundleFile(bundle);
      try {
        await withLoginRoles(scratch, ['member'], async ({ member }) => {
          await admin.query(`grant "${scratch.owner}" to "${member!.name}"`);
          await admin.query(`grant pg_execute_server_program to "${member!.name}"`);
          const stuck = new pg.Client({ connectionString: member!.url });
          stuck.on('error', () => {});
          await stuck.connect();
          try {
            await stuck.query("select set_config('role', $1, false)", [scratch.owner]);
            const { pid } = (await stuck.query<{ pid: number }>('select pg_backend_pid() as pid')).rows[0]!;
            expect((await stuck.query('select status from durabo.migrate_lock()')).rows).toEqual([{ status: 'acquired' }]);
            await stuck.query('reset role');
            // Stuck for 10 s: long enough that the migrator, a process still to start, meets it stuck under load.
            const copying = stuck.query("copy (select 1) to program 'trap '''' TERM; sleep 10'").catch(() => {});
            await expect.poll(async () => (await admin.query("select 1 from pg_stat_activity where pid = $1 and state = 'active' and query like 'copy%'", [pid])).rows.length, { timeout: 10_000 }).toBe(1);
            const options = { bundle: file.path, role: scratch.owner, takeover: true, lock_wait: 1 };
            const own = await migrator(python, member!.url, ['--time-lock', '--options', JSON.stringify(options)]);
            expect(own.out, own.log).toMatchObject({ error: 'MigrationLockHeld', pid });
            expect(String(own.out.message)).toContain(`session ${pid}, which holds the migration lock, didn't end before the deadline`);
            expect(own.log).toContain(`ending session ${pid} of this client's login role`);
            const past = Number(own.out.lock_s) - options.lock_wait;
            console.log(`the takeover gave up ${(past * 1000).toFixed(0)} ms past its deadline`);
            expect(past).toBeGreaterThanOrEqual(0);
            expect(past).toBeLessThan(0.15);
            // The signal was sent: the session ends once its program does, and nobody took the lock.
            await copying;
            await expect.poll(async () => (await admin.query('select 1 from pg_stat_activity where pid = $1', [pid])).rows.length, { timeout: 10_000 }).toBe(0);
            expect((await admin.query('select version from durabo.migrations order by version')).rows).toEqual([{ version: 1 }]);
          } finally {
            await stuck.end().catch(() => {});
          }
        });
      } finally {
        file.cleanup();
      }
    });
  });

  // Python round 13, item 1b (decided after the CLI's slice 4 review: every acquisition call runs
  // under statement_timeout set to the time left on the one deadline). Logged in as the owner, the
  // takeover happens inside the engine: migrate_lock(true) calls pg_terminate_backend(pid) and waits
  // for the holder to end, about 1 s since E17's machinery round 7 (fb06773; before it, up to 5 s).
  // This holder won't (COPY TO PROGRAM with a program that ignores SIGTERM), so the call is canceled
  // at the 100 ms deadline: the run releases what it took, closes its session and stops with 55P03
  // naming the holder. At e074cc5 the call waited inside the engine until the holder ended, about 3 s,
  // then took the lock over and migrated. The next test covers a deadline past the engine's 1 s.
  test("the owner's takeover keeps the one deadline: migrate_lock, waiting inside the engine for a holder that won't end, is canceled at lock_wait and the run stops with 55P03 naming the holder", { timeout: 180_000 }, async ({ db, python }) => {
    const file = bundleFile(await bundleWith(db, [{ name: 'noop', steps: [FINISH] }]));
    const stuck = await db.session();
    try {
      const { pid } = (await stuck.query<{ pid: number }>('select pg_backend_pid() as pid')).rows[0]!;
      expect((await stuck.query('select status from durabo.migrate_lock()')).rows).toEqual([{ status: 'acquired' }]);
      // Stuck for 10 s, as above.
      const copying = stuck.query("copy (select 1) to program 'trap '''' TERM; sleep 10'").catch(() => {});
      await expect.poll(async () => (await db.query("select 1 from pg_stat_activity where pid = $1 and state = 'active' and query like 'copy%'", [pid])).length, { timeout: 10_000 }).toBe(1);
      const options = { bundle: file.path, takeover: true, lock_wait: 0.1 };
      const own = await migrator(python, db.directUrl, ['--time-lock', '--options', JSON.stringify(options)]);
      expect(own.out, own.log).toMatchObject({ error: 'MigrationLockHeld', sqlstate: '55P03', call: 'migrate_lock', pid });
      expect(String(own.out.advice)).toContain(`session ${pid} of `);
      const past = Number(own.out.lock_s) - options.lock_wait;
      console.log(`the owner's takeover gave up ${(past * 1000).toFixed(0)} ms past its 100 ms deadline`);
      expect(past).toBeGreaterThanOrEqual(0);
      expect(past).toBeLessThan(0.15);
      // The holder ends once its program does; nothing took the lock or migrated meanwhile.
      await copying;
      await gone(db, pid);
      expect(await db.query('select version from durabo.migrations order by version')).toEqual([{ version: 1 }]);
      await lockIsFree(db);
    } finally {
      await stuck.end().catch(() => {});
      file.cleanup();
    }
  });

  // E17's machinery round 7 (fb06773, 971_migrate_lock.sql): migrate_lock(true) waits about 1 s for
  // the owner's session it ends, then answers held, saying that session was still there 1 s later,
  // instead of waiting inside the call; the client logs that advice and asks again until its one
  // deadline. This holder ignores SIGTERM until the test removes its flag file, which it does only
  // once the client has logged that answer: the next call finds the holder gone and takes over.
  test("the owner's takeover of a session still there 1 s after it was ended: migrate_lock answers held, saying so, and the client asks again within lock_wait until it takes over and migrates", { timeout: 180_000 }, async ({ db, python }) => {
    const file = bundleFile(await bundleWith(db, [{ name: 'noop', steps: [FINISH] }]));
    // COPY runs on the server, which may have a different /tmp. Its marker also tells us
    // the trap is installed before we ask the migrator to signal the holder.
    const flag = `/tmp/py-takeover-${randomUUID()}`;
    const release = () => db.query(`copy (select 1 where false) to program 'rm -f ${flag}'`);
    const stuck = await db.session();
    try {
      const { pid } = (await stuck.query<{ pid: number }>('select pg_backend_pid() as pid')).rows[0]!;
      expect((await stuck.query('select status from durabo.migrate_lock()')).rows).toEqual([{ status: 'acquired' }]);
      // If the test process dies, let the server clean up after the entire test timeout.
      // The migrator's 60 s deadline expires well before this fallback can free the lock.
      const copying = stuck.query(`copy (select 1) to program 'trap "" TERM; : > ${flag}
        for i in $(seq 1800); do [ -e ${flag} ] || exit 0; sleep 0.1; done
        rm -f ${flag}'`).catch(() => {});
      await expect.poll(async () => (await db.one<{ ready: boolean }>('select (pg_stat_file($1, true)).size is not null as ready', [flag])).ready, { timeout: 10_000 }).toBe(true);
      const run = await python.spawn('migrator.py', ['--options', JSON.stringify({ bundle: file.path, takeover: true, lock_wait: 60 })], { name: 'migrator-lingers', env: { DURABO_DSN: db.directUrl } });
      await run.waitForLine(new RegExp(`waiting for the migration lock: session ${pid} of the owner holds Durabo's migration lock .*and was asked to end \\(pg_terminate_backend\\), but was still there 1 s later`), { timeoutMs: 60_000 });
      expect(await db.query('select 1 from pg_stat_activity where pid = $1', [pid]), 'the holder outlived its termination').toHaveLength(1);
      await release();
      await copying;
      const exit = await run.waitForExit({ timeoutMs: 90_000 });
      expect(exit.code, run.output()).toBe(0);
      expect(last(run.output('out'))).toMatchObject({ schema_version: 2 });
      // The holder ends once its program sees the flag gone, during the client's pause between calls
      // or in the next call's own wait: that call answers acquired or taken over.
      expect(run.output()).not.toMatch(/MigrationLockHeld|the migration lock is held/);
      expect(run.output().match(/waiting for the migration lock: /g) ?? [], 'each advice is logged once').toHaveLength(1);
      await gone(db, pid);
      await lockIsFree(db);
    } finally {
      await release().catch(() => {});
      await stuck.end().catch(() => {});
      file.cleanup();
    }
  });

  // Python round 12, item 11 (decided): migrate() installs on 3F000, then runs the loop. Two runs
  // racing on an empty database both pass call 1 while the install's transaction-level advisory
  // lock is held here; once it is free, one installs and the other, waiting on that lock, finds the
  // install committed and only runs the loop.
  test('two migrate() calls racing on an empty database: both find no Durabo, and only one installs; the other finds the install and runs the loop', { timeout: 180_000 }, async ({ db, python }) => {
    const file = bundleFile(await bundleWith(db, [{ name: 'noop', steps: [FINISH] }]));
    try {
      await withEmptyDatabase(async (url) => {
        const gate = new pg.Client({ connectionString: url });
        gate.on('error', () => {});
        await gate.connect();
        try {
          await gate.query('begin');
          await gate.query("select pg_advisory_xact_lock(hashtext('durabo.migrate'))");
          const runs = [1, 2].map((n) => migrator(python, urlWith(url, `py-e17-race-${n}`), ['--options', JSON.stringify({ bundle: file.path })]));
          const waiting = "select count(*)::int as n from pg_locks where locktype = 'advisory' and not granted"
            + ' and database = (select oid from pg_database where datname = current_database())';
          await expect.poll(async () => (await gate.query<{ n: number }>(waiting)).rows[0]!.n, { timeout: 60_000 }).toBe(2);
          expect((await gate.query("select count(*)::int as n from pg_namespace where nspname in ('durabo', 'durabo_v1')")).rows).toEqual([{ n: 0 }]);
          await gate.query('commit');
          const done = await Promise.all(runs);
          for (const run of done) {
            expect(run.code, run.log).toBe(0);
            expect(run.out).toMatchObject({ schema_version: 2, migrations: [{ version: 1, status: 'installed' }, { version: 2 }] });
          }
          expect(done.map((run) => run.out.installed).sort()).toEqual([false, true]);
          expect(done.filter((run) => run.log.includes('installed the Durabo engine'))).toHaveLength(1);
          const rows = await gate.query('select version, recorded_by from durabo.migrations order by version');
          expect(rows.rows).toEqual([{ version: 1, recorded_by: 'install' }, { version: 2, recorded_by: 'load' }]);
        } finally {
          await gate.end().catch(() => {});
        }
      });
    } finally {
      file.cleanup();
    }
  });

  test('a role that isn\'t the owner is refused at the first call, and a tampered bundle at the call that checks its migrations; neither writes anything', { timeout: 120_000 }, async ({ db, python }) => {
    const bundle = await bundleWith(db, [{ name: 'noop', steps: [FINISH] }]);
    const file = bundleFile(bundle);
    const tampered = structuredClone(bundle);
    tampered.migrations[1]!.name = 'noop, renamed under its checksum';
    const bad = bundleFile(tampered);
    try {
      await withLoginRoles(db, ['stranger'], async ({ stranger }) => {
        const refused = await migrator(python, stranger!.url, ['--options', JSON.stringify({ bundle: file.path })]);
        expect(refused.out).toMatchObject({ error: 'MigrationError', sqlstate: '42501', call: 'machinery_version' });
        expect(String(refused.out.message)).toContain("only the owner of Durabo's schemas migrates");
      });
      const damaged = await migrator(python, db.directUrl, ['--options', JSON.stringify({ bundle: bad.path })]);
      expect(damaged.out).toMatchObject({ error: 'MigrationError', sqlstate: '22023', call: 'migrate_load' });
      expect(String(damaged.out.message)).toContain('the bundle is damaged');
      expect(await db.query('select version from durabo.migrations order by version')).toEqual([{ version: 1 }]);
      await lockIsFree(db);
    } finally {
      file.cleanup();
      bad.cleanup();
    }
  });

  test('every exit closes the session: after a load that fails, and after a dry run that fails, another session takes the lock at once', { timeout: 120_000 }, async ({ db, python }) => {
    const empty = bundleFile('{}');
    try {
      for (const dry_run of [false, true]) {
        const failed = await migrator(python, db.directUrl, ['--options', JSON.stringify({ bundle: empty.path, dry_run })]);
        expect(failed.out).toMatchObject({ error: 'MigrationError', sqlstate: '22023' });
        await lockIsFree(db);
      }
    } finally {
      empty.cleanup();
    }
  });

  test('a dry run writes nothing, and the run then does what it planned, step by step', { timeout: 180_000 }, async ({ db, python }) => {
    await db.query("select durabo_v1.put_queue('e17')");
    await db.query("select durabo_v1.enqueue('e17', 'job', '{}') from generate_series(1, 600)");
    const file = bundleFile(await bundleWith(db, [{ name: 'demo', steps: DEMO }]));
    const state = async (): Promise<unknown> => [
      await db.query('select * from durabo.migrations order by version'),
      await db.query('select * from durabo.migration_steps order by version, step'),
      await db.query("select count(*)::int as n from pg_attribute where attrelid = 'durabo.tasks'::regclass and attname = 'e17_bucket'"),
    ];
    try {
      const before = await state();
      const dry = await migrator(python, db.directUrl, ['--cli', 'migrate', '--json', '--dry-run', '--bundle', file.path]);
      expect(dry.code, dry.log).toBe(0);
      expect(dry.out).toMatchObject({ dry_run: true, installed: false, schema_version: null, migrations: [{ version: 1, status: 'installed' }, { version: 2, status: 'registered' }] });
      const plan = dry.out.plan as { version: number; step: number; kind: string; next: string; lock_budget_ms: number | null }[];
      expect(plan.map((p) => `${p.version}.${p.step} ${p.kind} ${p.next}`)).toEqual(['2.1 tx run', '2.2 nontx run', '2.3 batch run', '2.4 check run', '2.5 tx run', '2.6 tx run']);
      expect(plan.map((p) => p.lock_budget_ms)).toEqual([300, null, null, null, null, null]);
      expect(await state()).toEqual(before);
      await lockIsFree(db);
      const run = await migrator(python, db.directUrl, ['--options', JSON.stringify({ bundle: file.path })]);
      const done = [...new Set((run.out.ran ?? []).filter((r) => r.phase === 'run').map((r) => `${r.version}.${r.step} ${r.kind} run`))];
      expect(done).toEqual(plan.map((p) => `${p.version}.${p.step} ${p.kind} ${p.next}`));
    } finally {
      file.cleanup();
    }
  });

  test('a migration recorded here that can never complete is replaced by the bundle\'s release that lists its checksum: status replaced, then applied', { timeout: 120_000 }, async ({ db, python }) => {
    const gate: Step = { kind: 'check', statement: 'select 1 where false', message: 'the gate never clears', locks: 'AccessShareLock', lock_budget_ms: 0, timeout_ms: 5_000 };
    const first = await bundleWith(db, [{ name: 'gated', steps: [gate, FINISH] }]);
    const file = bundleFile(first);
    const fixed = { version: 2, name: 'gated, fixed', replaces: [String(first.migrations[1]!.checksum)], steps: [{ ...gate, statement: 'select 1' }, FINISH] };
    const second = releaseBundle();
    second.migrations.push({ ...fixed, checksum: await checksum(db, fixed) });
    const replacement = bundleFile(second);
    try {
      const stuck = await migrator(python, db.directUrl, ['--options', JSON.stringify({ bundle: file.path })]);
      expect(stuck.out).toMatchObject({ error: 'MigrationError', sqlstate: '55000', version: 2, step: 1 });
      expect(String(stuck.out.message)).toContain('the gate never clears');
      const run = await migrator(python, db.directUrl, ['--options', JSON.stringify({ bundle: replacement.path })]);
      expect(run.out).toMatchObject({ migrations: [{ version: 1, status: 'installed' }, { version: 2, name: 'gated, fixed', status: 'replaced' }], schema_version: 2 });
      expect(ran(run.out)).toEqual(['2.1 check run done', '2.2 tx run applied']);
    } finally {
      file.cleanup();
      replacement.cleanup();
    }
  });

  test('call 6 counts errors in a row: a batch\'s every report resets the count, so errors between committed runs never stop it; twenty in a row do', { timeout: 120_000 }, async ({ db, python }) => {
    await db.query('create sequence public.e17_seq');
    // Odd calls fail with 40001; even ones commit a run of the batch (a row: again) until the 44th.
    await db.query(`create function public.e17_tick(p_fail_all boolean) returns boolean language plpgsql as $$
      declare n bigint := nextval('public.e17_seq');
      begin
        if p_fail_all or n % 2 = 1 then raise exception using errcode = '40001', message = 'e17 test: a serialization failure'; end if;
        return n < 44;
      end $$`);
    const batch = (failAll: boolean): Step => ({ kind: 'batch', statement: `select 1 from public.e17_tick(${String(failAll)}) as t (more) where more`, locks: 'AccessShareLock', lock_budget_ms: 0, timeout_ms: 5_000 });
    const interleaved = bundleFile(await bundleWith(db, [{ name: 'flaky batch', steps: [batch(false), FINISH] }]));
    try {
      const run = await migrator(python, db.directUrl, ['--fast-backoff', '--options', JSON.stringify({ bundle: interleaved.path })]);
      expect(run.code, run.log).toBe(0);
      expect(ran(run.out).filter((r) => r === '2.1 batch run again')).toHaveLength(21);
      expect(await db.one('select last_value::int as n from public.e17_seq')).toEqual({ n: 44 }); // 22 failures, 21 agains, the end
    } finally {
      interleaved.cleanup();
    }
    await db.query("select setval('public.e17_seq', 1000)");
    const streak = bundleFile(await bundleWith(db, [{ name: 'flaky batch', steps: [batch(false), FINISH] }, { name: 'failing batch', steps: [batch(true), FINISH] }]));
    try {
      const run = await migrator(python, db.directUrl, ['--fast-backoff', '--options', JSON.stringify({ bundle: streak.path })]);
      expect(run.out).toMatchObject({ error: 'MigrationError', sqlstate: '40001', version: 3, step: 1 });
      expect(String(run.out.message)).toContain('gave up after 20 such errors in a row');
      expect(await db.one('select last_value::int as n from public.e17_seq')).toEqual({ n: 1020 });
    } finally {
      streak.cleanup();
    }
  });

  test('an async migrate() cancelled while it waits for the lock closes its session before the cancellation returns', { timeout: 120_000 }, async ({ db, python }) => {
    const file = bundleFile(await bundleWith(db, [{ name: 'noop', steps: [FINISH] }]));
    const stuck = await db.session();
    try {
      expect((await stuck.query('select status from durabo.migrate_lock()')).rows).toEqual([{ status: 'acquired' }]);
      const application = uniqueApplicationName('py-e17-cancel');
      const run = await migrator(python, urlWith(db.directUrl, application), ['--cancel-after', '1.5', '--options', JSON.stringify({ bundle: file.path, lock_wait: 30 })]);
      expect(run.out).toMatchObject({ outcome: 'cancelled' });
      expect(await db.query('select pid from pg_stat_activity where application_name = $1', [application])).toEqual([]);
    } finally {
      await stuck.end().catch(() => {});
      file.cleanup();
    }
  });

  test('the wheel ships the bundle and the install files byte for byte, and migrate() installs from them', { timeout: 180_000 }, async ({ python }) => {
    const dir = mkdtempSync(join(tmpdir(), 'durabo-wheel-'));
    try {
      execFileSync(join(REPO_ROOT, 'sdk', 'python', 'scripts', 'build.sh'), [join(dir, 'dist')], { stdio: 'pipe' });
      const wheel = readdirSync(join(dir, 'dist')).find((f) => f.endsWith('.whl'));
      expect(wheel).toBeDefined();
      execFileSync('unzip', ['-q', join(dir, 'dist', wheel!), '-d', join(dir, 'site')]);
      expect(readFileSync(join(dir, 'site', 'durabo', 'sql', 'migrations', 'bundle.json'))).toEqual(readFileSync(join(REPO_ROOT, 'sql', 'migrations', 'bundle.json')));
      const install = readdirSync(join(REPO_ROOT, 'sql', 'durabo')).filter((f) => f.endsWith('.sql')).sort();
      expect(readdirSync(join(dir, 'site', 'durabo', 'sql', 'durabo')).sort()).toEqual(install);
      for (const f of install) expect(readFileSync(join(dir, 'site', 'durabo', 'sql', 'durabo', f)).equals(readFileSync(join(REPO_ROOT, 'sql', 'durabo', f))), f).toBe(true);
      await withEmptyDatabase(async (url) => {
        const run = await migrator(python, url, ['--packaged', join(dir, 'site')]);
        expect(run.out).toMatchObject({ installed: true, migrations: [{ version: 1, status: 'installed' }], schema_version: 1, module: join(dir, 'site', 'durabo', '_migrate.py') });
      });
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
