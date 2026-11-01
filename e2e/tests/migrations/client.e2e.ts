// The client's rules that every client builds from the loop's text (E17, Astra's E17 S1 to S3): a
// committed report, a batch's again included, resets the errors in a row, and the run stops at the
// 20th; every exit cleans up, by closing a session the client opened or by the finalizer on one the
// caller owns, the error that ended the run reported first; one deadline bounds the whole lock
// acquisition, the own-login takeover's wait included; and a client that carries the install files
// installs them where nothing is installed. Contract: "Upgrades and history (E17)", "The loop", calls
// 1, 2 and 6 and "Every exit".

import pg from 'pg';

import { engineSql } from '../../fixtures/db.ts';
import { expect, test } from '../../fixtures/index.ts';
import type { TestDb } from '../../fixtures/index.ts';
import { backendPidOf } from '../../support/backends.ts';
import { migrate } from '../../support/migrate.ts';
import type { MigrateOptions, MigrateResult } from '../../support/migrate.ts';
import { sqlError, withScratch } from '../security/helpers.ts';
import { FINISH, bundleWith, checksum, gone, lingering, releaseBundle, withLoginRoles } from './helpers.ts';
import type { Step } from './helpers.ts';

const outcome = (run: MigrateResult): string[] => run.events.map((e) => `${e.step} ${e.phase} ${e.status}`);
const RETRY = "do $$ begin raise exception using errcode = '40001', message = 'e17 retry'; end $$";

/** A batch that deletes one row of ripresa.e17_rows a run, over `rows` rows. */
async function oneRowBatch(db: TestDb, rows: number): Promise<string> {
  await db.query(`create table ripresa.e17_rows (k int primary key); insert into ripresa.e17_rows select generate_series(1, ${rows})`);
  const batch: Step = {
    kind: 'batch',
    statement: 'delete from ripresa.e17_rows where k = (select min(k) from ripresa.e17_rows)',
    locks: 'RowExclusiveLock',
    lock_budget_ms: 0,
    timeout_ms: 5_000,
  };
  return JSON.stringify(await bundleWith(db, [{ name: 'one row a run', steps: [batch, FINISH] }]));
}

test('a committed report resets the errors in a row, a batch\'s again included: 30 serialization failures, each after a committed run, and the batch finishes (Astra\'s E17 S1)', async ({ db }) => {
  const bundle = await oneRowBatch(db, 30);
  let attempts = 0;
  const run = await migrate({
    url: db.directUrl,
    bundle,
    backoffMs: 0,
    hook: async (point, client, row) => {
      // Every second run of the batch fails with a real 40001, so every error follows a committed run.
      if (point === 'statement' && row?.step === 1 && ++attempts % 2 === 0) await client.query(RETRY);
    },
  });
  expect(run.events.filter((e) => e.status === '40001').length).toBe(30);
  expect(outcome(run).slice(-2)).toEqual(['1 run done', '2 run applied']);
  expect(await db.query('select count(*)::int as n from ripresa.e17_rows')).toEqual([{ n: 0 }]);
});

test('a run stops once 20 attempts in a row have failed, at the 20th error (Astra\'s E17 S1)', async ({ db }) => {
  const bundle = await oneRowBatch(db, 3);
  const error = await sqlError(
    migrate({
      url: db.directUrl,
      bundle,
      backoffMs: 0,
      hook: async (point, client, row) => {
        if (point === 'statement' && row?.step === 1) await client.query(RETRY);
      },
    }),
  );
  expect([error?.code, error?.message]).toEqual(['40001', 'migration 2 step 1 (batch, run) failed: 40001: e17 retry, after 20 failed attempts in a row, so the run stops']);
  expect(await db.query('select attempts, last_error from ripresa.migration_steps where version = 2 and step = 1')).toEqual([
    { attempts: 20, last_error: '40001: e17 retry' },
  ]);
  expect(await db.query('select count(*)::int as n from ripresa.e17_rows')).toEqual([{ n: 3 }]);
});

/** The release bundle and a migration whose checksum is wrong: migrate_adopt passes it, migrate_load refuses it. */
async function damaged(db: TestDb): Promise<string> {
  const bundle = await bundleWith(db, [{ name: 'damaged', steps: [FINISH] }]);
  bundle.migrations[1]!.checksum = await checksum(db, { version: 2, name: 'another', steps: [FINISH] });
  return JSON.stringify(bundle);
}

/** Whether another session can take the migration lock now, releasing it again. */
async function free(db: TestDb): Promise<string> {
  const other = await db.session();
  const status = (await other.query<{ status: string }>('select status from ripresa.migrate_lock()')).rows[0]!.status;
  await other.query('select ripresa.migrate_unlock()');
  return status;
}

test('every exit releases the lock: a session the client opened is closed after a load that fails and after a failed dry run (Astra\'s E17 S2)', async ({ db }) => {
  const bundle = await damaged(db);
  for (const dryRun of [false, true]) {
    const error = await sqlError(migrate({ url: db.directUrl, bundle, dryRun }));
    expect([error?.code, (error?.message ?? '').startsWith('migrate_load failed: 22023: migration 2: the bundle says checksum')]).toEqual(['22023', true]);
    expect(await free(db)).toBe('acquired');
  }
});

test('on a session the caller owns, every exit runs the finalizer: a load that fails, a failed dry run, a hook that throws inside a step, and a lock taken only in part (Astra\'s E17 S2)', async ({ db }) => {
  const s = await db.session();
  const pid = backendPidOf(s)!;
  const before = (await s.query("select current_setting('client_connection_check_interval') as c, current_setting('lock_timeout') as l, current_setting('role') as r")).rows[0];
  const used: pg.Client[] = [];
  /** The caller's session after a run: its keys, its transaction state and the settings the loop changed. */
  const after = async (): Promise<unknown> => ({
    keys: (await s.query<{ n: number }>('select ripresa.migration_locks_mine() as n')).rows[0]!.n,
    state: (await db.query<{ state: string }>('select state from pg_stat_activity where pid = $1', [pid]))[0]?.state,
    settings: (await s.query("select current_setting('client_connection_check_interval') as c, current_setting('lock_timeout') as l, current_setting('role') as r")).rows[0],
    lock: await free(db),
  });
  const clean = { keys: 0, state: 'idle', settings: before, lock: 'acquired' };
  const bundle = await damaged(db);
  for (const dryRun of [false, true]) {
    const error = await sqlError(migrate({ url: db.directUrl, session: s, bundle, dryRun, hook: (_point, client) => void used.push(client) }));
    expect([dryRun, error?.code]).toEqual([dryRun, '22023']);
    expect(await after()).toEqual(clean);
  }
  // A hook that throws inside a step's transaction, after its statement: a cancellation.
  const column: Step = { kind: 'tx', statement: 'alter table ripresa.tasks add column e17_c int', locks: 'RowExclusiveLock', lock_budget_ms: 0, timeout_ms: 5_000 };
  const good = JSON.stringify(await bundleWith(db, [{ name: 'a column', steps: [column, FINISH] }]));
  const cancelled = await sqlError(
    migrate({
      url: db.directUrl,
      session: s,
      bundle: good,
      hook: (point) => {
        if (point === 'report') throw new Error('cancelled');
      },
    }),
  );
  expect(cancelled?.message).toBe('cancelled');
  expect(await after()).toEqual(clean);
  expect(await db.query("select count(*)::int as n from pg_attribute where attrelid = 'ripresa.tasks'::regclass and attname = 'e17_c'")).toEqual([{ n: 0 }]);
  // Key 71 held by another session: key 70 is taken, then the deadline passes.
  const holder = await db.session();
  await holder.query('select pg_advisory_lock(ripresa.lock_space(), ripresa.maintenance_lock_key())');
  const partial = await sqlError(migrate({ url: db.directUrl, session: s, bundle: good, lockWaitMs: 1_000 }));
  expect(partial?.code).toBe('55P03');
  expect((await s.query<{ n: number }>('select ripresa.migration_locks_mine() as n')).rows[0]!.n).toBe(0);
  expect((await holder.query<{ taken: boolean }>('select pg_try_advisory_lock(ripresa.lock_space(), ripresa.migration_lock_key()) as taken')).rows[0]!.taken).toBe(true);
  await holder.query('select pg_advisory_unlock_all()');
  // The run itself, on the same session, which stays open for its caller.
  const done = await migrate({ url: db.directUrl, session: s, bundle: good, hook: (_point, client) => void used.push(client) });
  expect(done.schemaVersion).toBe(2);
  expect(await after()).toEqual(clean);
  expect(used.length > 0 && used.every((c) => c === s)).toBe(true);
});

test('one deadline bounds the whole acquisition: an own-login session that doesn\'t end stops the run with 55P03 naming it, and the finalizer sets the role back (Astra\'s E17 S3)', async () => {
  await withScratch(async (scratch) => {
    await scratch.install();
    const admin = await scratch.session();
    const bundle = JSON.stringify(releaseBundle());
    await withLoginRoles(scratch, ['member'], async ({ member }) => {
      await admin.query(`grant "${scratch.owner}" to "${member!.name}"`);
      const stuck = new pg.Client({ connectionString: member!.url, application_name: 'e17-stuck' });
      stuck.on('error', () => {});
      await stuck.connect();
      const mine = new pg.Client({ connectionString: member!.url, application_name: 'e17-mine' });
      mine.on('error', () => {});
      await mine.connect();
      try {
        await stuck.query("select set_config('role', $1, false)", [scratch.owner]);
        const pid = (await stuck.query<{ pid: number }>('select pg_backend_pid() as pid')).rows[0]!.pid;
        expect((await stuck.query('select status from ripresa.migrate_lock()')).rows).toEqual([{ status: 'acquired' }]);
        // The server can't keep a terminated backend alive: the client's lookup says it is still there.
        const error = await sqlError(
          migrate({ url: member!.url, session: mine, role: scratch.owner, bundle, takeover: true, lockWaitMs: 1_000, sessionAlive: async () => true }),
        );
        expect([error?.code, error?.message]).toEqual(['55P03', `session ${pid}, which holds the migration lock, didn't end before the lock's deadline`]);
        expect((await mine.query('select current_user as u, ripresa.migration_locks_mine() as n')).rows).toEqual([{ u: member!.name, n: 0 }]);
      } finally {
        await stuck.end().catch(() => {});
        await mine.end().catch(() => {});
      }
    });
  });
});

test('the own-login takeover keeps the deadline within about 100 ms when the session it ends lingers: pg_terminate_backend without its timeout, then a look every 50 ms (round 6)', async () => {
  await withScratch(async (scratch) => {
    await scratch.install();
    const admin = await scratch.session();
    const bundle = JSON.stringify(releaseBundle());
    await withLoginRoles(scratch, ['member'], async ({ member }) => {
      await admin.query(`grant "${scratch.owner}" to "${member!.name}"`);
      await admin.query(`grant pg_execute_server_program to "${member!.name}"`);
      const stuck = new pg.Client({ connectionString: member!.url, application_name: 'e17-lingers' });
      stuck.on('error', () => {});
      await stuck.connect();
      try {
        await stuck.query("select set_config('role', $1, false)", [scratch.owner]);
        const pid = (await stuck.query<{ pid: number }>('select pg_backend_pid() as pid')).rows[0]!.pid;
        expect((await stuck.query('select status from ripresa.migrate_lock()')).rows).toEqual([{ status: 'acquired' }]);
        // A session that can't end for about 3 s once signalled (helpers.ts's lingering, which
        // waits until its program ignores the signal: before round 7 the test could signal it first
        // on a busy machine, and the session ended at once).
        await stuck.query('set role none');
        const { copying } = await lingering(stuck, admin, 3);
        let start = 0;
        const error = await sqlError(
          migrate({ url: member!.url, role: scratch.owner, bundle, takeover: true, lockWaitMs: 1_000, hook: (point) => void (point === 'lock' && (start = performance.now())) }),
        );
        // From the call to migrate_lock, which starts the deadline, to the end of the run's cleanup.
        const late = Math.round(performance.now() - start - 1_000);
        expect({ code: error?.code, message: error?.message, late: late < 100 ? 'under 100 ms' : `${late} ms` }).toEqual({
          code: '55P03',
          message: `session ${pid}, which holds the migration lock, didn't end before the lock's deadline`,
          late: 'under 100 ms',
        });
        await copying;
      } finally {
        await stuck.end().catch(() => {});
      }
    });
  });
});

/** A run's error and how long after its deadline it ended, from the call to migrate_lock that starts it to the end of the cleanup. */
async function timedRun(options: MigrateOptions & { lockWaitMs: number }): Promise<{ code: string | undefined; message: string | undefined; late: string }> {
  let start = 0;
  const error = await sqlError(migrate({ ...options, hook: (point) => void (point === 'lock' && (start = performance.now())) }));
  const late = Math.round(performance.now() - start - options.lockWaitMs);
  return { code: error?.code, message: error?.message, late: late < 150 ? 'under 150 ms' : `${late} ms` };
}

test('one deadline bounds every acquisition call: a look for the ended session slower than the time left is canceled by statement_timeout, and the run stops with 55P03 within the deadline plus 150 ms instead of taking the lock late (Astra\'s F1)', async () => {
  await withScratch(async (scratch) => {
    await scratch.install();
    const bundle = JSON.stringify(releaseBundle());
    // The holder logged in as the client's own login role and set its role to the owner, so the
    // takeover is the client's own (held by your login role).
    const holder = await scratch.session(true);
    const pid = (await holder.query<{ pid: number }>('select pg_backend_pid() as pid')).rows[0]!.pid;
    expect((await holder.query('select status from ripresa.migrate_lock()')).rows).toEqual([{ status: 'acquired' }]);
    // Astra's control: each look waits 250 ms before it reads pg_stat_activity; the deadline is 50 ms.
    const slow = async (client: pg.Client, p: number): Promise<boolean> => {
      await client.query('select pg_sleep(0.25)');
      return (await client.query('select 1 from pg_stat_activity where pid = $1', [p])).rows.length > 0;
    };
    expect(await timedRun({ url: scratch.directUrl, role: scratch.owner, bundle, takeover: true, lockWaitMs: 50, sessionAlive: slow })).toEqual({
      code: '55P03',
      message: `session ${pid}, which holds the migration lock, didn't end before the lock's deadline`,
      late: 'under 150 ms',
    });
    // It took nothing: the next run takes the lock at once.
    expect((await migrate({ url: scratch.directUrl, role: scratch.owner, bundle, lockWaitMs: 1_000 })).schemaVersion).toBe(1);
  });
});

test('a held wait and the owner\'s takeover each end within the deadline plus 150 ms: migrate_lock runs under statement_timeout set to the time left, so the engine\'s wait for a session that lingers is cut at the deadline (round 7, F1)', async ({ db }) => {
  const bundle = JSON.stringify(releaseBundle());
  const stuck = new pg.Client({ connectionString: db.directUrl, application_name: 'e17-lingers' });
  stuck.on('error', () => {});
  await stuck.connect();
  try {
    const pid = (await stuck.query<{ pid: number }>('select pg_backend_pid() as pid')).rows[0]!.pid;
    expect((await stuck.query('select status from ripresa.migrate_lock()')).rows).toEqual([{ status: 'acquired' }]);
    // A held wait: the client asks about once a second, then stops at the deadline.
    expect(await timedRun({ url: db.directUrl, bundle, lockWaitMs: 1_300 })).toEqual({
      code: '55P03',
      message:
        `the migration lock is held: session ${pid} of the owner holds Ripresa's migration lock (advisory key (1380536402, 70)): another migration, ` +
        `a maintenance pass, or a client that lost its connection. Wait for it, or end it with select pg_terminate_backend(${pid}), or take over ` +
        '(the owner may end its own sessions)',
      late: 'under 150 ms',
    });
    // The owner's takeover of a session that lingers once it is asked to end: the engine waits for it
    // up to about 1 s, and statement_timeout cancels that call at the 600 ms deadline.
    const { copying } = await lingering(stuck, await db.session(), 6);
    expect(await timedRun({ url: db.directUrl, bundle, takeover: true, lockWaitMs: 600 })).toEqual({
      code: '55P03',
      message: "the lock's deadline passed before migrate_lock answered",
      late: 'under 150 ms',
    });
    await copying;
    await gone(db, pid);
  } finally {
    await stuck.end().catch(() => {});
  }
});

test('a client that carries the install files installs them where nothing is installed, in one transaction that records the base, and starts again at call 1; a dry run never installs (round 6)', async ({ db }) => {
  await withScratch(async (scratch) => {
    const column: Step = { kind: 'tx', statement: 'alter table ripresa.tasks add column e17_c int', locks: 'RowExclusiveLock', lock_budget_ms: 0, timeout_ms: 5_000 };
    const bundle = JSON.stringify(await bundleWith(db, [{ name: 'a column', steps: [column, FINISH] }]));
    const install = engineSql().files.map((f) => f.text);
    const admin = await scratch.session();
    const nothing = 'this database has no Ripresa install: install the engine first';
    const without = await sqlError(migrate({ url: scratch.directUrl, role: scratch.owner, bundle }));
    expect([without?.code, without?.message]).toEqual(['3F000', nothing]);
    const dry = await sqlError(migrate({ url: scratch.directUrl, role: scratch.owner, bundle, install, dryRun: true }));
    expect([dry?.code, dry?.message]).toEqual(['3F000', `${nothing}; a run would install it from the files this client carries`]);
    expect((await admin.query("select count(*)::int as n from pg_namespace where nspname in ('ripresa', 'ripresa_v1')")).rows).toEqual([{ n: 0 }]);
    const lines: string[] = [];
    const run = await migrate({ url: scratch.directUrl, role: scratch.owner, bundle, install, log: (line) => lines.push(line) });
    expect(lines.slice(0, 2)).toEqual(['installed the engine, which recorded the bundle\'s base migration', 'machinery 1']);
    expect(run.loaded.map((m) => `${m.version} ${m.status}`)).toEqual(['1 installed', '2 registered']);
    expect(run.schemaVersion).toBe(2);
    expect((await admin.query('select version, recorded_by, applied_at is not null as applied from ripresa.migrations order by version')).rows).toEqual([
      { version: 1, recorded_by: 'install', applied: true },
      { version: 2, recorded_by: 'load', applied: true },
    ]);
    expect((await admin.query("select pg_get_userbyid(nspowner) as owner from pg_namespace where nspname = 'ripresa'")).rows).toEqual([{ owner: scratch.owner }]);
  });
});
