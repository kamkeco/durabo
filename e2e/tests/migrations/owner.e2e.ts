// Who migrates (E17, review F12): every migrate_* function checks for the owner, even for a role
// someone granted EXECUTE; every call that changes something checks that its session holds the
// migration lock; a role that isn't the owner can still take the lock's advisory key, since
// advisory locks need no privilege, so the client names the session that holds it and says who
// can end it (ADR 0009, "Who may hold the lock"); a stuck session of the owner is taken over.
// Contract: "Upgrades and history (E17)", "The loop".

import pg from 'pg';

import { expect, test } from '../../fixtures/index.ts';
import { MigrationError, migrate } from '../../support/migrate.ts';
import { sqlError } from '../security/helpers.ts';
import { FINISH, bundleWith, gone, releaseBundle, withLoginRoles } from './helpers.ts';

const CALLS = [
  'select * from ripresa.migrate_lock()',
  'select ripresa.migrate_unlock()',
  'select ripresa.migrate_adopt($1::jsonb)',
  'select * from ripresa.migrate_load($1::jsonb)',
  'select * from ripresa.migrate_next()',
  'select ripresa.migrate_started(2, 1)',
  'select ripresa.migrate_done(2, 1, 0)',
  'select ripresa.migrate_cleaned(2, 1)',
  "select ripresa.migrate_failed(2, 1, 'x')",
  'select * from ripresa.migrate_plan()',
  'select ripresa.migration_finish()',
];

test('every migrate_* function refuses a role that isn\'t the owner, even one granted every privilege on them (review F12)', async ({ db }) => {
  const bundle = JSON.stringify(releaseBundle());
  await withLoginRoles(db, ['granted'], async ({ granted }) => {
    // Defence in depth: someone grants a role the schema and every function in it.
    await db.query(`grant usage on schema ripresa to "${granted!.name}"`);
    await db.query(`grant execute on all functions in schema ripresa to "${granted!.name}"`);
    await db.query(`grant select, insert, update on all tables in schema ripresa to "${granted!.name}"`);
    const s = await db.session();
    await s.query(`set role "${granted!.name}"`);
    for (const call of CALLS) {
      const error = await sqlError(s.query(call, call.includes('$1') ? [bundle] : []));
      expect({ call, code: error?.code, message: error?.message }).toEqual({
        call,
        code: '42501',
        message: `migrations: only the owner of Ripresa's schemas (ripresa) migrates; connected as ${granted!.name}`,
      });
    }
    await s.query('reset role');
  });
});

test('a role mapped as a worker gets no further than the schema, and the client says only the owner migrates', async ({ db }) => {
  await withLoginRoles(db, ['worker'], async ({ worker }) => {
    await db.query('select * from ripresa_v1.configure_grants($1::jsonb)', [JSON.stringify({ worker: [worker!.name] })]);
    const error = await sqlError(migrate({ url: worker!.url, bundle: JSON.stringify(releaseBundle()) }));
    expect(error?.code).toBe('42501');
    expect(error?.message).toBe("only the owner of Ripresa's schemas migrates: permission denied for schema ripresa");
  });
});

test('every call that changes something needs the migration lock in its session', async ({ db }) => {
  const s = await db.session();
  for (const call of CALLS.filter((c) => !/migrate_lock|migrate_unlock|migrate_plan|migration_finish/.test(c))) {
    const error = await sqlError(s.query(call, call.includes('$1') ? [JSON.stringify(releaseBundle())] : []));
    expect({ call, code: error?.code, message: error?.message }).toEqual({
      call,
      code: '55000',
      message: "migrations: this session doesn't hold the migration lock: call ripresa.migrate_lock() first",
    });
  }
});

test('a role that isn\'t the owner can take the migration lock\'s key: the client names its session and who can end it, and doesn\'t take it over (review F12)', async ({ db }) => {
  const bundle = JSON.stringify(await bundleWith(db, [{ name: 'noop', steps: [FINISH] }]));
  await withLoginRoles(db, ['squatter'], async ({ squatter }) => {
    const s = await db.session();
    const intruder = new pg.Client({ connectionString: squatter!.url, application_name: 'e17-squatter' });
    intruder.on('error', () => {});
    await intruder.connect();
    try {
      const { pid } = (await intruder.query<{ pid: number }>('select pg_backend_pid() as pid, pg_advisory_lock(1380536402, 70)')).rows[0]!;
      const held = (await s.query('select status, pid, holder, application, advice from ripresa.migrate_lock(true)')).rows[0];
      expect(held).toEqual({
        status: 'held',
        pid,
        holder: squatter!.name,
        application: 'e17-squatter',
        advice:
          `session ${pid} of role ${squatter!.name}, which isn't Ripresa's owner, holds Ripresa's migration lock (advisory key (1380536402, 70)): ` +
          "it isn't a migrator. A superuser, or a member of pg_signal_backend, can end it with " +
          `select pg_terminate_backend(${pid}); find who runs it from its application name and address in pg_stat_activity`,
      });
      await s.query('select ripresa.migrate_unlock()');
      const failed = await migrate({ url: db.directUrl, bundle, lockWaitMs: 1_500, takeover: true }).then(
        () => null,
        (error: unknown) => error as MigrationError,
      );
      expect(failed instanceof MigrationError).toBe(true);
      expect(failed?.code).toBe('55P03');
      expect(failed?.message).toBe(`the migration lock is held: ${held?.advice}`);
      expect((await db.query('select 1 from pg_stat_activity where pid = $1', [pid])).length).toBe(1);
    } finally {
      await intruder.end().catch(() => {});
    }
    // Once that session ends, the run goes on.
    expect((await migrate({ url: db.directUrl, bundle })).schemaVersion).toBe(2);
  });
});

test('a session of the owner left holding the lock is waited for, and taken over on request', async ({ db }) => {
  const bundle = JSON.stringify(await bundleWith(db, [{ name: 'noop', steps: [FINISH] }]));
  const stuck = await db.session();
  const { pid } = (await stuck.query<{ pid: number }>('select pg_backend_pid() as pid')).rows[0]!;
  expect((await stuck.query('select status from ripresa.migrate_lock()')).rows).toEqual([{ status: 'acquired' }]);
  // The maintenance key too: a migration holds both.
  expect((await db.query("select objid::int as key from pg_locks where locktype = 'advisory' and pid = $1 and classid = 1380536402 order by 1", [pid]))).toEqual([
    { key: 70 },
    { key: 71 },
  ]);
  const lines: string[] = [];
  const waited = await sqlError(migrate({ url: db.directUrl, bundle, lockWaitMs: 1_200, log: (line) => lines.push(line) }));
  expect(waited?.code).toBe('55P03');
  expect(lines.some((line) => line.startsWith(`waiting for the migration lock: session ${pid} of the owner holds Ripresa's migration lock`))).toBe(true);
  const run = await migrate({ url: db.directUrl, bundle, takeover: true, log: (line) => lines.push(line) });
  expect(run.schemaVersion).toBe(2);
  expect(lines).toContain(`took the migration lock over from session ${pid}`);
  await gone(db, pid);
});
