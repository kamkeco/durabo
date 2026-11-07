// The migration loop runs at READ COMMITTED (E17 round 7, Astra's S2-R6). Every migrate_* function
// refuses REPEATABLE READ and SERIALIZABLE with 25000 before it reads anything, a dry run's calls
// included: at those levels a call reads the catalogs and the migrations through its transaction's
// snapshot, which can be older than the migration lock and than a grant, so migrate_lock and a
// step's converging report missed a GRANT CREATE on ripresa_v1 committed after it (Astra's trace),
// and adopt, load and next would read the records as they were before another session's run or a
// change of the installation (round 5's traces, from autocommit.e2e.ts, which expected 40001 and
// now expect 25000). machinery_version() and schema_version() answer at every level, and so does
// migrate_unlock (round 8), which reads only the session's own rows of pg_locks and releases its own
// advisory keys, so a finalizer can release the lock whatever level it has set back. Contract:
// section 3, "Snapshots" (the isolation restrictions), and "Upgrades and history (E17)", "The loop".

import { engineSql } from '../../fixtures/db.ts';
import { expect, test } from '../../fixtures/index.ts';
import { migrate } from '../../support/migrate.ts';
import type { MigrateOptions } from '../../support/migrate.ts';
import { quoteIdent, sqlError, withRoles, withScratch } from '../security/helpers.ts';
import { FINISH, bundleWith, releaseBundle, steps } from './helpers.ts';
import type { Step } from './helpers.ts';

const LEVELS = ['repeatable read', 'serializable'] as const;

const refused = (call: string, level: string): string => `migrations: ${call}: Ripresa's migration loop runs at READ COMMITTED, not ${level.toUpperCase()}`;

/** A hook that sets the session's level once the client has set READ COMMITTED, before migrate_lock. */
const at =
  (level: string): NonNullable<MigrateOptions['hook']> =>
  async (point, client) => {
    if (point === 'lock') await client.query(`set default_transaction_isolation = '${level}'`);
  };

/** Every migrate_* call but migrate_unlock, with the arguments migration 2's first step would take. */
const CALLS: readonly (readonly [string, string])[] = [
  ['migrate_lock', 'select * from ripresa.migrate_lock()'],
  ['migrate_adopt', 'select ripresa.migrate_adopt($1::jsonb)'],
  ['migrate_load', 'select * from ripresa.migrate_load($1::jsonb)'],
  ['migrate_next', 'select * from ripresa.migrate_next()'],
  ['migrate_begin', 'select ripresa.migrate_begin(2, 1)'],
  ['migrate_started', 'select ripresa.migrate_started(2, 1)'],
  ['migrate_done', 'select ripresa.migrate_done(2, 1, 0)'],
  ['migrate_cleaned', 'select ripresa.migrate_cleaned(2, 1)'],
  ['migrate_failed', "select ripresa.migrate_failed(2, 1, 'x')"],
  ['migrate_plan', 'select * from ripresa.migrate_plan()'],
];

/** Astra's step: a tx step that changes a row. */
const MARK: Step = { kind: 'tx', statement: 'update ripresa.e17_mark set x = x + 1', locks: 'RowExclusiveLock', lock_budget_ms: 0, timeout_ms: 5_000 };

test('every migrate_* call but migrate_unlock refuses REPEATABLE READ and SERIALIZABLE with 25000 before it reads anything, in a session that holds the lock, and so does the client\'s run and dry run; machinery_version and schema_version answer at every level; the READ COMMITTED loop runs as before', async ({ db }) => {
  await db.query('create table ripresa.e17_mark (x int); insert into ripresa.e17_mark values (0)');
  const bundle = JSON.stringify(await bundleWith(db, [{ name: 'a mark', steps: [MARK, FINISH] }]));
  // A session that holds the lock, migration 2 registered, at READ COMMITTED.
  const s = await db.session();
  expect((await s.query('select status from ripresa.migrate_lock()')).rows).toEqual([{ status: 'acquired' }]);
  expect((await s.query('select version, status from ripresa.migrate_load($1::jsonb)', [bundle])).rows).toEqual([
    { version: 1, status: 'installed' },
    { version: 2, status: 'registered' },
  ]);
  const seen: unknown[] = [];
  for (const level of LEVELS) {
    for (const [call, sql] of CALLS) {
      await s.query(`begin isolation level ${level}`);
      const error = await sqlError(s.query(sql, sql.includes('$1') ? [bundle] : []));
      await s.query('rollback');
      seen.push({ level, call, code: error?.code, message: error?.message });
    }
    await s.query(`begin isolation level ${level}`);
    seen.push({ level, versions: (await s.query('select ripresa.machinery_version() as machinery, ripresa.schema_version() as schema')).rows });
    await s.query('rollback');
  }
  expect(seen).toEqual(
    LEVELS.flatMap((level) => [...CALLS.map(([call]) => ({ level, call, code: '25000', message: refused(call, level) })), { level, versions: [{ machinery: 1, schema: 1 }] }]),
  );
  // The refusals changed nothing: the lock is still held, and no step ran.
  expect((await s.query('select ripresa.migration_locks_mine() as n')).rows).toEqual([{ n: 2 }]);
  expect((await steps(db, 2)).map((x) => `${x.step} ${x.done ? 'done' : 'not done'} ${x.attempts}`)).toEqual(['1 not done 0', '2 not done 0']);
  expect((await s.query('select ripresa.migrate_unlock() as u')).rows).toEqual([{ u: 'released' }]);
  // The client on a session at those levels stops at its first call, its dry run too.
  for (const level of LEVELS) {
    for (const dryRun of [false, true]) {
      const error = await sqlError(migrate({ url: db.directUrl, bundle, dryRun, hook: at(level) }));
      expect({ level, dryRun, code: error?.code, message: error?.message }).toEqual({ level, dryRun, code: '25000', message: `migrate_lock failed: 25000: ${refused('migrate_lock', level)}` });
    }
  }
  expect((await steps(db, 2)).map((x) => x.done)).toEqual([false, false]);
  expect(await db.query('select x from ripresa.e17_mark')).toEqual([{ x: 0 }]);
  // At READ COMMITTED, the loop as before.
  const run = await migrate({ url: db.directUrl, bundle });
  expect(run.events.map((e) => `${e.step} ${e.kind} ${e.status}`)).toEqual(['1 tx done', '2 tx applied']);
  expect(await db.query('select x from ripresa.e17_mark')).toEqual([{ x: 1 }]);
});

test('migrate_unlock releases keys 70 and 71 at REPEATABLE READ and at SERIALIZABLE, in a transaction of that level and in autocommit with that default level set back, as a finalizer may (round 8; 25000 before)', async ({ db }) => {
  const s = await db.session();
  const pid = (await s.query<{ p: number }>('select pg_backend_pid() as p')).rows[0]!.p;
  const held = async (): Promise<number[]> =>
    (
      await db.query<{ key: number }>(
        `select objid::int as key from pg_locks
         where locktype = 'advisory' and pid = $1 and granted and objsubid = 2 and classid = ripresa.lock_space()::oid order by objid`,
        [pid],
      )
    ).map((r) => r.key);
  const seen: unknown[] = [];
  for (const level of LEVELS) {
    for (const how of ['transaction', 'default'] as const) {
      await s.query("set default_transaction_isolation = 'read committed'");
      expect((await s.query('select status from ripresa.migrate_lock()')).rows).toEqual([{ status: 'acquired' }]);
      const before = await held();
      if (how === 'transaction') await s.query(`begin isolation level ${level}`);
      else await s.query(`set default_transaction_isolation = '${level}'`);
      const answers: unknown[] = [];
      for (let i = 0; i < 2; i += 1) {
        const error = await sqlError(s.query('select ripresa.migrate_unlock() as u, current_setting(\'transaction_isolation\') as level').then((r) => answers.push(r.rows[0])));
        if (error !== null) answers.push({ code: error.code, message: error.message });
      }
      if (how === 'transaction') await s.query('commit');
      seen.push({ level, how, before, answers, after: await held() });
    }
  }
  expect(seen).toEqual(
    LEVELS.flatMap((level) =>
      (['transaction', 'default'] as const).map((how) => ({
        level,
        how,
        before: [70, 71],
        answers: [
          { u: 'released', level },
          { u: 'not held', level },
        ],
        after: [],
      })),
    ),
  );
});

for (const level of LEVELS) {
  test(`at ${level}, Astra's trace is refused at migrate_lock with 25000, so no step commits while a GRANT CREATE on ripresa_v1 committed after the transaction's snapshot stands (S2-R6); at READ COMMITTED migrate_lock refuses that grant with 42501`, async ({ db }) => {
    await db.query('create table ripresa.e17_mark (x int); insert into ripresa.e17_mark values (0)');
    const bundle = JSON.stringify(await bundleWith(db, [{ name: 'a mark', steps: [MARK, FINISH] }]));
    await withRoles(db, ['outsider'], async ({ outsider }) => {
      const a = await db.session();
      await a.query(`begin isolation level ${level}`);
      await a.query('select count(*) from pg_namespace');
      // Another session grants CREATE on ripresa_v1 and commits, after A's snapshot.
      await db.query(`grant create on schema ripresa_v1 to ${quoteIdent(outsider!)}`);
      const trace: string[] = [];
      for (const sql of [
        'select status from ripresa.migrate_lock()',
        'select * from ripresa.migrate_load($1::jsonb)',
        'select version, step from ripresa.migrate_next()',
        'select ripresa.migrate_begin(2, 1)',
        'update ripresa.e17_mark set x = x + 1',
        'select ripresa.migrate_done(2, 1)',
      ]) {
        const error = await sqlError(a.query(sql, sql.includes('$1') ? [bundle] : []));
        trace.push(error === null ? 'ok' : `${error.code}${error.code === '25000' ? `: ${error.message}` : ''}`);
      }
      trace.push((await a.query('commit')).command);
      expect(trace).toEqual([`25000: ${refused('migrate_lock', level)}`, '25P02', '25P02', '25P02', '25P02', '25P02', 'ROLLBACK']);
      expect((await a.query('select ripresa.migration_locks_mine() as n')).rows).toEqual([{ n: 0 }]);
      expect(await steps(db, 2)).toEqual([]);
      expect(await db.query('select x from ripresa.e17_mark')).toEqual([{ x: 0 }]);
      expect(await db.query("select has_schema_privilege($1, 'ripresa_v1', 'create') as c", [outsider])).toEqual([{ c: true }]);
      // At READ COMMITTED, migrate_lock reads the grant and refuses before it takes the lock.
      const error = await sqlError(migrate({ url: db.directUrl, bundle }));
      expect([error?.code, error?.message]).toEqual([
        '42501',
        `migrate_lock failed: 42501: migration: only the owner of Ripresa's schemas (ripresa) may create objects in them, but CREATE is granted on schema ripresa_v1 to ${outsider}: revoke it (configure_grants does), then migrate again`,
      ]);
      await db.query(`revoke create on schema ripresa_v1 from ${quoteIdent(outsider!)}`);
      expect((await migrate({ url: db.directUrl, bundle })).schemaVersion).toBe(2);
      expect(await db.query('select x from ripresa.e17_mark')).toEqual([{ x: 1 }]);
    });
  });

  test(`at ${level}, migrate_lock, migrate_load and migrate_next in a transaction whose snapshot is older than another session's run are refused with 25000 before they read anything, in a session that holds the lock, instead of missing the migration that session registered (round 5's trace, 40001 then)`, async ({ db }) => {
    const release = JSON.stringify(releaseBundle());
    const newer = JSON.stringify(await bundleWith(db, [{ name: 'registered by a newer client', steps: [FINISH] }]));
    // An old snapshot first, exported by a transaction that stays open; then B, a newer client,
    // registers migration 2 and stops before its step.
    const old = await db.session();
    await old.query(`begin isolation level ${level}`);
    const snapshot = (await old.query<{ s: string }>('select pg_export_snapshot() as s')).rows[0]!.s;
    const stopped = await sqlError(
      migrate({
        url: db.directUrl,
        bundle: newer,
        hook: (point) => {
          if (point === 'statement') throw new Error('stopped');
        },
      }),
    );
    expect(stopped?.message).toBe('stopped');
    expect((await steps(db, 2)).map((s) => s.done)).toEqual([false]);
    // A takes the lock, which B released, then makes each call in a transaction that reads through
    // the old snapshot, older than the lock, where migration 2 isn't registered.
    const a = await db.session();
    expect((await a.query('select status from ripresa.migrate_lock()')).rows).toEqual([{ status: 'acquired' }]);
    const stale = async <T>(run: () => Promise<T>): Promise<T> => {
      await a.query(`begin isolation level ${level}`);
      await a.query(`set transaction snapshot '${snapshot}'`);
      try {
        return await run();
      } finally {
        await a.query('rollback');
      }
    };
    expect(await stale(async () => (await a.query('select count(*)::int as n from ripresa.migrations')).rows)).toEqual([{ n: 1 }]);
    const seen: unknown[] = [];
    for (const [call, sql] of [
      ['migrate_lock', 'select status from ripresa.migrate_lock()'],
      ['migrate_load', 'select * from ripresa.migrate_load($1::jsonb)'],
      ['migrate_next', 'select * from ripresa.migrate_next()'],
    ] as const) {
      const error = await stale(() => sqlError(a.query(sql, call === 'migrate_load' ? [release] : [])));
      seen.push([call, error?.code, error?.message]);
    }
    expect(seen).toEqual(['migrate_lock', 'migrate_load', 'migrate_next'].map((call) => [call, '25000', refused(call, level)]));
    await old.query('rollback');
    expect((await a.query('select ripresa.migration_locks_mine() as n')).rows).toEqual([{ n: 2 }]);
    expect((await a.query('select ripresa.migrate_unlock() as u')).rows).toEqual([{ u: 'released' }]);
    // At READ COMMITTED the newer client finishes.
    expect((await migrate({ url: db.directUrl, bundle: newer })).schemaVersion).toBe(2);
  });
}

test('an adoption in a transaction whose snapshot is older than a change of the installation is refused with 25000 before it reads the installation, instead of recording the protocol as it was, and so is a dry run at REPEATABLE READ; at READ COMMITTED the adoption reads the installation as it is (round 5\'s trace, 40001 then)', async () => {
  await withScratch(async (scratch) => {
    const a = await scratch.session(true);
    const files = engineSql().files;
    await a.query('begin');
    for (const file of files.filter((f) => !/^97\d_/.test(f.name))) await a.query(file.text);
    await a.query('commit');
    await a.query('begin');
    for (const file of files.filter((f) => /^97\d_/.test(f.name))) await a.query(file.text);
    await a.query('commit');
    const release = JSON.stringify(releaseBundle());
    // The lock as a REPEATABLE READ transaction's first statement, which takes its snapshot: refused.
    await a.query('begin isolation level repeatable read');
    const locked = await sqlError(a.query('select status from ripresa.migrate_lock()'));
    expect([locked?.code, locked?.message]).toEqual(['25000', refused('migrate_lock', 'repeatable read')]);
    await a.query('rollback');
    // A takes the lock; an old snapshot is exported by a transaction that stays open; then B changes
    // the installation, and A adopts in a transaction that reads through the old snapshot.
    expect((await a.query('select status from ripresa.migrate_lock()')).rows).toEqual([{ status: 'acquired' }]);
    const old = await scratch.session(true);
    await old.query('begin isolation level repeatable read');
    const snapshot = (await old.query<{ s: string }>('select pg_export_snapshot() as s')).rows[0]!.s;
    const b = await scratch.session(true);
    await b.query('update ripresa.installation set protocol = 2');
    await a.query('begin isolation level repeatable read');
    await a.query(`set transaction snapshot '${snapshot}'`);
    const adopted = await sqlError(a.query('select ripresa.migrate_adopt($1::jsonb)', [release]));
    await a.query('rollback');
    await old.query('rollback');
    expect([adopted?.code, adopted?.message]).toEqual(['25000', refused('migrate_adopt', 'repeatable read')]);
    // At READ COMMITTED it reads the installation as B left it, which isn't the base's.
    const changed = await sqlError(a.query('select ripresa.migrate_adopt($1::jsonb)', [release]));
    expect([changed?.code, changed?.message]).toEqual([
      '55000',
      'migrate_adopt: migration 1 adopts an install of protocol 1; this one was installed with protocol 2 and speaks up to 1',
    ]);
    await a.query('select ripresa.migrate_unlock()');
    expect((await a.query('select count(*)::int as n from ripresa.migrations')).rows).toEqual([{ n: 0 }]);
    await b.query('update ripresa.installation set protocol = 1');
    const client = { url: scratch.directUrl, role: scratch.owner, bundle: release };
    const dryRr = await sqlError(migrate({ ...client, dryRun: true, hook: at('repeatable read') }));
    expect([dryRr?.code, dryRr?.message]).toEqual(['25000', `migrate_lock failed: 25000: ${refused('migrate_lock', 'repeatable read')}`]);
    // At READ COMMITTED the dry run adopts in its rolled-back transaction, and the run adopts.
    const dry = await migrate({ ...client, dryRun: true });
    expect([dry.adopt, dry.loaded.map((m) => m.status)]).toEqual(['adopted', ['adopted']]);
    expect((await a.query('select count(*)::int as n from ripresa.migrations')).rows).toEqual([{ n: 0 }]);
    const run = await migrate(client);
    expect([run.adopt, run.schemaVersion]).toEqual(['adopted', 1]);
  });
});
