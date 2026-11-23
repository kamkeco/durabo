// Who migrates (E17, review F12): every migrate_* function checks for the owner, even for a role
// someone granted EXECUTE; every call that changes something checks that its session holds the
// migration lock; a role that isn't the owner can still take the lock's advisory key, since
// advisory locks need no privilege, so the client names the session that holds it and says who
// can end it (ADR 0009, "Who may hold the lock"); a stuck session of the owner is taken over; and a
// condition counts only objects the owner owns, so a role granted CREATE on the schemas can't fake
// a postcondition, and a migration doesn't finish while one holds it (review R2). Contract:
// "Upgrades and history (E17)", "The loop".

import pg from 'pg';

import { expect, test } from '../../fixtures/index.ts';
import { MigrationError, migrate } from '../../support/migrate.ts';
import { sqlError, withScratch } from '../security/helpers.ts';
import { FINISH, bundleWith, gone, indexState, lingering, releaseBundle, steps, withLoginRoles } from './helpers.ts';
import type { Step } from './helpers.ts';

const CALLS = [
  'select * from ripresa.migrate_lock()',
  'select ripresa.migrate_unlock()',
  'select ripresa.migrate_adopt($1::jsonb)',
  'select * from ripresa.migrate_load($1::jsonb)',
  'select * from ripresa.migrate_next()',
  'select ripresa.migrate_begin(2, 1)',
  'select ripresa.migrate_started(2, 1)',
  'select ripresa.migrate_done(2, 1, 0)',
  'select ripresa.migrate_cleaned(2, 1)',
  "select ripresa.migrate_failed(2, 1, 'x')",
  'select * from ripresa.migrate_plan()',
  'select ripresa.migration_finish()',
  // The internal helpers that change state check too (review N4).
  'select ripresa.migration_step_for(2, 1)',
  'select ripresa.migration_step_finish(2, 1, false)',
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
          `session ${pid} of role ${squatter!.name}, which isn't Ripresa's owner or a member of it, holds Ripresa's migration lock (advisory key (1380536402, 70)): ` +
          "it isn't a migrator. Its own role, a superuser or a member of pg_signal_backend can end it with " +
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

test('the engine\'s takeover waits at most about 1 s for the session it ends: one still there after pg_terminate_backend is answered held, naming it, and the lock is taken once it is gone (round 7)', async ({ db }) => {
  const stuck = new pg.Client({ connectionString: db.directUrl, application_name: 'e17-lingers' });
  stuck.on('error', () => {});
  await stuck.connect();
  try {
    const { pid, owner } = (await stuck.query<{ pid: number; owner: string }>('select pg_backend_pid() as pid, current_user as owner')).rows[0]!;
    expect((await stuck.query('select status from ripresa.migrate_lock()')).rows).toEqual([{ status: 'acquired' }]);
    // A holder that can't end for about 6 s once signalled: the takeover waited up to 5 s, twice.
    const { copying } = await lingering(stuck, await db.session(), 6);
    const s = await db.session();
    // The takeover is audited first, in a call of its own that signals nothing (re-review D2b-1).
    expect((await s.query('select status, pid from ripresa.migrate_lock(true)')).rows).toEqual([{ status: 'takeover', pid }]);
    const start = performance.now();
    const held = (await s.query('select status, pid, holder, application, advice from ripresa.migrate_lock(true)')).rows[0];
    const ms = Math.round(performance.now() - start);
    expect({ ...held, ms: ms < 1_500 ? 'under 1.5 s' : `${ms} ms` }).toEqual({
      status: 'held',
      pid,
      holder: owner,
      application: 'e17-lingers',
      advice:
        `session ${pid} of the owner holds Ripresa's migration lock (advisory key (1380536402, 70)) and was asked to end (pg_terminate_backend), ` +
        'but was still there 1 s later, likely blocked in a write or a program that ignores the signal: it ends once that returns. ' +
        'Ask again, within your deadline, to take over once it is gone',
      ms: 'under 1.5 s',
    });
    expect((await s.query('select ripresa.migration_locks_mine() as n')).rows).toEqual([{ n: 0 }]);
    // Once the session has ended, the lock is free.
    await copying;
    await gone(db, pid);
    expect((await s.query('select status from ripresa.migrate_lock(true)')).rows).toEqual([{ status: 'acquired' }]);
    expect((await s.query('select ripresa.migrate_unlock() as u')).rows).toEqual([{ u: 'released' }]);
  } finally {
    await stuck.end().catch(() => {});
  }
});

test('a stuck client that logged in as a member of the owner and set its role to it is named as a migrator, and a client of that login takes it over as the login role, never another login\'s session (review R1)', async () => {
  await withScratch(async (scratch) => {
    await scratch.install();
    const admin = await scratch.session();
    const migration = { version: 2, name: 'noop', steps: [FINISH] };
    const sum = (await admin.query<{ sum: string }>('select ripresa.migration_checksum($1::jsonb) as sum', [JSON.stringify(migration)])).rows[0]!.sum;
    const bundle = releaseBundle();
    bundle.migrations.push({ ...migration, checksum: sum });
    const text = JSON.stringify(bundle);
    await withLoginRoles(scratch, ['member'], async ({ member }) => {
      await admin.query(`grant "${scratch.owner}" to "${member!.name}"`);
      // The review's P2 a: a client logged in as the member, its role set to the owner (the
      // client's role option), holds the lock and is stuck.
      const stuck = new pg.Client({ connectionString: member!.url, application_name: 'e17-stuck' });
      stuck.on('error', () => {});
      await stuck.connect();
      try {
        await stuck.query("select set_config('role', $1, false)", [scratch.owner]);
        const { pid } = (await stuck.query<{ pid: number }>('select pg_backend_pid() as pid')).rows[0]!;
        expect((await stuck.query('select status from ripresa.migrate_lock()')).rows).toEqual([{ status: 'acquired' }]);

        // A client of another login (the test's role, its role set to the owner) is told what the
        // session is and who can end it, and its takeover doesn't end it.
        const advice =
          `session ${pid} of role ${member!.name}, a member of the owner, likely a migration client that set its role to the owner, holds ` +
          `Ripresa's migration lock (advisory key (1380536402, 70)). Wait for it, or end it with select pg_terminate_backend(${pid}): ${member!.name} itself ` +
          `(connected without SET ROLE), a superuser or a member of pg_signal_backend can; a client that logs in as ${member!.name} takes over on request`;
        const other = await sqlError(migrate({ url: scratch.directUrl, role: scratch.owner, bundle: text, takeover: true, lockWaitMs: 1_500 }));
        expect([other?.code, other?.message]).toEqual(['55P03', `the migration lock is held: ${advice}`]);
        expect((await admin.query('select 1 from pg_stat_activity where pid = $1', [pid])).rows.length).toBe(1);

        // P2 a2: a client of the same login, its role set to the owner, takes over: it ends the
        // stuck session as its login role, sets its role again, and migrates.
        const lines: string[] = [];
        const run = await migrate({ url: member!.url, role: scratch.owner, bundle: text, takeover: true, log: (line) => lines.push(line) });
        expect(run.schemaVersion).toBe(2);
        expect(lines).toContain(`took the migration lock over from session ${pid}`);
        expect((await admin.query('select 1 from pg_stat_activity where pid = $1', [pid])).rows.length).toBe(0);
        expect((await admin.query('select version, applied_at is not null as applied from ripresa.migrations order by version')).rows).toEqual([
          { version: 1, applied: true },
          { version: 2, applied: true },
        ]);
      } finally {
        await stuck.end().catch(() => {});
      }
    });
  });
});

test('a role granted all on both schemas can\'t satisfy a condition with a decoy of its own, so its index doesn\'t get a nontx step recorded done, and the migration doesn\'t finish while it holds CREATE (review R2)', async ({ db }) => {
  const build: Step = {
    kind: 'nontx',
    statement: 'create index concurrently e17_decoy_idx on ripresa.tasks (id)',
    verify: { index_valid: 'ripresa.e17_decoy_idx' },
    cleanup: 'drop index concurrently if exists ripresa.e17_decoy_idx',
    cleanup_effect: 'undoes',
    locks: 'ShareUpdateExclusiveLock',
    lock_budget_ms: 0,
    timeout_ms: 60_000,
  };
  const bundle = JSON.stringify(await bundleWith(db, [{ name: 'decoy', steps: [build, FINISH] }]));
  await withLoginRoles(db, ['decoy'], async ({ decoy }) => {
    // The review's P1: an administrator grants a role all on both schemas, which configure_grants
    // never does; the role still can't call a migrate_* function, but it can create objects there.
    await db.query(`grant all on schema ripresa, ripresa_v1 to "${decoy!.name}"`);
    const asDecoy = async (sql: string): Promise<void> => {
      const c = new pg.Client({ connectionString: decoy!.url });
      c.on('error', () => {});
      await c.connect();
      try {
        await c.query(sql);
      } finally {
        await c.end().catch(() => {});
      }
    };
    await asDecoy(`create table ripresa.e17_decoy (k int);
      create index e17_decoy_idx on ripresa.e17_decoy (k);
      create function ripresa.e17_decoy_fn(integer) returns int language sql as 'select 1'`);
    const holds = async (condition: unknown): Promise<boolean> =>
      (await db.one<{ v: boolean }>('select ripresa.migration_condition_holds($1::jsonb) as v', [JSON.stringify(condition)])).v;
    // Another role's objects are as good as none, for every kind of condition.
    expect({
      relation: await holds({ relation: 'ripresa.e17_decoy' }),
      index_valid: await holds({ index_valid: 'ripresa.e17_decoy_idx' }),
      column: await holds({ column: ['ripresa.e17_decoy', 'k'] }),
      function: await holds({ function: 'ripresa.e17_decoy_fn(integer)' }),
      no_relation: await holds({ no_relation: 'ripresa.e17_decoy' }),
      no_index: await holds({ no_index: 'ripresa.e17_decoy_idx' }),
      no_column: await holds({ no_column: ['ripresa.e17_decoy', 'k'] }),
      no_function: await holds({ no_function: 'ripresa.e17_decoy_fn(integer)' }),
    }).toEqual({ relation: false, index_valid: false, column: false, function: false, no_relation: true, no_index: true, no_column: true, no_function: true });

    // While the role holds CREATE, no step runs: migrate_lock refuses with the finish's message
    // (review follow-up 1).
    const open = `migration: only the owner of Ripresa's schemas (ripresa) may create objects in them, but CREATE is granted on schema ripresa to ${decoy!.name}, schema ripresa_v1 to ${decoy!.name}: revoke it (configure_grants does), then migrate again`;
    const locked = await sqlError(migrate({ url: db.directUrl, bundle }));
    expect([locked?.code, locked?.message]).toEqual(['42501', `migrate_lock failed: 42501: ${open}`]);
    expect(await steps(db, 2)).toEqual([]);

    // CREATE revoked, the decoys stay. The step isn't done before it runs: it runs, and its
    // statement meets the decoy's name.
    await db.query(`revoke create on schema ripresa, ripresa_v1 from "${decoy!.name}"`);
    const first = await sqlError(migrate({ url: db.directUrl, bundle }));
    expect(first?.code).toBe('42P07');
    expect(await steps(db, 2)).toEqual([
      { step: 1, started: true, done: false, attempts: 1, cleanups: 0 },
      { step: 2, started: false, done: false, attempts: 0, cleanups: 0 },
    ]);

    // Without the decoy the index is built; CREATE granted again during the run, the finish refuses.
    await asDecoy('drop table ripresa.e17_decoy; drop function ripresa.e17_decoy_fn(integer)');
    const second = await sqlError(
      migrate({
        url: db.directUrl,
        bundle,
        hook: async (point, _client, row) => {
          if (point === 'statement' && row?.step === 2) await db.query(`grant create on schema ripresa, ripresa_v1 to "${decoy!.name}"`);
        },
      }),
    );
    expect([second?.code, second?.message]).toEqual(['42501', `migration 2 step 2 (tx, run) failed: 42501: ${open}`]);
    expect(await indexState(db, 'ripresa.e17_decoy_idx')).toBe('valid');
    expect((await steps(db, 2)).map((s) => s.done)).toEqual([true, false]);
    await db.query(`revoke create on schema ripresa, ripresa_v1 from "${decoy!.name}"`);
    expect((await migrate({ url: db.directUrl, bundle })).schemaVersion).toBe(2);
  });
});

test('migrate_lock refuses while a role other than the owner holds CREATE on either schema, PUBLIC included, with the finish\'s message, before it takes the lock (review follow-up 1)', async ({ db }) => {
  const bundle = JSON.stringify(await bundleWith(db, [{ name: 'noop', steps: [FINISH] }]));
  const message = (grants: string): string =>
    `migration: only the owner of Ripresa's schemas (ripresa) may create objects in them, but CREATE is granted on ${grants}: revoke it (configure_grants does), then migrate again`;
  const s = await db.session();
  const mine = async (): Promise<number> => (await s.query<{ n: number }>('select ripresa.migration_locks_mine() as n')).rows[0]!.n;
  await withLoginRoles(db, ['creator'], async ({ creator }) => {
    for (const [grantee, named] of [[`"${creator!.name}"`, creator!.name], ['public', 'PUBLIC']] as const) {
      await db.query(`grant create on schema ripresa_v1 to ${grantee}`);
      try {
        const direct = await sqlError(s.query('select * from ripresa.migrate_lock()'));
        expect([direct?.code, direct?.message, await mine()]).toEqual(['42501', message(`schema ripresa_v1 to ${named}`), 0]);
        const run = await sqlError(migrate({ url: db.directUrl, bundle }));
        expect([run?.code, run?.message]).toEqual(['42501', `migrate_lock failed: 42501: ${message(`schema ripresa_v1 to ${named}`)}`]);
      } finally {
        await db.query(`revoke create on schema ripresa_v1 from ${grantee}`);
      }
    }
    // USAGE alone is no CREATE.
    await db.query(`grant usage on schema ripresa, ripresa_v1 to "${creator!.name}"`);
    expect((await s.query('select status from ripresa.migrate_lock()')).rows).toEqual([{ status: 'acquired' }]);
    await s.query('select ripresa.migrate_unlock()');
    expect((await migrate({ url: db.directUrl, bundle })).schemaVersion).toBe(2);
  });
});

test('CREATE granted to PUBLIC: the finish refuses, naming PUBLIC, and revokes nothing without a word (review S1)', async ({ db }) => {
  const open = (schemas: string): string =>
    "migration: only the owner of Ripresa's schemas (ripresa) may create objects in them, but CREATE is granted on " +
    `${schemas}: revoke it (configure_grants does), then migrate again`;
  // The review's probe: PUBLIC is grantee 0, which has no pg_roles row.
  const s = await db.session();
  await s.query('begin');
  await s.query('grant create on schema ripresa to public');
  const direct = await sqlError(s.query('select ripresa.migration_finish()'));
  expect([direct?.code, direct?.message]).toEqual(['42501', open('schema ripresa to PUBLIC')]);
  await s.query('rollback');

  // Through the loop: granted between the migration's steps, before its finish step runs.
  const noop: Step = { kind: 'tx', statement: 'select 1', locks: 'AccessShareLock', lock_budget_ms: 0, timeout_ms: 5_000 };
  const bundle = JSON.stringify(await bundleWith(db, [{ name: 'public', steps: [noop, FINISH] }]));
  const publicCreate = async (): Promise<boolean[]> =>
    (await db.query<{ c: boolean }>("select has_schema_privilege('public', n, 'create') as c from unnest(array['ripresa', 'ripresa_v1']) as n")).map((r) => r.c);
  try {
    const failed = await sqlError(
      migrate({
        url: db.directUrl,
        bundle,
        hook: async (point, _client, row) => {
          if (point === 'statement' && row?.step === 2) await db.query('grant create on schema ripresa, ripresa_v1 to public');
        },
      }),
    );
    expect([failed?.code, failed?.message]).toEqual([
      '42501',
      `migration 2 step 2 (tx, run) failed: 42501: ${open('schema ripresa to PUBLIC, schema ripresa_v1 to PUBLIC')}`,
    ]);
    // Refused, not revoked: the operator learns of the grant, and it is still there.
    expect(await publicCreate()).toEqual([true, true]);
    expect((await steps(db, 2)).map((x) => x.done)).toEqual([true, false]);
  } finally {
    await db.query('revoke create on schema ripresa, ripresa_v1 from public');
  }
  expect((await migrate({ url: db.directUrl, bundle })).schemaVersion).toBe(2);
  expect(await publicCreate()).toEqual([false, false]);
});
