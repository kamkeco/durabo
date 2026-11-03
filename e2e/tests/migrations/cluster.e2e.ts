// A step never changes the cluster's roles, memberships, role and database settings, tablespaces,
// parameter privileges or databases (E17 round 7, after Astra's S1-R6). They belong to the
// operator, and other sessions change them at any moment, so the bundle test can't compare them:
// every converging report in a tx, batch or check step's transaction refuses, with 42501, a step
// whose transaction wrote a row of pg_authid, pg_auth_members, pg_db_role_setting, pg_tablespace,
// pg_parameter_acl, pg_database, pg_shdescription or pg_shseclabel since migrate_begin, by the
// backend's own counts, and nothing of the step commits; a batch's again gate counts them too.
// Round 6's membership tests are in rolemap.e2e.ts. Contract: "Upgrades and history (E17)", "What
// the engine guarantees".

import { expect, test } from '../../fixtures/index.ts';
import { migrate } from '../../support/migrate.ts';
import { quoteIdent, sqlError, withRoles, withScratch } from '../security/helpers.ts';
import { FINISH, bundleWith, clusterRefusal, steps } from './helpers.ts';
import type { Step } from './helpers.ts';

const tx = (statement: string): Step => ({ kind: 'tx', statement, locks: 'RowExclusiveLock', lock_budget_ms: 0, timeout_ms: 5_000 });
const batch = (statement: string): Step => ({ kind: 'batch', statement, locks: 'RowExclusiveLock', lock_budget_ms: 0, timeout_ms: 5_000 });

/** A change a step makes to the cluster: the catalog it writes, and a one-row query of what it changes. */
interface Change {
  readonly change: string;
  readonly statement: (role: string, database: string) => string;
  readonly catalog: string;
  readonly state: (role: string) => string;
}

const roleSettings = (role: string): string =>
  `select count(*)::int as n from pg_db_role_setting as s join pg_roles as r on r.oid = s.setrole where r.rolname = '${role}'`;

const CHANGES: readonly Change[] = [
  { change: 'ALTER ROLE ... SET', statement: (r) => `alter role ${quoteIdent(r)} set work_mem = '1MB'`, catalog: 'pg_db_role_setting', state: roleSettings },
  {
    change: 'ALTER ROLE ... IN DATABASE ... SET',
    statement: (r, d) => `alter role ${quoteIdent(r)} in database ${quoteIdent(d)} set work_mem = '1MB'`,
    catalog: 'pg_db_role_setting',
    state: roleSettings,
  },
  {
    change: 'CREATE ROLE',
    statement: (r) => `create role ${quoteIdent(`${r}_created`)} nologin`,
    catalog: 'pg_authid',
    state: (r) => `select count(*)::int as n from pg_roles where rolname = '${r}_created'`,
  },
  {
    change: 'COMMENT ON ROLE',
    statement: (r) => `comment on role ${quoteIdent(r)} is 'e17'`,
    catalog: 'pg_shdescription',
    state: (r) => `select shobj_description(to_regrole('${r}'), 'pg_authid') as comment`,
  },
  {
    change: 'GRANT SET ON PARAMETER',
    statement: (r) => `grant set on parameter work_mem to ${quoteIdent(r)}`,
    catalog: 'pg_parameter_acl',
    state: (r) =>
      `select exists (select 1 from pg_parameter_acl as p cross join aclexplode(p.paracl) as a where p.parname = 'work_mem' and a.grantee = to_regrole('${r}')) as granted`,
  },
  {
    change: 'ALTER DATABASE ... SET',
    statement: (_r, d) => `alter database ${quoteIdent(d)} set work_mem = '1MB'`,
    catalog: 'pg_db_role_setting',
    // The test database has settings of its own already: the row's settings change, not its count.
    state: () =>
      "select coalesce((select s.setconfig::text from pg_db_role_setting as s join pg_database as d on d.oid = s.setdatabase where d.datname = current_database() and s.setrole = 0), '') as settings",
  },
  {
    change: 'GRANT CREATE ON TABLESPACE pg_default',
    statement: (r) => `grant create on tablespace pg_default to ${quoteIdent(r)}`,
    catalog: 'pg_tablespace',
    state: (r) => `select has_tablespace_privilege('${r}', 'pg_default', 'CREATE') as granted`,
  },
  {
    change: 'GRANT CREATE ON DATABASE',
    statement: (r, d) => `grant create on database ${quoteIdent(d)} to ${quoteIdent(r)}`,
    catalog: 'pg_database',
    state: (r) => `select has_database_privilege('${r}', current_database(), 'CREATE') as granted`,
  },
];

for (const c of CHANGES) {
  test(`a tx step that runs ${c.change} fails its report with 42501 naming ${c.catalog}: nothing of the step commits`, async ({ db }) => {
    await withRoles(db, ['target'], async ({ target }) => {
      const role = target!;
      try {
        const statement = c.statement(role, db.name);
        const before = await db.query(c.state(role));
        // The query sees the change: run in a transaction rolled back, it reads something else.
        const s = await db.session();
        await s.query('begin');
        await s.query(statement);
        const during = (await s.query(c.state(role))).rows;
        await s.query('rollback');
        expect(during).not.toEqual(before);
        const bundle = JSON.stringify(await bundleWith(db, [{ name: c.change, steps: [tx(statement), FINISH] }]));
        const error = await sqlError(migrate({ url: db.directUrl, bundle }));
        expect([error?.code, error?.message]).toEqual(['42501', `migration 2 step 1 (tx, run) failed: 42501: ${clusterRefusal(c.catalog)}`]);
        expect((await steps(db, 2)).map((x) => `${x.step} ${x.done ? 'done' : 'not done'} ${x.attempts}`)).toEqual(['1 not done 1', '2 not done 0']);
        expect(await db.query(c.state(role))).toEqual(before);
      } finally {
        await db.query(`drop role if exists ${quoteIdent(`${role}_created`)}`);
      }
    });
  });
}

test("a batch run that changes its own role's settings fails its again report with 42501: the again gate counts pg_db_role_setting, so a non-superuser owner's report converges and refuses it, and nothing commits", async ({ db }) => {
  await withScratch(async (scratch) => {
    // A non-superuser owner, which can't turn track_counts off, and a run whose session writes no
    // other catalog before the batch (its function is there before the run): the again report
    // converges, and so checks the cluster, only because its counts saw pg_db_role_setting written.
    await scratch.install();
    const owner = await scratch.session(true);
    const admin = await scratch.session();
    const settings = 'select count(*)::int as n from pg_db_role_setting as s join pg_roles as r on r.oid = s.setrole where r.rolname = current_user';
    await owner.query(
      `create function ripresa.e17_setting() returns setof int language plpgsql as $$ begin if (${settings}) = 0 then ` +
        "alter role current_user set work_mem = '1MB'; return next 1; end if; end $$",
    );
    const bundle = JSON.stringify(await bundleWith(db, [{ name: "a batch that sets its role's work_mem", steps: [batch('select * from ripresa.e17_setting()'), FINISH] }]));
    const error = await sqlError(migrate({ url: scratch.directUrl, role: scratch.owner, bundle }));
    expect([error?.code, error?.message]).toEqual(['42501', `migration 2 step 1 (batch, run) failed: 42501: ${clusterRefusal('pg_db_role_setting')}`]);
    const state = await admin.query('select step, done_at is not null as done, attempts from ripresa.migration_steps where version = 2 order by step');
    expect(state.rows.map((s) => `${s.step} ${s.done ? 'done' : 'not done'} ${s.attempts}`)).toEqual(['1 not done 1', '2 not done 0']);
    expect((await owner.query(settings)).rows).toEqual([{ n: 0 }]);
  });
});
