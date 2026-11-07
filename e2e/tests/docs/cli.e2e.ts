// The CLI's reference (docs/cli.md, mounted at reference/cli.md). Its one runnable sample is the SQL
// that maps login roles to observer and administrator, run as the page has it, as the engine's
// owner. The roles it names are cluster-wide and named by the page, so the test creates the ones
// that don't exist inside a transaction it rolls back: nothing outlives it.

import { expect, test } from '../../fixtures/index.ts';
import { docPage } from './support.ts';

test.describe('docs: the CLI reference', () => {
  test("the CLI page's role mapping gives each role its Ripresa role's functions, and no others", async ({ db }) => {
    const sample = docPage('reference/cli.md').sample('configure-grants');
    const roles = [...sample.code.matchAll(/"(\w+)": \["(\w+)"\]/g)].map((m) => ({ ripresa: m[1] as string, role: m[2] as string }));
    expect(roles).toEqual([
      { ripresa: 'observer', role: 'ops_viewer' },
      { ripresa: 'administrator', role: 'ops_admin' },
    ]);
    const owner = await db.session();
    await owner.query('begin');
    try {
      for (const { role } of roles) {
        const exists = await owner.query('select 1 from pg_roles where rolname = $1', [role]);
        if (exists.rows.length === 0) await owner.query(`create role ${role} login`);
      }
      const changes = await owner.query<{ action: string; grantee: string }>(sample.code);
      expect(changes.rows.some((r) => r.action === 'grant' && r.grantee === 'ops_viewer')).toBe(true);
      expect(changes.rows.some((r) => r.action === 'grant' && r.grantee === 'ops_admin')).toBe(true);

      // Each role can call exactly the functions of its Ripresa role (contract, "Roles, privileges
      // and audit (E20)"): the observer reads, the administrator also cancels and resumes.
      const { rows } = await owner.query<{ signature: string; for_observer: boolean; for_admin: boolean; viewer: boolean; admin: boolean }>(
        `select f.signature,
                bool_or(f.role = 'observer') as for_observer,
                bool_or(f.role = 'administrator') as for_admin,
                has_function_privilege('ops_viewer', p.oid, 'execute') as viewer,
                has_function_privilege('ops_admin', p.oid, 'execute') as admin
           from ripresa.role_functions f
           cross join lateral (select to_regprocedure('ripresa_v1.' || f.signature) as oid) p
          where p.oid is not null
          group by f.signature, p.oid`,
      );
      const wrong = rows.filter((r) => r.viewer !== r.for_observer || r.admin !== r.for_admin);
      expect(wrong).toEqual([]);
      expect(rows.length).toBeGreaterThan(20);
      const resume = await owner.query<{ viewer: boolean; admin: boolean }>(
        "select has_function_privilege('ops_viewer', to_regprocedure('ripresa_v1.resume(uuid,jsonb)'), 'execute') as viewer, has_function_privilege('ops_admin', to_regprocedure('ripresa_v1.resume(uuid,jsonb)'), 'execute') as admin",
      );
      expect(resume.rows[0]).toEqual({ viewer: false, admin: true });
    } finally {
      await owner.query('rollback');
    }
  });
});
