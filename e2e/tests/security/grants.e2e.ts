// configure_grants under concurrency and against privileges granted by hand (review findings 2 to
// 4): calls run one after the other, and each leaves every privilege in Ripresa's schemas exactly
// as the mapping says (contract, "Roles, privileges and audit").

import type pg from 'pg';

import { expect, test } from '../../fixtures/index.ts';
import type { TestDb } from '../../fixtures/index.ts';
import { waitUntilBlocked } from '../engine/helpers.ts';
import { sqlError, withRoles } from './helpers.ts';

interface Change {
  action: string;
  grantee: string;
  object: string;
}

async function configure(c: pg.Client | TestDb, mapping: Record<string, string[]>): Promise<Change[]> {
  const text = 'select * from ripresa_v1.configure_grants($1)';
  const params = [JSON.stringify(mapping)];
  if ('pool' in c) return c.query<Change>(text, params);
  return (await c.query<Change>(text, params)).rows;
}

async function producers(db: TestDb): Promise<string[]> {
  const rows = await db.query<{ grantee: string }>("select grantee from ripresa.role_grantees where role = 'producer' order by 1");
  return rows.map((r) => r.grantee);
}

async function canEnqueue(db: TestDb, role: string): Promise<boolean> {
  const row = await db.one<{ ok: boolean }>(
    "select has_function_privilege($1, 'ripresa_v1.enqueue(text, text, jsonb, jsonb)', 'execute') as ok",
    [role],
  );
  return row.ok;
}

async function pidOf(c: pg.Client): Promise<number> {
  return (await c.query<{ pid: number }>('select pg_backend_pid() as pid')).rows[0]?.pid ?? 0;
}

test('two concurrent replacements of a role mapping run one after the other; the last one wins', async ({ db }) => {
  await withRoles(db, ['old', 'a', 'b'], async (roles) => {
    const [old, a, b] = [roles.old ?? '', roles.a ?? '', roles.b ?? ''];
    await configure(db, { producer: [old] });

    const first = await db.session();
    const second = await db.session();
    await first.query('begin');
    await configure(first, { producer: [a] });
    await second.query('begin');
    const pid = await pidOf(second);
    const pending = configure(second, { producer: [b] });
    await waitUntilBlocked(db, pid);
    await first.query('commit');
    const changes = await pending;
    await second.query('commit');

    // The second call converged from the first one's mapping: it revoked a, not old.
    expect(changes.filter((c) => c.object === 'schema ripresa_v1')).toEqual([
      { action: 'revoke', grantee: a, object: 'schema ripresa_v1' },
      { action: 'grant', grantee: b, object: 'schema ripresa_v1' },
    ]);
    expect(await producers(db)).toEqual([b]);
    expect([await canEnqueue(db, old), await canEnqueue(db, a), await canEnqueue(db, b)]).toEqual([false, false, true]);
  });
});

test('a concurrent replacement whose snapshot is older than the other call fails with 40001 under REPEATABLE READ', async ({ db }) => {
  await withRoles(db, ['old', 'a', 'b'], async (roles) => {
    const [old, a, b] = [roles.old ?? '', roles.a ?? '', roles.b ?? ''];
    await configure(db, { producer: [old] });

    const first = await db.session();
    const second = await db.session();
    await first.query('begin');
    await configure(first, { producer: [a] });
    await second.query('begin isolation level repeatable read');
    const pid = await pidOf(second);
    const pending = sqlError(configure(second, { producer: [b] }));
    await waitUntilBlocked(db, pid);
    await first.query('commit');
    expect(await pending).toMatchObject({ code: '40001' });
    await second.query('rollback');

    // The caller reruns it, with a fresh snapshot.
    await configure(db, { producer: [b] });
    expect(await producers(db)).toEqual([b]);
    expect([await canEnqueue(db, old), await canEnqueue(db, a), await canEnqueue(db, b)]).toEqual([false, false, true]);
  });
});
