// configure_grants under concurrency and against privileges granted by hand (review findings 2 to
// 4): calls run one after the other, and each leaves every privilege in Ripresa's schemas exactly
// as the mapping says (contract, "Roles, privileges and audit").

import type pg from 'pg';

import { expect, test } from '../../fixtures/index.ts';
import type { TestDb } from '../../fixtures/index.ts';
import { waitUntilBlocked } from '../engine/helpers.ts';
import { quoteIdent, sqlError, withRoles } from './helpers.ts';

interface Change {
  action: string;
  grantee: string;
  privilege: string | null;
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
      { action: 'revoke', grantee: a, privilege: 'usage', object: 'schema ripresa_v1' },
      { action: 'grant', grantee: b, privilege: 'usage', object: 'schema ripresa_v1' },
    ]);
    expect(await producers(db)).toEqual([b]);
    expect([await canEnqueue(db, old), await canEnqueue(db, a), await canEnqueue(db, b)]).toEqual([false, false, true]);
  });
});

test('configure_grants revokes every privilege the mapping does not give: CREATE, writes, columns, sequences, types and grant options', async ({ db }) => {
  await withRoles(db, ['producer', 'other', 'downstream'], async (roles) => {
    const [producer, other, downstream] = [roles.producer ?? '', roles.other ?? '', roles.downstream ?? ''];
    const q = quoteIdent;
    await configure(db, { producer: [producer] });
    const enqueue = 'ripresa_v1.enqueue(text, text, jsonb, jsonb)';

    // A careless or compromised DBA session hands out more than the mapping says.
    await db.query(`grant create on schema ripresa_v1 to ${q(producer)}`);
    await db.query(`grant usage, create on schema ripresa to ${q(other)}`);
    await db.query(`grant usage on schema ripresa_v1 to ${q(other)}`);
    await db.query(`grant execute on function ${enqueue} to ${q(producer)} with grant option`);
    const s = await db.session();
    await s.query(`set role ${q(producer)}`);
    await s.query(`grant execute on function ${enqueue} to ${q(downstream)}`);
    await s.query('reset role');
    await db.query('create table ripresa_v1.extra (n int)');
    await db.query(`grant insert, update on ripresa_v1.extra to ${q(producer)}`);
    await db.query(`grant select on ripresa_v1.extra to ${q(other)} with grant option`);
    await s.query(`set role ${q(other)}`);
    await s.query(`grant select on ripresa_v1.extra to ${q(downstream)}`);
    await s.query('reset role');
    await db.query(`grant truncate, references, trigger, delete on ripresa.tasks to ${q(producer)}`);
    await db.query(`grant select (payload), update (state) on ripresa.tasks to ${q(other)}`);
    await db.query(`grant update (state) on ripresa.tasks to ${q(downstream)} with grant option`);
    await db.query('create sequence ripresa.extra_seq');
    await db.query(`grant usage, update on sequence ripresa.extra_seq to ${q(other)}`);
    await db.query(`grant usage on type ripresa.tasks to ${q(other)}`);
    await db.query(`grant execute on function ripresa.now() to ${q(other)}`);

    const changes = await configure(db, {});
    // Grant options go first, and with them what their holders granted.
    const options = changes.filter((c) => c.action === 'revoke grant option');
    expect(changes.slice(0, options.length)).toEqual(options);
    expect(options).toEqual([
      { action: 'revoke grant option', grantee: downstream, privilege: 'update', object: 'table ripresa.tasks' },
      { action: 'revoke grant option', grantee: other, privilege: 'select', object: 'table ripresa_v1.extra' },
      { action: 'revoke grant option', grantee: producer, privilege: 'execute', object: 'function ripresa_v1.enqueue(text,text,jsonb,jsonb)' },
    ]);
    const made = (c: Change) => changes.some((x) => JSON.stringify(x) === JSON.stringify(c));
    expect(made({ action: 'revoke', grantee: other, privilege: 'select', object: 'columns of table ripresa.tasks' })).toBe(true);
    expect(made({ action: 'revoke', grantee: producer, privilege: 'create', object: 'schema ripresa_v1' })).toBe(true);
    expect(made({ action: 'revoke', grantee: other, privilege: 'usage', object: 'type ripresa.tasks' })).toBe(true);
    expect(changes.filter((c) => c.action === 'grant')).toEqual([]);

    const held = await db.one(
      `select has_schema_privilege($1, 'ripresa_v1', 'create') as v1_create,
              has_function_privilege($1, $4, 'execute') as producer_enqueue,
              has_function_privilege($1, $4, 'execute with grant option') as producer_grant_option,
              has_function_privilege($3, $4, 'execute') as downstream_enqueue,
              has_table_privilege($1, 'ripresa_v1.extra', 'insert,update') as producer_writes,
              has_table_privilege($1, 'ripresa.tasks', 'truncate,references,trigger,delete') as producer_tasks,
              has_table_privilege($2, 'ripresa_v1.extra', 'select') as other_extra,
              has_table_privilege($3, 'ripresa_v1.extra', 'select') as downstream_extra,
              has_schema_privilege($2, 'ripresa', 'usage') or has_schema_privilege($2, 'ripresa', 'create') as other_schema,
              has_any_column_privilege($2, 'ripresa.tasks', 'select,update') as other_columns,
              has_any_column_privilege($3, 'ripresa.tasks', 'update') as downstream_columns,
              has_sequence_privilege($2, 'ripresa.extra_seq', 'usage,update') as other_sequence,
              has_type_privilege($2, 'ripresa.tasks', 'usage') as other_type,
              has_function_privilege($2, 'ripresa.now()', 'execute') as other_internal`,
      [producer, other, downstream, enqueue],
    );
    expect(held).toEqual({
      v1_create: false,
      producer_enqueue: true,
      producer_grant_option: false,
      downstream_enqueue: false,
      producer_writes: false,
      producer_tasks: false,
      other_extra: false,
      downstream_extra: false,
      other_schema: false,
      other_columns: false,
      downstream_columns: false,
      other_sequence: false,
      other_type: false,
      other_internal: false,
    });
    expect(await configure(db, {})).toEqual([]);

    // An object another role owns can't be made exact by the owner: configure_grants fails and
    // changes nothing.
    await db.query('create function ripresa_v1.not_ours() returns int language sql as $$ select 1 $$');
    await db.query(`alter function ripresa_v1.not_ours() owner to ${q(other)}`);
    const err = await sqlError(configure(db, { producer: [] }));
    expect(err).toMatchObject({ code: '42501' });
    expect(err?.message).toContain('function ripresa_v1.not_ours()');
    expect(await producers(db)).toEqual([producer]);
    await db.query('drop function ripresa_v1.not_ours()');
    await db.query('drop table ripresa_v1.extra');
    await db.query('drop sequence ripresa.extra_seq');
  });
});

test('a function created under PostgreSQL default privileges is callable by PUBLIC until configure_grants revokes it', async ({ db }) => {
  await withRoles(db, ['producer'], async (roles) => {
    const producer = roles.producer ?? '';
    await configure(db, { producer: [producer] });
    // A migration run by a role with PostgreSQL's defaults: the new function's ACL is NULL, which
    // means EXECUTE for PUBLIC.
    await db.query('alter default privileges grant execute on functions to public');
    await db.query(`create function ripresa_v1.added_with_defaults() returns int language sql security definer
                    set search_path = pg_catalog, ripresa, pg_temp as $$ select 1 $$`);
    const state = () =>
      db.one<{ acl_null: boolean; public: boolean }>(
        `select p.proacl is null as acl_null, has_function_privilege('public', p.oid, 'execute') as public
           from pg_proc p where p.oid = 'ripresa_v1.added_with_defaults()'::regprocedure`,
      );
    expect(await state()).toEqual({ acl_null: true, public: true });
    const s = await db.session();
    await s.query(`set role ${quoteIdent(producer)}`);
    expect((await s.query('select ripresa_v1.added_with_defaults() as n')).rows).toEqual([{ n: 1 }]);

    expect(await configure(db, {})).toEqual([
      { action: 'revoke', grantee: 'PUBLIC', privilege: 'execute', object: 'function ripresa_v1.added_with_defaults()' },
    ]);
    expect(await state()).toEqual({ acl_null: false, public: false });
    expect((await sqlError(s.query('select ripresa_v1.added_with_defaults()')))?.code).toBe('42501');
    expect(await configure(db, {})).toEqual([]);
    await s.query('reset role');
  });
});

test("the role map is keyed by signature: E06's producer send and its durable send go to different roles", async ({ db }) => {
  await withRoles(db, ['producer', 'worker'], async (roles) => {
    const [producer, worker] = [roles.producer ?? '', roles.worker ?? ''];
    // Stand-ins with E06's signatures (ws/waits, 510_mailboxes.sql), each created only while the
    // real function is absent: with waits installed, the test checks waits' own functions.
    const definer = 'language sql security definer set search_path = pg_catalog, ripresa, pg_temp';
    const standIns: [string, string][] = [
      [
        'ripresa_v1.send(jsonb, text, jsonb)',
        `create function ripresa_v1.send(p_target jsonb, p_topic text, p_payload jsonb) returns text ${definer} as $$ select 'send' $$`,
      ],
      [
        'ripresa_v1.send(uuid, bigint, uuid, int, text, jsonb, text, jsonb)',
        `create function ripresa_v1.send(p_task_id uuid, p_epoch bigint, p_lease_token uuid, p_seq int, p_name text,
           p_target jsonb, p_topic text, p_payload jsonb) returns text ${definer} as $$ select 'durable send' $$`,
      ],
    ];
    for (const [signature, create] of standIns) {
      const { present } = await db.one<{ present: boolean }>('select to_regprocedure($1) is not null as present', [signature]);
      if (!present) await db.query(create);
    }
    await configure(db, { producer: [producer], worker: [worker] });
    const can = await db.one(
      `select has_function_privilege($1, $3, 'execute') as producer_send, has_function_privilege($1, $4, 'execute') as producer_durable,
              has_function_privilege($2, $3, 'execute') as worker_send, has_function_privilege($2, $4, 'execute') as worker_durable`,
      [producer, worker, 'ripresa_v1.send(jsonb, text, jsonb)', 'ripresa_v1.send(uuid, bigint, uuid, int, text, jsonb, text, jsonb)'],
    );
    expect(can).toEqual({ producer_send: true, producer_durable: false, worker_send: false, worker_durable: true });
  });
});

// Serializing replacements is tested above (two concurrent replacements); this one passed before
// that fix too, and shows a stale REPEATABLE READ snapshot fails rather than overwrites.
test('positive control: a concurrent replacement whose snapshot is older than the other call fails with 40001 under REPEATABLE READ', async ({ db }) => {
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
