// The access matrix (E20): each role can call exactly the functions it should and nothing else,
// PUBLIC can call nothing, and clients never touch tables (contract, "Roles, privileges and audit").
//
// The matrix below is written independently of the role map in sql/ripresa/960_roles.sql, and
// fails on any ripresa_v1 function it doesn't know: a new function must be placed in both.

import { expect, test } from '../../fixtures/index.ts';
import type { TestDb } from '../../fixtures/index.ts';
import { quoteIdent, sqlError, withRoles } from './helpers.ts';

type Role = 'producer' | 'worker' | 'observer' | 'administrator';
const ALL: Role[] = ['producer', 'worker', 'observer', 'administrator'];

/** Who may call each ripresa_v1 function, by name. [] is the owner only. */
const MATRIX: Record<string, Role[]> = {
  hello: ALL,
  protocol_range: ALL,
  enqueue: ['producer'],
  enqueue_many: ['producer'],
  task: ['producer', 'observer'],
  cancel: ['producer', 'administrator'],
  result_channel: ['producer'],
  ping_listener: ['producer', 'worker'],
  register_worker: ['worker'],
  heartbeat_worker: ['worker'],
  claim: ['worker'],
  renew: ['worker'],
  complete: ['worker'],
  fail: ['worker'],
  release: ['worker'],
  acknowledge_cancel: ['worker'],
  quarantine: ['worker'],
  checkpoints: ['worker', 'observer'],
  put_checkpoint: ['worker'],
  sleep: ['worker'],
  tick: ['worker'],
  queue_channels: ['worker'],
  resume: ['administrator'],
  put_queue: ['administrator'],
  configure_notifications: ['administrator'],
  configure_grants: [],
  // E06 (ws/waits), placed ahead of its merge.
  send: ['producer', 'worker'],
  receive: ['worker'],
  spawn: ['worker'],
  wait_tasks: ['worker'],
  continue_as_new: ['worker'],
};

interface Fn {
  oid: number;
  schema: string;
  name: string;
  signature: string;
}

async function engineFunctions(db: TestDb): Promise<Fn[]> {
  return db.query<Fn>(
    `select p.oid::int as oid, n.nspname as schema, p.proname as name, p.oid::regprocedure::text as signature
       from pg_proc p join pg_namespace n on n.oid = p.pronamespace
      where n.nspname in ('ripresa', 'ripresa_v1') order by 2, 3, 4`,
  );
}

async function configure(db: TestDb, mapping: Record<string, string[]>) {
  return db.query<{ action: string; grantee: string; object: string }>('select * from ripresa_v1.configure_grants($1)', [
    JSON.stringify(mapping),
  ]);
}

test('each role can call exactly the functions the matrix gives it; PUBLIC and unmapped roles nothing', async ({ db }) => {
  await withRoles(db, [...ALL, 'both', 'nobody'], async (roles) => {
    const changes = await configure(db, {
      producer: [roles.producer ?? '', roles.both ?? ''],
      worker: [roles.worker ?? '', roles.both ?? ''],
      observer: [roles.observer ?? ''],
      administrator: [roles.administrator ?? ''],
    });
    expect(changes.every((c) => c.action === 'grant')).toBe(true);

    const fns = await engineFunctions(db);
    const unknown = fns.filter((f) => f.schema === 'ripresa_v1' && !(f.name in MATRIX)).map((f) => f.signature);
    expect(unknown).toEqual([]);

    const grantees: [string, Role[]][] = [
      ['public', []],
      [roles.nobody ?? '', []],
      [roles.both ?? '', ['producer', 'worker']],
      ...ALL.map((r): [string, Role[]] => [roles[r] ?? '', [r]]),
    ];
    const wrong: string[] = [];
    for (const [grantee, held] of grantees) {
      const rows = await db.query<{ oid: number; ok: boolean }>(
        `select p.oid::int as oid, has_function_privilege($1, p.oid, 'execute') as ok
           from pg_proc p where p.pronamespace in ('ripresa'::regnamespace, 'ripresa_v1'::regnamespace)`,
        [grantee],
      );
      const can = new Map(rows.map((r) => [r.oid, r.ok]));
      for (const f of fns) {
        const expected = f.schema === 'ripresa_v1' && (MATRIX[f.name] ?? []).some((r) => held.includes(r));
        if (can.get(f.oid) !== expected) wrong.push(`${grantee} ${expected ? 'cannot' : 'can'} call ${f.signature}`);
      }
      const schemas = await db.one<{ v1: boolean; internal: boolean; tables: number; creates: boolean }>(
        `select has_schema_privilege($1, 'ripresa_v1', 'usage') as v1,
                has_schema_privilege($1, 'ripresa', 'usage') as internal,
                has_schema_privilege($1, 'ripresa_v1', 'create') or has_schema_privilege($1, 'ripresa', 'create') as creates,
                (select count(*)::int from pg_class c
                  where c.relnamespace in ('ripresa'::regnamespace, 'ripresa_v1'::regnamespace) and c.relkind in ('r', 'v', 'm', 'S', 'p')
                    and (has_table_privilege($1, c.oid, 'select,insert,update,delete,truncate,references,trigger')
                         or (c.relkind = 'S' and has_sequence_privilege($1, c.oid, 'usage,select,update')))) as tables`,
        [grantee],
      );
      expect({ grantee, ...schemas }).toEqual({ grantee, v1: held.length > 0, internal: false, tables: 0, creates: false });
    }
    expect(wrong).toEqual([]);

    // Every public function runs as the owner with a fixed search_path; no internal one does.
    const definers = await db.query<{ signature: string; schema: string; secdef: boolean; config: string[] | null }>(
      `select p.oid::regprocedure::text as signature, n.nspname as schema, p.prosecdef as secdef, p.proconfig as config
         from pg_proc p join pg_namespace n on n.oid = p.pronamespace where n.nspname in ('ripresa', 'ripresa_v1')`,
    );
    const bad = definers.filter((d) =>
      d.schema === 'ripresa_v1'
        ? !d.secdef || !(d.config ?? []).includes('search_path=pg_catalog, ripresa, pg_temp')
        : d.secdef,
    );
    expect(bad.map((d) => d.signature)).toEqual([]);
  });
});

test('roles reach the engine only through their functions, and the audit names who acted', async ({ db }) => {
  await withRoles(db, ALL, async (roles) => {
    await configure(db, { producer: [roles.producer ?? ''], worker: [roles.worker ?? ''], observer: [roles.observer ?? ''], administrator: [roles.administrator ?? ''] });
    const s = await db.session();
    const as = async (role: Role) => s.query(`set session authorization ${quoteIdent(roles[role] ?? '')}`);
    const denied = async (sql: string, params: unknown[] = []) => (await sqlError(s.query(sql, params)))?.code;

    await as('producer');
    const { rows } = await s.query<{ task_id: string }>("select task_id from ripresa_v1.enqueue('q', 'job', '{\"n\": 1}')");
    const id = rows[0]?.task_id;
    const second = (await s.query<{ task_id: string }>("select task_id from ripresa_v1.enqueue('q', 'job', '{\"n\": 2}')")).rows[0]?.task_id;
    expect((await s.query('select state from ripresa_v1.task($1)', [id])).rows).toEqual([{ state: 'ready' }]);
    expect(await denied('select count(*) from ripresa.tasks')).toBe('42501');
    expect(await denied('select ripresa.now()')).toBe('42501');
    expect(await denied("select * from ripresa_v1.claim(gen_random_uuid(), 'q', '[{\"task\": \"job\", \"version\": 1}]', 1, null)")).toBe('42501');
    expect(await denied('select ripresa_v1.resume($1)', [id])).toBe('42501');

    await as('worker');
    const claimed = await s.query<{ task_id: string; epoch: string; lease_token: string }>(
      "select * from ripresa_v1.claim(gen_random_uuid(), 'q', '[{\"task\": \"job\", \"version\": 1}]', 1, null)",
    );
    const lease = claimed.rows[0];
    expect(lease?.task_id).toBe(id);
    expect(await denied("select ripresa_v1.enqueue('q', 'job', '{}')")).toBe('42501');
    expect(await denied('select * from ripresa_v1.task($1)', [id])).toBe('42501');
    expect(await denied('update ripresa.tasks set state = $1', ['ready'])).toBe('42501');
    const failed = await s.query('select status from ripresa_v1.fail($1, $2, $3, $4, false)', [
      id,
      lease?.epoch,
      lease?.lease_token,
      '{"type": "Boom", "message": "boom"}',
    ]);
    expect(failed.rows).toEqual([{ status: 'failed' }]);

    await as('observer');
    expect((await s.query('select state from ripresa_v1.task($1)', [id])).rows).toEqual([{ state: 'failed' }]);
    expect(await denied("select ripresa_v1.enqueue('q', 'job', '{}')")).toBe('42501');
    expect(await denied('select ripresa_v1.cancel($1)', [id])).toBe('42501');

    await as('administrator');
    expect((await s.query('select ripresa_v1.resume($1, $2) as s', [id, '{"on_behalf_of": "alice", "reason": "rerun"}'])).rows).toEqual([
      { s: 'resumed' },
    ]);
    expect((await s.query('select ripresa_v1.cancel($1, $2) as s', [second, '{"reason": "wrong order"}'])).rows).toEqual([
      { s: 'cancelled' },
    ]);
    await s.query("select set_config('ripresa.on_behalf_of', 'bob', false)");
    await s.query(`select * from ripresa_v1.put_queue('q', '{"paused": true}')`);
    expect(await denied("select * from ripresa_v1.configure_grants('{}')")).toBe('42501');
    expect(await denied("select ripresa_v1.enqueue('q', 'job', '{}')")).toBe('42501');

    await s.query('reset session authorization');
    const audit = await db.query<{ actor: string; on_behalf_of: string | null; action: string; details: Record<string, unknown> }>(
      "select actor, on_behalf_of, action, details from ripresa.audit where action <> 'configure_grants' order by at, id",
    );
    expect(audit).toEqual([
      { actor: roles.administrator, on_behalf_of: 'alice', action: 'resume', details: { from: 'failed', reason: 'rerun', failures: 1 } },
      { actor: roles.administrator, on_behalf_of: null, action: 'cancel', details: { from: 'ready', status: 'cancelled', reason: 'wrong order' } },
      { actor: roles.administrator, on_behalf_of: 'bob', action: 'put_queue', details: { queue: 'q', changes: { paused: { from: false, to: true } } } },
    ]);
  });
});

test('configure_grants converges, and a function created after install is executable by no one until placed', async ({ db }) => {
  await withRoles(db, ['producer', 'worker'], async (roles) => {
    const producer = roles.producer ?? '';
    const worker = roles.worker ?? '';
    const first = await configure(db, { producer: [producer], worker: [worker] });
    expect(first.filter((c) => c.object === 'schema ripresa_v1')).toEqual([
      { action: 'grant', grantee: producer, privilege: 'usage', object: 'schema ripresa_v1' },
      { action: 'grant', grantee: worker, privilege: 'usage', object: 'schema ripresa_v1' },
    ]);
    expect(await configure(db, {})).toEqual([]);

    // Grants made by hand, to a role or to PUBLIC, are revoked by the next run.
    await db.query(`grant execute on function ripresa_v1.resume(uuid, jsonb) to ${quoteIdent(producer)}`);
    await db.query('grant execute on function ripresa_v1.hello(int, jsonb) to public');
    await db.query('grant usage on schema ripresa_v1 to public');
    expect(await configure(db, {})).toEqual([
      { action: 'revoke', grantee: 'PUBLIC', privilege: 'execute', object: 'function ripresa_v1.hello(integer,jsonb)' },
      { action: 'revoke', grantee: producer, privilege: 'execute', object: 'function ripresa_v1.resume(uuid,jsonb)' },
      { action: 'revoke', grantee: 'PUBLIC', privilege: 'usage', object: 'schema ripresa_v1' },
    ]);

    // A function the owner creates later, outside an install or upgrade: the install left the
    // owner's default privileges alone, so PostgreSQL's default gives PUBLIC EXECUTE on it until
    // the next configure_grants revokes it (or ripresa.install_harden_defaults, an opt-in, closes
    // that window: install.e2e.ts).
    await db.query(`create function ripresa_v1.added_later() returns int language sql security definer
                    set search_path = pg_catalog, ripresa, pg_temp as $$ select 1 $$`);
    await db.query('create function ripresa.added_later_internal() returns int language sql as $$ select 1 $$');
    const can = (grantee: string, fn: string) =>
      db.one<{ ok: boolean }>("select has_function_privilege($1, $2, 'execute') as ok", [grantee, fn]).then((r) => r.ok);
    for (const grantee of ['public', producer, worker]) {
      expect(await can(grantee, 'ripresa_v1.added_later()')).toBe(true);
      expect(await can(grantee, 'ripresa.added_later_internal()')).toBe(true);
    }
    expect(await configure(db, {})).toEqual([
      { action: 'revoke', grantee: 'PUBLIC', privilege: 'execute', object: 'function ripresa.added_later_internal()' },
      { action: 'revoke', grantee: 'PUBLIC', privilege: 'execute', object: 'function ripresa_v1.added_later()' },
    ]);
    for (const grantee of ['public', producer, worker]) {
      expect(await can(grantee, 'ripresa_v1.added_later()')).toBe(false);
      expect(await can(grantee, 'ripresa.added_later_internal()')).toBe(false);
    }
    expect(await can(worker, 'ripresa_v1.added_later()')).toBe(false);
    // Placing it in the role map is what gives it to a role.
    await db.query("insert into ripresa.role_functions (role, function_name) values ('worker', 'added_later')");
    expect(await configure(db, {})).toEqual([{ action: 'grant', grantee: worker, privilege: 'execute', object: 'function ripresa_v1.added_later()' }]);
    expect(await can(worker, 'ripresa_v1.added_later()')).toBe(true);
    expect(await can(producer, 'ripresa_v1.added_later()')).toBe(false);

    // Taking a role away revokes everything it held, the schema last.
    const revoked = await configure(db, { producer: [] });
    expect(revoked.every((c) => c.action === 'revoke' && c.grantee === producer)).toBe(true);
    expect(revoked.at(-1)?.object).toBe('schema ripresa_v1');
    expect(await can(producer, 'ripresa_v1.enqueue(text, text, jsonb, jsonb)')).toBe(false);

    // Invalid mappings change nothing.
    const before = await db.query('select role, grantee from ripresa.role_grantees order by 1, 2');
    const cases: [unknown, string][] = [
      [{ superuser: [worker] }, 'mapping.superuser: is not a known option (known: producer, worker, observer, administrator)'],
      [{ worker: worker }, 'mapping.worker: must be an array of at most 100 role names'],
      [{ worker: [worker, 'no_such_role_anywhere'] }, 'mapping.worker[1]: must name an existing role'],
      [{ observer: ['ripresa'] }, 'mapping.observer[0]: is the owner, which can already call everything'],
      [{ observer: ['pg_monitor'] }, 'mapping.observer[0]: must not be a predefined role'],
      [{ worker: [7] }, 'mapping.worker[0]: must be a string of 1 to 63 bytes'],
      [[], 'mapping: must be a JSON object'],
    ];
    for (const [mapping, message] of cases) {
      const err = await sqlError(db.query('select * from ripresa_v1.configure_grants($1)', [JSON.stringify(mapping)]));
      expect(err).toMatchObject({ code: '22023', message });
    }
    expect(await db.query('select role, grantee from ripresa.role_grantees order by 1, 2')).toEqual(before);

    const audit = await db.query<{ actor: string; details: { mapping: unknown; changes: number } }>(
      "select actor, details from ripresa.audit where action = 'configure_grants' order by at, id",
    );
    expect(audit.map((a) => a.details.changes)).toEqual([first.length, 0, 3, 2, 1, revoked.length]);
    expect(audit.at(-1)).toEqual({ actor: 'ripresa', details: { mapping: { worker: [worker] }, changes: revoked.length, reason: null } });
  });
});
