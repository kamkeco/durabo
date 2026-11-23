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

/**
 * Who may call each ripresa_v1 function, by signature (name and argument types, as regprocedure
 * writes them): overloads are separate functions. [] is the owner only.
 */
const MATRIX: Record<string, Role[]> = {
  'hello(integer,jsonb)': ALL,
  'protocol_range()': ALL,
  'enqueue(text,text,jsonb,jsonb)': ['producer'],
  'enqueue_many(jsonb)': ['producer'],
  'task(uuid)': ['producer', 'observer'],
  'cancel(uuid,jsonb)': ['producer', 'administrator'],
  'result_channel(uuid)': ['producer'],
  'watch_result(uuid)': ['producer'],
  'ping_listener(text)': ['producer', 'worker'],
  'register_worker(uuid,jsonb)': ['worker'],
  'heartbeat_worker(uuid,boolean)': ['worker'],
  'claim(uuid,text,jsonb,integer,integer)': ['worker'],
  'renew(uuid,jsonb,integer)': ['worker'],
  'complete(uuid,bigint,uuid,jsonb)': ['worker'],
  'fail(uuid,bigint,uuid,jsonb,boolean)': ['worker'],
  'release(uuid,bigint,uuid)': ['worker'],
  'acknowledge_cancel(uuid,bigint,uuid)': ['worker'],
  'quarantine(uuid,bigint,uuid,jsonb)': ['worker'],
  'checkpoints(uuid,integer,integer)': ['worker', 'observer'],
  'put_checkpoint(uuid,bigint,uuid,integer,text,text,jsonb)': ['worker'],
  'sleep(uuid,bigint,uuid,integer,text,timestamp with time zone,bigint)': ['worker'],
  'tick(uuid,integer)': ['worker'],
  'queue_channels(text[])': ['worker'],
  // Wake arming (E07): the listener session's calls.
  'wake_arm(text[],jsonb)': ['worker'],
  'wake_check(text[],jsonb)': ['worker'],
  'wake_release(text[],text[])': ['worker'],
  'wake_handover(text[])': ['worker'],
  'resume(uuid,jsonb)': ['administrator'],
  // A finished task run again as a new one (CLI slice 6, item 10).
  'rerun(uuid,jsonb)': ['administrator'],
  'purge(uuid[],text)': ['administrator'],
  'put_queue(text,jsonb)': ['administrator'],
  'configure_notifications(text,jsonb)': ['administrator'],
  'configure_grants(jsonb,jsonb)': [],
  // E10 (schedules). Declaring schedules is the application's, from whichever process starts it;
  // the owner column scopes reconcile_schedules to the application's own set.
  'put_schedule(text,jsonb)': ['producer', 'worker', 'administrator'],
  'reconcile_schedules(text,jsonb)': ['producer', 'worker', 'administrator'],
  'delete_schedule(text,jsonb)': ['producer', 'worker', 'administrator'],
  // Pausing and resuming is an operator's job.
  'pause_schedule(text,jsonb)': ['administrator'],
  'resume_schedule(text,jsonb)': ['administrator'],
  'schedule(text)': ['producer', 'observer', 'administrator'],
  'schedules(text)': ['producer', 'observer', 'administrator'],
  'next_fire_times(text,integer)': ['producer', 'observer', 'administrator'],
  // A definition's fire times: stores no schedule and reads no task or schedule, so every role.
  'preview_schedule(jsonb,integer,timestamp with time zone)': ALL,
  // E09 (flow control): a queue's limits and what they hold, a read.
  'flow_status(text,text)': ['producer', 'observer', 'administrator'],
  // E06 (ws/waits), placed ahead of its merge. The producer's send and the durable,
  // lease-owned send are different functions with different callers.
  'send(jsonb,text,jsonb)': ['producer'],
  'send(uuid,bigint,uuid,integer,text,jsonb,text,jsonb)': ['worker'],
  'receive(uuid,bigint,uuid,integer,text,text,bigint)': ['worker'],
  'spawn(uuid,bigint,uuid,integer,text,text,jsonb,jsonb)': ['worker'],
  'wait_tasks(uuid,bigint,uuid,integer,text,uuid[],text,bigint,jsonb)': ['worker'],
  'wait_results(uuid,integer,integer,integer)': ['worker', 'producer', 'observer'],
  'continue_as_new(uuid,bigint,uuid,jsonb,jsonb)': ['worker'],
  // E19 (the CLI and the web UI): pages, bounded counts and doctor's reads are for the operators
  // who watch and act; doctor's own privilege check is for every role that connects.
  'task_counts(text,integer)': ['observer', 'administrator'],
  'list_tasks(text,text,text,jsonb,integer,jsonb)': ['observer', 'administrator'],
  'task_detail(uuid)': ['observer', 'administrator'],
  // A guessed key's task is the application's to learn, as its enqueue already lets it (CLI Astra review 3, B5).
  'find_tasks_by_key(text,text,text)': ['producer'],
  'list_queues(text,integer,integer)': ['observer', 'administrator'],
  'queue(text)': ['observer', 'administrator'],
  'list_workers(boolean,integer,jsonb,integer)': ['observer', 'administrator'],
  'list_schedules(text,integer)': ['observer', 'administrator'],
  'ready_versions(integer,integer,jsonb)': ['observer', 'administrator'],
  'maintenance_lag(integer)': ['observer', 'administrator'],
  'history_status()': ['observer', 'administrator'],
  'schema_migrations(integer,integer)': ['observer', 'administrator'],
  'worker_health(integer,integer,integer)': ['observer', 'administrator'],
  'role_map()': ALL,
  // E08 (transactional steps). The checkpoint is lease-owned; which database a connection reaches
  // is every connecting role's, so an SDK can refuse a transactional step on another database.
  'transaction_checkpoint(uuid,bigint,uuid,integer,text,jsonb,xid8)': ['worker'],
  'engine_database()': ALL,
  // E11 (changing workflow code): a patch is lease-owned; a replay's outline is read like checkpoints.
  'patched(uuid,bigint,uuid,integer,text)': ['worker'],
  'replay_outline(uuid)': ['worker', 'observer'],
  // Draining a version, undoing it and its report are an operator's.
  'drain_version(text,text,integer,jsonb)': ['administrator'],
  'undrain_version(text,text,integer,jsonb)': ['administrator'],
  'drain_status(text,text,integer)': ['administrator'],
  // E22 (durable AI agents): appends are lease-owned; logs and streams are read by a UI's backend,
  // a dashboard and a parent agent; a decision is an application's approval endpoint's or an
  // operator's.
  'log_append(uuid,bigint,uuid,integer,text,jsonb)': ['worker'],
  'log_entries(uuid,text,bigint,integer)': ['producer', 'worker', 'observer'],
  'log_tail(uuid,text,integer)': ['producer', 'worker', 'observer'],
  'log_head(uuid,text)': ['producer', 'worker', 'observer'],
  'stream_append(uuid,bigint,uuid,integer,integer,jsonb)': ['worker'],
  'stream_read(uuid,bigint,integer)': ['producer', 'worker', 'observer'],
  'stream_channel(uuid)': ['producer', 'worker', 'observer'],
  'watch_stream(uuid,integer)': ['producer', 'worker', 'observer'],
  'decide(uuid,text,text,jsonb)': ['producer', 'administrator'],
  // E22's budgets: a key budget an application's or an operator's; reserving and settling
  // lease-owned; the status numbers, read by a dashboard and an operator.
  'put_budget(text,text,jsonb)': ['producer', 'administrator'],
  'budget_reserve(uuid,bigint,uuid,integer,jsonb,text[])': ['worker'],
  'budget_settle(uuid,bigint,uuid,integer,jsonb)': ['worker'],
  'budget_status(text)': ['observer', 'administrator'],
  // The version inventory is an operator read: counts and ids, no values.
  'version_inventory(text,integer,jsonb,integer)': ['observer', 'administrator'],
  // The export returns payloads, values and results: the observer's, never the administrator's alone.
  'export_page(jsonb,jsonb,integer)': ['observer'],

  // E18 (observability): the scrape and the demand read (decided: observer and administrator).
  'metrics(text,boolean,boolean)': ['observer', 'administrator'],
  'demand(text,integer)': ['observer', 'administrator'],
  // E18 round 2: explain, the verdict on one task, is an observer's read (design Part 4, Q1).
  'explain(uuid)': ['observer', 'administrator'],
  // The repair of the counts is an administrator's (decided).
  'recount_metrics(text,jsonb)': ['administrator'],
};

interface Fn {
  oid: number;
  schema: string;
  name: string;
  signature: string;
  /** The signature without its schema: the matrix's key. */
  key: string;
}

async function engineFunctions(db: TestDb): Promise<Fn[]> {
  return db.query<Fn>(
    `select p.oid::int as oid, n.nspname as schema, p.proname as name, p.oid::regprocedure::text as signature,
            regexp_replace(p.oid::regprocedure::text, '^ripresa(_v1)?\\.', '') as key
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
    const unknown = fns.filter((f) => f.schema === 'ripresa_v1' && !(f.key in MATRIX)).map((f) => f.signature);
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
        const expected = f.schema === 'ripresa_v1' && (MATRIX[f.key] ?? []).some((r) => held.includes(r));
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

    // Every public function runs as the owner with a fixed search_path; no internal one does, but
    // the history layout's deferred check (E17, 070_history.sql), which fires at the caller's commit
    // as whoever the session is then, with search_path pg_catalog, pg_temp.
    const definers = await db.query<{ signature: string; schema: string; secdef: boolean; config: string[] | null }>(
      `select p.oid::regprocedure::text as signature, n.nspname as schema, p.prosecdef as secdef, p.proconfig as config
         from pg_proc p join pg_namespace n on n.oid = p.pronamespace where n.nspname in ('ripresa', 'ripresa_v1')`,
    );
    const bad = definers.filter((d) =>
      d.schema === 'ripresa_v1'
        ? !d.secdef || !(d.config ?? []).includes('search_path=pg_catalog, ripresa, pg_temp')
        : d.secdef &&
            !(d.signature === 'ripresa.tasks_final_moved()' && (d.config ?? []).includes('search_path=pg_catalog, pg_temp')),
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
      "select actor, on_behalf_of, action, details from ripresa.audit where action not in ('configure_grants', 'migrate_install') order by seq",
    );
    expect(audit).toEqual([
      { actor: roles.administrator, on_behalf_of: 'alice', action: 'resume', details: { from: 'failed', reason: 'rerun', failures: 1, losses: 0, epoch: 1 } },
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
    // Placing it in the role map is what gives it to a role, by signature: an overload of the
    // same name stays the owner's.
    await db.query(`create function ripresa_v1.added_later(n int) returns int language sql security definer
                    set search_path = pg_catalog, ripresa, pg_temp as $$ select n $$`);
    await db.query('revoke execute on function ripresa_v1.added_later(int) from public');
    await db.query("insert into ripresa.role_functions (role, signature) values ('worker', 'added_later()')");
    expect(await configure(db, {})).toEqual([{ action: 'grant', grantee: worker, privilege: 'execute', object: 'function ripresa_v1.added_later()' }]);
    expect(await can(worker, 'ripresa_v1.added_later()')).toBe(true);
    expect(await can(worker, 'ripresa_v1.added_later(int)')).toBe(false);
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
      "select actor, details from ripresa.audit where action = 'configure_grants' order by seq",
    );
    expect(audit.map((a) => a.details.changes)).toEqual([first.length, 0, 3, 2, 1, revoked.length]);
    expect(audit.at(-1)).toEqual({ actor: 'ripresa', details: { mapping: { worker: [worker] }, changes: revoked.length, reason: null } });
  });
});
