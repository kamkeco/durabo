// The installation record and the clock: ripresa.fake_now moves the engine's clock only on a test
// install, a flag the install records once from a setting the installing session passes, and
// hello() is the protocol handshake (contract sections 1 and 5).

import { engineSql } from '../../fixtures/db.ts';
import { expect, test } from '../../fixtures/index.ts';
import { Engine, waitUntilBlocked } from '../engine/helpers.ts';
import { sqlError, withScratch } from './helpers.ts';

const FUTURE = '2030-01-01T00:00:00.000Z';

test('fake_now moves the clock on a test install, as the harness builds it', async ({ db }) => {
  const install = await db.one<{ test_install: boolean; source_hash: string | null }>(
    'select test_install, source_hash from ripresa.installation',
  );
  expect(install).toEqual({ test_install: true, source_hash: engineSql().hash });

  const s = await db.session();
  await s.query("select set_config('ripresa.fake_now', $1, false)", [FUTURE]);
  const { rows } = await s.query<{ now: Date }>('select ripresa.now() as now');
  expect(rows[0]?.now.toISOString()).toBe(FUTURE);
  const task = await s.query<{ task_id: string }>("select task_id from ripresa_v1.enqueue('q', 'job', '{}')");
  const enqueued = await s.query<{ enqueued_at: Date }>('select enqueued_at from ripresa_v1.task($1)', [task.rows[0]?.task_id]);
  expect(enqueued.rows[0]?.enqueued_at.toISOString()).toBe(FUTURE);
  // A malformed value is still an error there.
  await s.query("select set_config('ripresa.fake_now', 'soon', false)");
  expect((await sqlError(s.query('select ripresa.now()')))?.code).toBe('22023');
});

// Review R7: fence_now() inferred a fake clock from ripresa.now() differing from the statement's
// start, so a fake time equal to it read the real clock instead. Both clocks now take the fake
// clock from one helper, ripresa.fake_now(): a validated timestamp, or NULL.
test('both clocks read fake_now(): a fake time equal to the real one holds, malformed ones fail, a disabled install ignores it, and the fence clock is read after the lock', async ({ db }) => {
  const s = await db.session();
  // A fake clock set to the statement's own start, read after the real clock has moved on.
  const equal = await sqlError(
    s.query(`do $$ begin
      perform set_config('ripresa.fake_now', statement_timestamp()::text, true);
      while clock_timestamp() <= statement_timestamp() loop end loop;
      if ripresa.now() is distinct from statement_timestamp() or ripresa.fence_now() is distinct from statement_timestamp() then
        raise exception 'now %, fence_now %, fake clock %', ripresa.now(), ripresa.fence_now(), statement_timestamp();
      end if;
    end $$`),
  );
  expect(equal?.message ?? null).toBeNull();
  await s.query("select set_config('ripresa.fake_now', $1, false)", [FUTURE]);
  expect((await s.query<{ fake: Date }>('select ripresa.fake_now() as fake')).rows[0]?.fake.toISOString()).toBe(FUTURE);

  // Malformed or outside the value profile: every clock refuses it.
  for (const value of ['not a timestamp', 'infinity', '1969-12-31T23:59:59Z', '10000-01-01T00:00:00Z']) {
    await s.query("select set_config('ripresa.fake_now', $1, false)", [value]);
    for (const clock of ['fake_now', 'now', 'fence_now']) {
      const code = (await sqlError(s.query(`select ripresa.${clock}()`)))?.code;
      expect({ value, clock, code }).toEqual({ value, clock, code: '22023' });
    }
  }

  // Unset, the clocks are the real ones, and neither reads the installation row (the fast path).
  await s.query("select set_config('ripresa.fake_now', '', false)");
  // (This backend's scans not yet reported, which only grow inside a transaction block.)
  const scans = async () => Number((await s.query<{ n: string }>("select pg_stat_get_xact_numscans('ripresa.installation'::regclass) as n")).rows[0]?.n);
  await s.query('begin');
  const before = await scans();
  const real = await s.query('select ripresa.fake_now() as fake, ripresa.now() = statement_timestamp() as now_real, ripresa.fence_now() >= statement_timestamp() as fence_real');
  const unset = (await scans()) - before;
  await s.query("select set_config('ripresa.fake_now', $1, true)", [FUTURE]);
  await s.query('select ripresa.now(), ripresa.fence_now()');
  const set = (await scans()) - before - unset;
  const counted = (await s.query<{ on: boolean }>("select current_setting('track_counts')::boolean as on")).rows[0]?.on;
  await s.query('rollback');
  expect(real.rows[0]).toEqual({ fake: null, now_real: true, fence_real: true });
  if (counted) expect({ unset, set: set > 0 }).toEqual({ unset: 0, set: true });

  // On the real clock, the fence clock is read once the call holds the row: a sleep that waited for
  // the task row takes its wake time from a time after the holder let go. (renew never waits for the
  // row, E03: it answers busy, tests/engine/fence-clock.e2e.ts; so the lease-owned call here is a sleep.)
  const e = await Engine.openRealClock(db);
  const holder = await db.session();
  await e.enqueue('q', 'job', {});
  const lease = await e.claimOne('q', { leaseMs: 60_000 });
  const pid = await e.pid();
  await holder.query('begin');
  await holder.query('select 1 from ripresa.tasks where id = $1 for update', [lease.task_id]);
  const sleeping = e.sleep(lease, 0, 'nap', { delayMs: 60_000 });
  await waitUntilBlocked(db, pid);
  const released = (await holder.query<{ at: Date }>('select clock_timestamp() as at')).rows[0]?.at;
  await holder.query('commit');
  const slept = await sleeping;
  expect(slept.status).toBe('suspended');
  expect((slept.wake_at?.getTime() ?? 0) - 60_000).toBeGreaterThanOrEqual(released?.getTime() ?? Number.POSITIVE_INFINITY);

  // A disabled installation ignores the setting, well-formed or not.
  await db.query('update ripresa.installation set test_install = false');
  const off = await db.session();
  for (const value of ['1999-12-31T23:59:59Z', 'not a timestamp']) {
    await off.query("select set_config('ripresa.fake_now', $1, false)", [value]);
    const { rows } = await off.query('select ripresa.fake_now() as fake, ripresa.now() = statement_timestamp() as now_real, ripresa.fence_now() >= statement_timestamp() as fence_real');
    expect({ value, ...rows[0] }).toEqual({ value, fake: null, now_real: true, fence_real: true });
  }
});

test('fake_now is ignored outside test installs, which a non-superuser owner can install', { timeout: 120_000 }, async () => {
  await withScratch(async (scratch) => {
    await scratch.install();
    const s = await scratch.session();
    const install = await s.query<{ test_install: boolean; source_hash: string | null; owner: string; superuser: boolean }>(
      `select i.test_install, i.source_hash, r.rolname as owner, r.rolsuper as superuser
         from ripresa.installation i, pg_namespace n join pg_roles r on r.oid = n.nspowner
        where n.nspname = 'ripresa_v1'`,
    );
    expect(install.rows[0]).toEqual({ test_install: false, source_hash: null, owner: scratch.owner, superuser: false });

    for (const value of [FUTURE, '1999-12-31T23:59:59Z', 'not a timestamp']) {
      await s.query("select set_config('ripresa.fake_now', $1, false)", [value]);
      const { rows } = await s.query<{ engine: Date; real: Date }>('select ripresa.now() as engine, statement_timestamp() as real');
      expect(rows[0]?.engine.getTime()).toBe(rows[0]?.real.getTime());
    }
    // The engine's writes follow the real clock too: a delayed task isn't due in a faked future.
    await s.query("select set_config('ripresa.fake_now', $1, false)", [FUTURE]);
    const task = await s.query<{ task_id: string }>(
      `select task_id from ripresa_v1.enqueue('q', 'job', '{}', '{"delay_ms": 3600000}')`,
    );
    const row = await s.query<{ enqueued_at: Date; state: string }>('select enqueued_at, state from ripresa_v1.task($1)', [
      task.rows[0]?.task_id,
    ]);
    expect(Math.abs((row.rows[0]?.enqueued_at.getTime() ?? 0) - Date.now())).toBeLessThanOrEqual(60_000);
    const tick = await s.query<{ promoted: number }>("select (report -> 'promote' ->> 'promoted')::int as promoted from ripresa_v1.tick()");
    expect(tick.rows[0]?.promoted).toBe(0);
    expect(row.rows[0]?.state).toBe('scheduled');

    // The fence clock inherits the gate (OI-8): a lease taken, and a cancellation recorded, under
    // a faked clock still follow the real one.
    for (const value of [FUTURE, '1999-12-31T23:59:59Z']) {
      await s.query("select set_config('ripresa.fake_now', $1, false)", [value]);
      const fence = await s.query<{ fence: Date }>('select ripresa.fence_now() as fence');
      expect(Math.abs((fence.rows[0]?.fence.getTime() ?? 0) - Date.now())).toBeLessThanOrEqual(60_000);
    }
    await s.query("select task_id from ripresa_v1.enqueue('now', 'job', '{}')");
    const lease = await s.query<{ task_id: string; lease_expires_at: Date }>(
      `select task_id, lease_expires_at from ripresa_v1.claim(gen_random_uuid(), 'now', '[{"task": "job", "version": 1}]', 1, 60000)`,
    );
    expect(Math.abs((lease.rows[0]?.lease_expires_at.getTime() ?? 0) - (Date.now() + 60_000))).toBeLessThanOrEqual(60_000);
    await s.query('select ripresa_v1.cancel($1)', [task.rows[0]?.task_id]);
    const cancelled = await s.query<{ finished_at: Date }>('select finished_at from ripresa_v1.task($1)', [task.rows[0]?.task_id]);
    expect(Math.abs((cancelled.rows[0]?.finished_at.getTime() ?? 0) - Date.now())).toBeLessThanOrEqual(60_000);
  });
});

test('the install records the source hash it is given, and rejects malformed install settings', { timeout: 120_000 }, async () => {
  await withScratch(async (scratch) => {
    const flag = await sqlError(scratch.install({ 'ripresa.install_test': 'maybe' }));
    expect(flag).toMatchObject({ code: '22023', message: 'ripresa.install_test: must be on or off' });
    const hash = await sqlError(scratch.install({ 'ripresa.install_source_hash': "x'; drop table y; --" }));
    expect(hash?.code).toBe('22023');
    expect(hash?.message).toMatch(/^ripresa\.install_source_hash: must be/);

    await scratch.install({ 'ripresa.install_source_hash': 'abc123', 'ripresa.install_test': 'off' });
    const s = await scratch.session();
    const { rows } = await s.query('select protocol, source_hash, test_install from ripresa.installation');
    expect(rows).toEqual([{ protocol: 1, source_hash: 'abc123', test_install: false }]);
    // One installation row, ever.
    const again = await sqlError(s.query('insert into ripresa.installation (protocol, installed_at) values (1, now())'));
    expect(again?.code).toBe('23505');
  });
});

test("the install leaves the owner's default privileges alone, unless install_harden_defaults asks", { timeout: 120_000 }, async () => {
  const afterInstall = async (settings: Record<string, string>) =>
    withScratch(async (scratch) => {
      await scratch.install(settings);
      const owner = await scratch.session(true);
      // The owner's own objects outside Ripresa, created after the install.
      await owner.query('create schema app');
      await owner.query('create function app.f() returns int language sql as $$ select 1 $$');
      await owner.query('create type app.t as (n int)');
      const { rows } = await owner.query<{ fn: boolean; type: boolean; defaults: number }>(
        `select has_function_privilege('public', 'app.f()', 'execute') as fn, has_type_privilege('public', 'app.t', 'usage') as type,
                (select count(*)::int from pg_default_acl d where d.defaclrole = current_user::regrole) as defaults`,
      );
      // Ripresa's own schemas are closed either way.
      const open = await owner.query(
        `select p.oid::regprocedure::text from pg_proc p
          where p.pronamespace in ('ripresa'::regnamespace, 'ripresa_v1'::regnamespace) and has_function_privilege('public', p.oid, 'execute')`,
      );
      expect(open.rows).toEqual([]);
      return rows[0];
    });
  expect(await afterInstall({})).toEqual({ fn: true, type: true, defaults: 0 });
  expect(await afterInstall({ 'ripresa.install_harden_defaults': 'on' })).toEqual({ fn: false, type: false, defaults: 2 });
  await withScratch(async (scratch) => {
    const err = await sqlError(scratch.install({ 'ripresa.install_harden_defaults': 'yes' }));
    expect(err).toMatchObject({ code: '22023', message: 'ripresa.install_harden_defaults: must be on or off' });
  });
});

test('hello checks the caller protocol and describes the installation', async ({ db }) => {
  const ok = await db.one('select * from ripresa_v1.hello(1, $1)', [
    JSON.stringify({ sdk: 'ripresa-python', version: '0.1.0', future_key: { any: ['thing'] } }),
  ]);
  expect(ok).toEqual({ min: 1, max: 1, source_hash: engineSql().hash, test_install: true });
  expect(await db.one('select * from ripresa_v1.hello(1)')).toEqual(ok);
  expect(await db.one('select * from ripresa_v1.hello(1, null)')).toEqual(ok);

  for (const protocol of [0, 2, -1, 2147483647]) {
    const err = await sqlError(db.query('select * from ripresa_v1.hello($1)', [protocol]));
    expect(err).toMatchObject({ code: 'RP002', message: `protocol: this installation speaks protocols 1 to 1, not ${protocol}` });
  }
  const cases: [unknown, string][] = [
    [null, 'protocol: must not be null'],
    ['[]', 'client: must be a JSON object'],
    [JSON.stringify({ sdk: '' }), 'client.sdk: must be text of 1 to 255 bytes'],
    [JSON.stringify({ version: 7 }), 'client.version: must be a string of 1 to 255 bytes'],
    [JSON.stringify({ blob: 'x'.repeat(5000) }), 'client: must be at most 4096 bytes as JSON text'],
  ];
  for (const [client, message] of cases) {
    const protocol = message.startsWith('protocol') ? null : 1;
    const err = await sqlError(db.query('select * from ripresa_v1.hello($1, $2)', [protocol, client]));
    expect(err).toMatchObject({ code: '22023', message });
  }
});
