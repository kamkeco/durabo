// No payloads leak (E20): a workload whose every payload, result, checkpoint, header and error
// carries a canary never shows it in a notification, an error the engine raises, a notice, or the
// audit log (contract, "Roles, privileges and audit"). Its schedule mutations run from the roles
// that hold them, and every role without one is refused it.

import { randomBytes } from 'node:crypto';

import { expect, test } from '../../fixtures/index.ts';
import { Engine, type Lease, nested } from '../engine/helpers.ts';
import { ALL_WAKE_CHANNELS, Listener, resultChannel } from '../notify/helpers.ts';
import { type PgError, quoteIdent, sqlError, withRoles } from './helpers.ts';

test('a canary in every payload never reaches a notification, an engine error, a notice or the audit log', async ({ db }) => {
  const CANARY = `CANARY-${randomBytes(8).toString('hex')}`;
  const value = (extra: Record<string, unknown> = {}) => ({ secret: CANARY, note: `card ${CANARY}`, ...extra });
  const boom = { type: 'Boom', message: `failed on ${CANARY}`, detail: value() };

  const e = await Engine.open(db);
  const notices: string[] = [];
  e.client.on('notice', (n) => notices.push(JSON.stringify(n)));
  const listener = await Listener.open(db, ALL_WAKE_CHANNELS);
  const errors: PgError[] = [];
  const expectError = async (sql: string, params: unknown[]) => {
    const err = await e.query(sql, params).then(
      () => null,
      (error: PgError) => error,
    );
    expect(err?.code).toBe('22023');
    if (err !== null) errors.push(err);
  };

  // The workload: every way a value enters the engine, and every transition.
  await e.putQueue('q', { default_retry: { kind: 'fixed', delay_ms: 0 }, default_max_attempts: 2 });
  const options = { headers: { trace: CANARY }, idempotency_key: `key-${CANARY}`, notify_result: true };
  const ids = [await e.enqueue('q', 'job', value(), options)];
  const many = Array.from({ length: 10 }, (_, i) => ({ queue: 'q', task: 'job', payload: value({ i }), options: { headers: { trace: CANARY }, notify_result: true } }));
  for (const row of await e.query<{ task_id: string }>('select task_id from ripresa_v1.enqueue_many($1)', [JSON.stringify(many)])) {
    ids.push(row.task_id);
  }
  ids.push(await e.enqueue('q', 'job', value(), { delay_ms: 5_000, notify_result: true }));
  ids.push(await e.enqueue('q', 'job', value(), { delay_ms: 60_000, deadlines: { start_ms: 1_000 }, notify_result: true }));
  await listener.listen(await Promise.all(ids.map((id) => resultChannel(db, id))));

  const claimed: Lease[] = await e.claim('q', { limit: 11 });
  expect(claimed).toHaveLength(11);
  const [a, b, c, d, f, g, h, k] = claimed;
  if (!a || !b || !c || !d || !f || !g || !h || !k) throw new Error('expected claims');
  await e.renew(claimed);
  expect((await e.putCheckpoint(a, 0, 'step', `step ${CANARY}`, { ok: value() })).status).toBe('stored');
  expect(await e.complete(a, value({ total: 42 }))).toBe('ok');
  expect((await e.fail(b, boom)).status).toBe('retry_scheduled');
  expect((await e.fail(c, boom, false)).status).toBe('failed');
  expect((await e.sleep(d, 0, `nap ${CANARY}`, { delayMs: 1_000 })).status).toBe('suspended');
  expect(await e.quarantine(f, { type: 'Nondeterminism', message: `diverged at ${CANARY}`, diff: value() })).toBe('quarantined');
  expect(await e.cancel(g.task_id)).toBe('cancel_requested');
  expect(await e.acknowledgeCancel(g)).toBe('cancelled');
  expect(await e.release(h)).toBe('ok');
  expect(await e.cancel(h.task_id)).toBe('cancelled');
  expect(await e.one('select ripresa_v1.resume($1, $2) as s', [c.task_id, '{"reason": "operator retry"}'])).toEqual({ s: 'resumed' });
  expect(await e.one('select ripresa_v1.resume($1) as s', [f.task_id])).toEqual({ s: 'resumed' });
  expect(await e.one('select ripresa_v1.cancel($1, $2) as s', [ids[1], '{"on_behalf_of": "ops"}'])).toBeTruthy();
  await e.putQueue('q', { paused: true });
  await e.putQueue('q', { paused: false });

  // Schedules (E10), each mutation from a role that holds it, and refused (42501) to every role
  // that doesn't. Names, owners and reasons are metadata the audit keeps; the canary is in the
  // values, which tick copies into each occurrence.
  const refused: PgError[] = [];
  await withRoles(db, ['producer', 'worker', 'observer', 'administrator'], async (roles) => {
    const role = (r: string) => roles[r] ?? '';
    await e.query('select * from ripresa_v1.configure_grants($1)', [
      JSON.stringify({ producer: [role('producer')], worker: [role('worker')], observer: [role('observer')], administrator: [role('administrator')] }),
    ]);
    const s = await db.session();
    s.on('notice', (n) => notices.push(JSON.stringify(n)));
    await s.query("select set_config('ripresa.fake_now', $1, false)", [e.now.toISOString()]);
    const as = async (r: string, sql: string, params: unknown[]) => {
      await s.query(`set session authorization ${quoteIdent(role(r))}`);
      try {
        return (await s.query(sql, params)).rows;
      } finally {
        await s.query('reset session authorization');
      }
    };
    const refuse = async (r: string, sql: string, params: unknown[]) => {
      const err = await sqlError(as(r, sql, params));
      expect({ r, sql, code: err?.code }).toEqual({ r, sql, code: '42501' });
      if (err !== null) refused.push(err);
    };
    const definition = (extra: Record<string, unknown> = {}) => ({
      every_ms: 60_000, queue: 'q', task: 'job', payload: value(extra), options: { headers: { trace: CANARY } },
    });
    const put = 'select status from ripresa_v1.put_schedule($1, $2)';
    const reconcile = 'select name, status from ripresa_v1.reconcile_schedules($1, $2) order by name';
    const pause = 'select ripresa_v1.pause_schedule($1, $2) as s';
    const resume = 'select ripresa_v1.resume_schedule($1, $2) as s';
    const remove = 'select ripresa_v1.delete_schedule($1, $2) as s';
    const items = JSON.stringify(['app-a', 'app-b'].map((name) => ({ name, ...definition({ name }) })));
    const ops = '{"on_behalf_of": "ops", "reason": "maintenance window"}';

    expect(await as('producer', put, ['nightly', JSON.stringify(definition())])).toEqual([{ status: 'created' }]);
    expect(await as('worker', put, ['nightly', JSON.stringify(definition({ v: 2 }))])).toEqual([{ status: 'updated' }]);
    expect(await as('worker', reconcile, ['app', items])).toEqual([
      { name: 'app-a', status: 'created' },
      { name: 'app-b', status: 'created' },
    ]);
    expect(await as('administrator', pause, ['app-a', ops])).toEqual([{ s: 'paused' }]);
    expect(await as('administrator', resume, ['app-a', ops])).toEqual([{ s: 'resumed' }]);
    expect(await as('producer', remove, ['app-b', ops])).toEqual([{ s: 'deleted' }]);
    await refuse('observer', put, ['nightly', JSON.stringify(definition())]);
    await refuse('observer', reconcile, ['app', items]);
    await refuse('observer', remove, ['nightly', '{}']);
    for (const r of ['producer', 'worker', 'observer']) {
      await refuse(r, pause, ['nightly', '{}']);
      await refuse(r, resume, ['nightly', '{}']);
    }
    await s.end();
  });
  expect(refused).toHaveLength(9);

  await e.advance(61_000); // k's lease runs out, the sleep and the delayed task fall due, a start deadline passes, schedules fire
  await e.tick();
  const again = await e.claim('q', { limit: 20 });
  for (const t of again) expect(await e.complete(t, value())).toBe('ok');
  await e.query("select * from ripresa_v1.configure_notifications('q', '{\"wake\": false, \"reason\": \"quiet\"}')");

  // Invalid input that carries the canary: the errors name the field, never the value.
  const deep = { secret: CANARY, deep: JSON.parse(nested(70)) as unknown };
  const lease = await e.claimOne('q').catch(async () => {
    await e.enqueue('q', 'job', value());
    return e.claimOne('q');
  });
  await expectError("select * from ripresa_v1.enqueue('q', 'job', $1)", [JSON.stringify(deep)]);
  await expectError("select * from ripresa_v1.enqueue('q', 'job', $1)", [`{"secret": "${CANARY}", "n": 18014398509481984}`]);
  await expectError("select * from ripresa_v1.enqueue('q', 'job', $1)", [JSON.stringify({ secret: CANARY, pad: 'x'.repeat(1_100_000) })]);
  await expectError("select * from ripresa_v1.enqueue('q', 'job', '{}', $1)", [JSON.stringify({ headers: { trace: [CANARY] } })]);
  await expectError('select * from ripresa_v1.enqueue_many($1)', [
    JSON.stringify([{ queue: 'q', task: 'job', payload: value() }, { queue: 'q', task: 'job', payload: deep }]),
  ]);
  await expectError('select ripresa_v1.complete($1, $2, $3, $4)', [lease.task_id, lease.epoch, lease.lease_token, JSON.stringify(deep)]);
  await expectError('select * from ripresa_v1.fail($1, $2, $3, $4)', [lease.task_id, lease.epoch, lease.lease_token, JSON.stringify({ message: CANARY })]);
  await expectError('select * from ripresa_v1.fail($1, $2, $3, $4)', [lease.task_id, lease.epoch, lease.lease_token, JSON.stringify(CANARY)]);
  await expectError('select * from ripresa_v1.put_checkpoint($1, $2, $3, 0, $4, $5, $6)', [
    lease.task_id, lease.epoch, lease.lease_token, 'step', 's', JSON.stringify({ ok: deep }),
  ]);
  await expectError('select ripresa_v1.quarantine($1, $2, $3, $4)', [lease.task_id, lease.epoch, lease.lease_token, JSON.stringify({ type: CANARY })]);
  await expectError('select ripresa_v1.cancel($1, $2)', [lease.task_id, JSON.stringify({ reason: { why: CANARY } })]);
  await expectError('select * from ripresa_v1.hello(1, $1)', [JSON.stringify({ sdk: { name: CANARY } })]);
  await expectError('select * from ripresa_v1.put_schedule($1, $2)', ['bad', JSON.stringify({ every_ms: 60_000, queue: 'q', task: 'job', payload: deep })]);
  await expectError('select * from ripresa_v1.reconcile_schedules($1, $2)', [
    'app',
    JSON.stringify([{ name: 'app-c', every_ms: 60_000, queue: 'q', task: 'job', options: { headers: { trace: [CANARY] } } }]),
  ]);

  const notes = await listener.drain(e.client);
  const audit = await db.query<{ row: string }>('select row_to_json(a)::text as row from ripresa.audit a order by at, id');
  const maintenance = await db.query<{ row: string }>('select row_to_json(m)::text as row from ripresa.maintenance_errors m');
  const occurrences = await db.query<{ row: string }>(
    "select row_to_json(t)::text as row from ripresa_test.tasks t where t.idempotency_key like 'ripresa:schedule:%'",
  );
  console.log(
    `canary workload: ${ids.length + again.length} tasks, ${occurrences.length} occurrences, ${notes.length} notifications, ` +
      `${errors.length} errors, ${refused.length} refusals, ${notices.length} notices, ${audit.length} audit rows`,
  );
  expect(notes.length).toBeGreaterThan(5);
  expect(audit.length).toBeGreaterThan(5);
  expect(errors).toHaveLength(14);
  // Both schedules left fired, and their occurrences carry the canary as data.
  expect(occurrences.length).toBeGreaterThanOrEqual(2);
  expect(occurrences.every((o) => o.row.includes(CANARY))).toBe(true);
  const actions = audit.map((r) => (JSON.parse(r.row) as { action: string }).action);
  // reconcile_schedules audits each schedule it stores or deletes as put_schedule or delete_schedule.
  for (const action of ['put_schedule', 'pause_schedule', 'resume_schedule', 'delete_schedule']) {
    expect(actions).toContain(action);
  }
  expect(notes.every((n) => n.payload === '')).toBe(true);
  const leaks = [
    ...notes.map((n) => `notification ${JSON.stringify(n)}`),
    ...[...errors, ...refused].map((err) => `error ${JSON.stringify({ message: err.message, detail: err.detail, hint: err.hint, where: err.where })}`),
    ...notices.map((n) => `notice ${n}`),
    ...audit.map((r) => `audit ${r.row}`),
    ...maintenance.map((r) => `maintenance error ${r.row}`),
  ].filter((text) => text.includes(CANARY) || text.includes(CANARY.slice(7)));
  expect(leaks).toEqual([]);
  // The values themselves were stored: the canary is in the data, just nowhere else.
  const stored = await db.one<{ n: number }>("select count(*)::int as n from ripresa_test.tasks where payload::text like '%' || $1 || '%'", [CANARY]);
  expect(stored.n).toBeGreaterThan(10);
});
