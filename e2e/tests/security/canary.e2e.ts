// No payloads leak (E20): a workload whose every payload, result, checkpoint, header and error
// carries a canary never shows it in a notification, an error the engine raises, a notice, or the
// audit log (contract, "Roles, privileges and audit").

import { randomBytes } from 'node:crypto';

import { expect, test } from '../../fixtures/index.ts';
import { Engine, type Lease, nested } from '../engine/helpers.ts';
import { ALL_WAKE_CHANNELS, Listener, resultChannel } from '../notify/helpers.ts';
import type { PgError } from './helpers.ts';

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
  await e.advance(61_000); // k's lease runs out, the sleep and the delayed task fall due, a start deadline passes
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

  const notes = await listener.drain(e.client);
  const audit = await db.query<{ row: string }>('select row_to_json(a)::text as row from ripresa.audit a order by at, id');
  const maintenance = await db.query<{ row: string }>('select row_to_json(m)::text as row from ripresa.maintenance_errors m');
  console.log(
    `canary workload: ${ids.length + again.length} tasks, ${notes.length} notifications, ${errors.length} errors, ` +
      `${notices.length} notices, ${audit.length} audit rows`,
  );
  expect(notes.length).toBeGreaterThan(5);
  expect(audit.length).toBeGreaterThan(5);
  expect(errors).toHaveLength(12);
  expect(notes.every((n) => n.payload === '')).toBe(true);
  const leaks = [
    ...notes.map((n) => `notification ${JSON.stringify(n)}`),
    ...errors.map((err) => `error ${JSON.stringify({ message: err.message, detail: err.detail, hint: err.hint, where: err.where })}`),
    ...notices.map((n) => `notice ${n}`),
    ...audit.map((r) => `audit ${r.row}`),
    ...maintenance.map((r) => `maintenance error ${r.row}`),
  ].filter((text) => text.includes(CANARY) || text.includes(CANARY.slice(7)));
  expect(leaks).toEqual([]);
  // The values themselves were stored: the canary is in the data, just nowhere else.
  const stored = await db.one<{ n: number }>("select count(*)::int as n from ripresa.tasks where payload::text like '%' || $1 || '%'", [CANARY]);
  expect(stored.n).toBeGreaterThan(10);
});
