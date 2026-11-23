// Approvals (E22; contract section "Durable AI agents (E22)", agents.md 2.5): decide delivers only
// to a task waiting now on ripresa:approval:<name>, exactly as send delivers to a waiting receiver,
// with the decision's message and an audit row; a duplicate, a late, a reused-name and an early
// decision, and a decision racing tick's timeout, each deliver nothing to a wait they don't answer.

import { expect, test } from '../../fixtures/index.ts';
import { type Claimed, Engine, sqlError, waitUntilBlocked } from '../engine/helpers.ts';
import { quoteIdent, withRoles } from '../security/helpers.ts';
import { checkpointAt, mailbox, receive, tickWatched, waitRow } from './helpers.ts';

const TOPIC = 'ripresa:approval:refund';

function decide(e: Engine, taskId: string, name: string, decision: string, options: Record<string, unknown> = {}): Promise<string> {
  return e.one<{ s: string }>('select ripresa_v1.decide($1, $2, $3, $4) as s', [taskId, name, decision, JSON.stringify(options)]).then((r) => r.s);
}

/** A task that has begun waiting on the approval `name` as its operation `seq`. */
async function waiting(e: Engine, timeoutMs: number | null = 60_000, queue = 'q'): Promise<{ id: string; c: Claimed }> {
  const id = await e.enqueue(queue, 'job', {});
  const c = await e.claimOne(queue);
  expect((await receive(e, c, 0, 'refund', TOPIC, timeoutMs)).status).toBe('waiting');
  return { id, c };
}

async function audits(e: Engine, id: string) {
  return e.query<{ actor: string; on_behalf_of: string | null; action: string; details: unknown }>(
    "select actor, on_behalf_of, action, details from ripresa.audit where task_id = $1 and action in ('approve', 'reject') order by seq",
    [id],
  );
}

test.describe('approvals', () => {
  test("a decision resolves the open wait with its message and an audit row (never its data); a duplicate is not_waiting and changes nothing", async ({ db }) => {
    const e = await Engine.open(db);
    const { id } = await waiting(e);
    const actor = (await e.one<{ u: string }>('select session_user as u')).u;
    const options = { reason: 'within policy', on_behalf_of: 'alice@example.com', data: { amount: 120, note: 'ok' } };
    expect(await decide(e, id, 'refund', 'approve', options)).toBe('delivered');
    const message = {
      decision: 'approve',
      by: actor,
      on_behalf_of: 'alice@example.com',
      reason: 'within policy',
      data: { amount: 120, note: 'ok' },
      decided_at: '2030-01-01T00:00:00.000000Z',
    };
    expect(await checkpointAt(e, id, 0)).toEqual({ kind: 'receive', name: 'refund', value: { outcome: 'value', value: message } });
    expect((await e.task(id)).state).toBe('ready');
    expect(await audits(e, id)).toEqual([{ actor, on_behalf_of: 'alice@example.com', action: 'approve', details: { name: 'refund', reason: 'within policy' } }]);

    // The duplicate (a double click, a retried request): nothing queued, nothing audited.
    expect(await decide(e, id, 'refund', 'reject', { reason: 'changed my mind' })).toBe('not_waiting');
    expect(await mailbox(e, id)).toEqual([]);
    expect((await audits(e, id)).length).toBe(1);
    // The handler's replay gets the one decision.
    const c2 = await e.claimOne();
    expect(await receive(e, c2, 0, 'refund', TOPIC, 60_000)).toMatchObject({ status: 'exists', outcome: { outcome: 'value', value: message } });
    expect(await decide(e, id, 'refund', 'approve')).toBe('not_waiting');
  });

  test('a decision after the timeout is not_waiting, and the replay still takes the timeout', async ({ db }) => {
    const e = await Engine.open(db);
    const { id } = await waiting(e, 2_000);
    await e.advance(2_000);
    expect((await e.tick(60_000)).report.waits).toMatchObject({ resolved: 1 });
    expect(await decide(e, id, 'refund', 'approve')).toBe('not_waiting');
    expect(await mailbox(e, id)).toEqual([]);
    expect(await audits(e, id)).toEqual([]);
    const c2 = await e.claimOne();
    expect(await receive(e, c2, 0, 'refund', TOPIC, 2_000)).toMatchObject({ status: 'exists', outcome: { outcome: 'timeout' } });
    // Even while the task runs on, and after it finishes.
    expect(await decide(e, id, 'refund', 'approve')).toBe('not_waiting');
    expect(await e.complete(c2, 'done')).toBe('ok');
    expect(await decide(e, id, 'refund', 'approve')).toBe('finished');
  });

  test("one name reused across turns: turn 2's wait isn't answered by turn 1's decision or a late repeat of it, only by its own", async ({ db }) => {
    const e = await Engine.open(db);
    const { id } = await waiting(e);
    expect(await decide(e, id, 'refund', 'approve', { reason: 'turn 1' })).toBe('delivered');
    // Turn 1's decision sent again while the task runs between turns.
    expect(await decide(e, id, 'refund', 'approve', { reason: 'turn 1' })).toBe('not_waiting');
    const c2 = await e.claimOne();
    expect(await receive(e, c2, 0, 'refund', TOPIC, 60_000)).toMatchObject({ status: 'exists' });
    expect(await receive(e, c2, 1, 'refund', TOPIC, 60_000)).toMatchObject({ status: 'waiting' });
    expect(await waitRow(e, id)).toMatchObject({ seq: 1, kind: 'receive', topic: TOPIC });
    expect(await mailbox(e, id)).toEqual([]);
    expect(await decide(e, id, 'refund', 'reject', { reason: 'turn 2' })).toBe('delivered');
    expect(await checkpointAt(e, id, 0)).toMatchObject({ value: { value: { decision: 'approve', reason: 'turn 1' } } });
    expect(await checkpointAt(e, id, 1)).toMatchObject({ value: { value: { decision: 'reject', reason: 'turn 2' } } });
    expect((await audits(e, id)).map((a) => [a.action, (a.details as { reason: string }).reason])).toEqual([
      ['approve', 'turn 1'],
      ['reject', 'turn 2'],
    ]);
  });

  test('a decision before the wait, for another name, or while the task waits on something else is not_waiting and queues nothing', async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {});
    expect(await decide(e, id, 'refund', 'approve')).toBe('not_waiting');
    const c = await e.claimOne();
    expect(await decide(e, id, 'refund', 'approve')).toBe('not_waiting');
    // The wait begins after the early decisions: nothing answers it.
    expect((await receive(e, c, 0, 'refund', TOPIC, 60_000)).status).toBe('waiting');
    expect(await decide(e, id, 'Refund', 'approve')).toBe('not_waiting');
    expect(await decide(e, id, 'refund ', 'approve')).toBe('not_waiting');
    expect((await e.task(id)).state).toBe('waiting');
    // A receive on an ordinary topic, or a sleep, isn't an approval.
    const other = await e.enqueue('q', 'job', {});
    const c2 = await e.claimOne();
    expect((await receive(e, c2, 0, 'refund', 'refund', 60_000)).status).toBe('waiting');
    expect(await decide(e, other, 'refund', 'approve')).toBe('not_waiting');
    const napper = await e.enqueue('q', 'job', {});
    const c3 = await e.claimOne();
    expect((await e.sleep(c3, 0, 'refund', { delayMs: 60_000 })).status).toBe('suspended');
    expect(await decide(e, napper, 'refund', 'approve')).toBe('not_waiting');
    for (const t of [id, other, napper]) expect(await mailbox(e, t)).toEqual([]);
    expect(await e.query("select 1 from ripresa.audit where action in ('approve', 'reject')")).toEqual([]);
    expect(await decide(e, '00000000-0000-4000-8000-000000000009', 'refund', 'approve')).toBe('not_found');
  });

  test("a decision racing tick's timeout: whichever takes the task row first wins, and the other finds no wait", async ({ db }) => {
    // The decision first: tick's waits job passes the locked task over, then finds the wait resolved.
    {
      const e = await Engine.open(db);
      const ticker = await Engine.open(db);

      const { id } = await waiting(e, 1_000);
      await e.advance(1_000);
      await ticker.advance(1_000);
      await e.query('begin');
      expect(await decide(e, id, 'refund', 'approve')).toBe('delivered');
      // tick never waits on the decision's locks (tickWatched cancels it if it does).
      const during = await tickWatched(db, ticker);
      expect(during.blocked).toBeNull();
      expect(during.report?.waits).toMatchObject({ resolved: 0 });
      await e.query('commit');
      expect((await ticker.tick(60_000)).report.waits).toMatchObject({ resolved: 0 });
      expect(await checkpointAt(e, id, 0)).toMatchObject({ value: { outcome: 'value', value: { decision: 'approve' } } });
      expect((await audits(e, id)).length).toBe(1);
    }
    // The timeout first: the decision waits for tick's transaction, then sees no wait.
    {
      const e = await Engine.open(db);
      const ticker = await Engine.open(db);
      const { id } = await waiting(e, 1_000, 'q2');
      await e.advance(1_000);
      await ticker.setNow(e.now);
      const pid = await e.pid();
      await ticker.query('begin');
      expect((await ticker.tick(60_000)).report.waits).toMatchObject({ resolved: 1 });
      const pending = decide(e, id, 'refund', 'approve');
      await waitUntilBlocked(db, pid);
      await ticker.query('commit');
      expect(await pending).toBe('not_waiting');
      expect(await checkpointAt(e, id, 0)).toMatchObject({ value: { outcome: 'timeout' } });
      expect(await audits(e, id)).toEqual([]);
      expect(await mailbox(e, id)).toEqual([]);
    }
  });

  test("decide's arguments are checked with 22023 before the task is read", async ({ db }) => {
    const e = await Engine.open(db);
    const { id } = await waiting(e);
    const name238 = 'n'.repeat(234) + '😀';
    const cases: Array<[string | null, string | null, string | null, unknown, RegExp]> = [
      [null, 'refund', 'approve', {}, /^task_id: /],
      [id, '', 'approve', {}, /^name: /],
      [id, name238 + 'x', 'approve', {}, /^name: /],
      [id, 'refund', 'maybe', {}, /^decision: /],
      [id, 'refund', null, {}, /^decision: /],
      [id, 'refund', 'Approve', {}, /^decision: /],
      [id, 'refund', 'approve', { reason: '' }, /^options\.reason: /],
      [id, 'refund', 'approve', { reason: 'r'.repeat(1001) }, /^options\.reason: /],
      [id, 'refund', 'approve', { on_behalf_of: 'o'.repeat(256) }, /^options\.on_behalf_of: /],
      [id, 'refund', 'approve', { data: 'd'.repeat(65_535) }, /^options\.data: .*65536/],
      [id, 'refund', 'approve', { by: 'mallory' }, /^options\.by: /],
      [id, 'refund', 'approve', [], /^options: /],
    ];
    for (const [task, name, decision, options, message] of cases) {
      const err = await sqlError(e.query('select ripresa_v1.decide($1, $2, $3, $4)', [task, name, decision, JSON.stringify(options)]));
      expect(err, `${String(name).slice(0, 10)} ${decision} ${JSON.stringify(options).slice(0, 30)}`).toMatchObject({ code: '22023', message: expect.stringMatching(message) });
    }
    expect((await e.task(id)).state).toBe('waiting');
    // At the bounds: a 238-byte name's topic is 255 bytes; 64 KiB of data.
    const long = await e.enqueue('q', 'job', {});
    const c = await e.claimOne();
    expect((await receive(e, c, 0, 'long', `ripresa:approval:${name238}`, null)).status).toBe('waiting');
    expect(await decide(e, long, name238, 'reject', { data: 'd'.repeat(65_534) })).toBe('delivered');
    // A session's ripresa.on_behalf_of attributes the decision when the option is absent.
    await e.query("select set_config('ripresa.on_behalf_of', 'ops-console', false)");
    expect(await decide(e, id, 'refund', 'approve')).toBe('delivered');
    expect((await checkpointAt(e, id, 0))?.value).toMatchObject({ value: { on_behalf_of: 'ops-console', reason: null, data: null } });
    expect((await audits(e, id))[0]).toMatchObject({ on_behalf_of: 'ops-console', details: { name: 'refund', reason: null } });
  });

  // G4b's generator (generative-families.e2e.ts): data 63 containers deep fits the JSON profile but
  // not the receive's outcome, {"outcome", "value": {"data": ...}}, and was refused only once a wait
  // was found, so the same decision answered not_found, finished or not_waiting elsewhere.
  test('data too deep for the receive\'s outcome is refused before the task is read; 62 levels are delivered', async ({ db }) => {
    const e = await Engine.open(db);
    const deep = JSON.parse('['.repeat(63) + ']'.repeat(63)) as unknown;
    const fits = JSON.parse('['.repeat(62) + ']'.repeat(62)) as unknown;
    const { id } = await waiting(e);
    const other = await e.enqueue('q2', 'job', {});
    for (const task of [id, other, '00000000-0000-4000-8000-0000000000ee']) {
      const err = await sqlError(decide(e, task, 'refund', 'approve', { data: deep }));
      expect([task, err?.code, err?.message]).toEqual([task, '22023', expect.stringMatching(/^options\.data: /)]);
    }
    expect((await e.task(id)).state).toBe('waiting');
    expect(await decide(e, id, 'refund', 'approve', { data: fits })).toBe('delivered');
    // The receive's checkpoint is in the value profile (check_json raises otherwise).
    const stored = await e.one<{ ok: boolean }>(
      "select ripresa.check_json('value', value) is not null as ok from ripresa_test.checkpoints where task_id = $1 and seq = 0",
      [id],
    );
    expect(stored.ok).toBe(true);
  });

  test("roles: a producer and an administrator decide, and by names the role that did; a worker or an observer can't", async ({ db }) => {
    await withRoles(db, ['producer', 'worker', 'observer', 'administrator'], async (roles) => {
      await db.query('select * from ripresa_v1.configure_grants($1)', [
        JSON.stringify({ producer: [roles.producer], worker: [roles.worker], observer: [roles.observer], administrator: [roles.administrator] }),
      ]);
      const e = await Engine.open(db);
      const first = await waiting(e);
      const second = await waiting(e, 60_000, 'q2');
      const s = await db.session();
      await s.query("select set_config('ripresa.fake_now', $1, false)", [e.now.toISOString()]);
      const as = (role: string) => s.query(`set session authorization ${quoteIdent(roles[role] ?? '')}`);
      const call = (id: string) => s.query<{ s: string }>("select ripresa_v1.decide($1, 'refund', 'approve') as s", [id]);
      for (const role of ['worker', 'observer']) {
        await as(role);
        expect((await sqlError(call(first.id)))?.code, role).toBe('42501');
      }
      await as('producer');
      expect((await call(first.id)).rows).toEqual([{ s: 'delivered' }]);
      await as('administrator');
      expect((await call(second.id)).rows).toEqual([{ s: 'delivered' }]);
      await s.query('reset session authorization');
      expect((await checkpointAt(e, first.id, 0))?.value).toMatchObject({ value: { by: roles.producer } });
      expect((await checkpointAt(e, second.id, 0))?.value).toMatchObject({ value: { by: roles.administrator } });
      expect((await audits(e, first.id)).map((a) => a.actor)).toEqual([roles.producer]);
      expect((await audits(e, second.id)).map((a) => a.actor)).toEqual([roles.administrator]);
    });
  });
});
