// Budgets (E22's Engine C; contract section "Durable AI agents (E22)", "Budgets"; agents.md 2.4;
// 340_budgets.sql; specs/AgentBudget.tla): put_budget keeping spent, reserved and the holds;
// budget_reserve all or nothing over a task's, its root's tree and its keys' budgets, locked in id
// order; budget_settle at the usage reported, overruns recorded; whatever ends an attempt charging
// its holds in full, summed by budget; the budgets option at enqueue and spawn only; concurrent
// reservations never overspending; 40001 at REPEATABLE READ; and E17's layout: an owner leaves by
// the cursor with its budgets, its bucket pinned until then, Resume dropping the pin.

import { expect, test } from '../../fixtures/index.ts';
import { planProblems, statementPlans } from '../claims/helpers.ts';
import { BOOM, CAPS, Engine, sqlError } from '../engine/helpers.ts';
import type { Lease } from '../engine/helpers.ts';
import { buckets, place } from '../layout/helpers.ts';

type Row = { scope: string; unit: string; limit: number; spent: number; reserved: number; overrun: number };

const reserve = (e: Engine, l: Lease, seq: number, amounts: Record<string, number>, keys: string[] = []) =>
  e.one<{ status: string; unit: string | null; key: string | null }>(
    'select * from ripresa_v1.budget_reserve($1, $2, $3, $4, $5::jsonb, $6::text[])',
    [l.task_id, l.epoch, l.lease_token, seq, JSON.stringify(amounts), keys]);
const settle = async (e: Engine, l: Lease, seq: number, usage: Record<string, number>) =>
  (await e.one<{ s: string }>('select ripresa_v1.budget_settle($1, $2, $3, $4, $5::jsonb) as s',
    [l.task_id, l.epoch, l.lease_token, seq, JSON.stringify(usage)])).s;
const putBudget = (e: Engine, key: string, unit: string, options: Record<string, unknown>) =>
  e.one('select key, unit, budget_limit::int as limit, spent::int, reserved::int from ripresa_v1.put_budget($1, $2, $3::jsonb)', [key, unit, JSON.stringify(options)]);
const keyBudget = (e: Engine, key: string) =>
  e.query<Row>('select \'key\' as scope, unit, budget_limit::int as limit, spent::int, reserved::int, overrun::int from ripresa_v1.budget_status($1)', [key]);
const owned = (e: Engine, id: string) =>
  e.query<Row>('select scope, unit, budget_limit::int as limit, spent::int, reserved::int, overrun::int from ripresa.budgets where owner = $1 order by scope, unit', [id]);
const holds = async (e: Engine, id: string) => (await e.one<{ n: number }>('select count(*)::int as n from ripresa.budget_holds where task_id = $1', [id])).n;
const held = async (e: Engine, id: string) => (await e.one<{ f: boolean }>('select budget_held as f from ripresa_test.tasks where id = $1', [id])).f;
const tick = async (e: Engine) => (await e.one<{ report: Record<string, Record<string, unknown>> }>('select report from ripresa_v1.tick(null, 5000)')).report;

/** A claimed task of queue q with the budgets option given. */
async function withBudgets(e: Engine, budgets: unknown[], options: Record<string, unknown> = {}, queue = 'q'): Promise<Lease> {
  const id = await e.enqueue(queue, 'job', {}, { ...options, budgets });
  const l = await e.claimOne(queue, { caps: CAPS });
  expect(l.task_id).toBe(id);
  return l;
}

test.describe('budgets', () => {
  test('put_budget creates a key budget and changes its limit keeping spent, reserved and the holds; a lower limit refuses until room returns; audited', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', {});
    expect((await sqlError(putBudget(e, 'team', 'tokens', {})))?.code).toBe('22023');
    expect((await sqlError(putBudget(e, 'team', 'gold', { limit: 1 })))?.code).toBe('22023');
    expect(await putBudget(e, 'team', 'tokens', { limit: 1000, reason: 'r1' })).toEqual({ key: 'team', unit: 'tokens', limit: 1000, spent: 0, reserved: 0 });
    const l = await withBudgets(e, []);
    expect(await reserve(e, l, 0, { tokens: 40 }, ['team'])).toEqual({ status: 'reserved', unit: null, key: null });
    expect(await settle(e, l, 0, { tokens: 25 })).toBe('settled');
    expect(await reserve(e, l, 1, { tokens: 40 }, ['team'])).toMatchObject({ status: 'reserved' });
    // The probe of agents.md 2.4: (1000, 25, 40) → limit 50 → (50, 25, 40), the next reservation exhausted.
    expect(await putBudget(e, 'team', 'tokens', { limit: 50 })).toEqual({ key: 'team', unit: 'tokens', limit: 50, spent: 25, reserved: 40 });
    expect(await holds(e, l.task_id)).toBe(1);
    expect(await reserve(e, l, 2, { tokens: 1 }, ['team'])).toEqual({ status: 'exhausted', unit: 'tokens', key: 'team' });
    expect(await settle(e, l, 1, { tokens: 10 })).toBe('settled');
    expect(await keyBudget(e, 'team')).toEqual([{ scope: 'key', unit: 'tokens', limit: 50, spent: 35, reserved: 0, overrun: 0 }]);
    expect(await reserve(e, l, 2, { tokens: 15 }, ['team'])).toMatchObject({ status: 'reserved' });
    expect(await e.query("select details ->> 'limit' as l, details ->> 'reason' as r from ripresa.audit where action = 'put_budget' order by seq"))
      .toEqual([{ l: '1000', r: 'r1' }, { l: '50', r: null }]);
  });

  test('a reservation is all or nothing over the task\'s, its root\'s tree and its keys\' budgets, the first without room named in id order; a repeat is exists; settle charges usage, a unit not given in full, and records an overrun', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', {});
    await putBudget(e, 'k', 'tokens', { limit: 100 });
    const root = await withBudgets(e, [{ scope: 'tree', unit: 'tokens', limit: 60 }, { scope: 'task', unit: 'model_calls', limit: 2 }]);
    // A child's own budget, by spawn; a child's tree budget is its root's, so spawn refuses one.
    expect((await sqlError(e.query("select * from ripresa_v1.spawn($1, $2, $3, 0, 'c', 'job', '{}', $4::jsonb)",
      [root.task_id, root.epoch, root.lease_token, JSON.stringify({ budgets: [{ scope: 'tree', unit: 'tokens', limit: 1 }] })])))?.code).toBe('22023');
    const child = (await e.one<{ child_id: string }>("select child_id from ripresa_v1.spawn($1, $2, $3, 0, 'c', 'job', '{}', $4::jsonb)",
      [root.task_id, root.epoch, root.lease_token, JSON.stringify({ budgets: [{ scope: 'task', unit: 'tokens', limit: 30 }] })])).child_id;
    const c = await e.claimOne('q', { caps: CAPS });
    expect(c.task_id).toBe(child);
    // The child's call is under its task budget (30), the root's tree budget (60) and k (100).
    expect(await reserve(e, c, 0, { tokens: 25, model_calls: 1 }, ['k'])).toMatchObject({ status: 'reserved' });
    expect(await owned(e, child)).toEqual([{ scope: 'task', unit: 'tokens', limit: 30, spent: 0, reserved: 25, overrun: 0 }]);
    expect((await owned(e, root.task_id)).find((b) => b.scope === 'tree')).toMatchObject({ reserved: 25 });
    expect(await keyBudget(e, 'k')).toMatchObject([{ reserved: 25 }]);
    // The root's model_calls budget is its task's own: the child's call isn't under it.
    expect((await owned(e, root.task_id)).find((b) => b.unit === 'model_calls')).toMatchObject({ reserved: 0 });
    // A repeat after a lost reply; other amounts at the same seq are refused.
    expect(await reserve(e, c, 0, { tokens: 25, model_calls: 1 }, ['k'])).toMatchObject({ status: 'exists' });
    expect((await sqlError(reserve(e, c, 0, { tokens: 26 }, ['k'])))?.code).toBe('22023');
    // 10 more: k (the lowest id) and the tree (60 − 25) have room, the child's task budget (30 − 25)
    // hasn't: it is named, and nothing is reserved anywhere.
    expect(await reserve(e, c, 1, { tokens: 10 }, ['k'])).toEqual({ status: 'exhausted', unit: 'tokens', key: null });
    expect(await keyBudget(e, 'k')).toMatchObject([{ reserved: 25 }]);
    expect((await owned(e, root.task_id)).find((b) => b.scope === 'tree')).toMatchObject({ reserved: 25 });
    // Settled at 30 tokens (5 past the reservation: an overrun), model_calls not given: in full.
    expect(await settle(e, c, 0, { tokens: 30 })).toBe('settled');
    expect(await owned(e, child)).toEqual([{ scope: 'task', unit: 'tokens', limit: 30, spent: 30, reserved: 0, overrun: 5 }]);
    expect(await keyBudget(e, 'k')).toEqual([{ scope: 'key', unit: 'tokens', limit: 100, spent: 30, reserved: 0, overrun: 5 }]);
    expect(await holds(e, child)).toBe(0);
    expect(await settle(e, c, 0, { tokens: 30 })).toBe('settled');
    expect(await owned(e, child)).toMatchObject([{ spent: 30 }]);
    // A key no budget has is no budget; a call under none reserves nothing.
    expect(await reserve(e, c, 2, { tool_calls: 1 }, ['nobody'])).toMatchObject({ status: 'reserved' });
    expect(await holds(e, child)).toBe(0);
    // task_detail shows a task's budgets and its root's tree budget, a root its own, by scope and unit.
    const detail = async (id: string) => (await e.one<{ d: { budgets: Array<Record<string, unknown>> } }>('select ripresa_v1.task_detail($1) as d', [id]))
      .d.budgets.map((b) => `${b.scope}:${b.unit}:${b.spent}`);
    expect(await detail(child)).toEqual(['task:tokens:30', 'tree:tokens:30']);
    expect(await detail(root.task_id)).toEqual(['task:model_calls:0', 'tree:tokens:30']);
    // In that order from budgets_owner, never sorted: the CLI's plan guard (tests/cli/plans.e2e.ts)
    // over both details (it found "Sort over budgets" when the rows were aggregated in order).
    for (const id of [child, root.task_id]) {
      expect(planProblems(await statementPlans(e.client, `select ripresa_v1.task_detail('${id}')`))).toEqual([]);
    }
  });

  for (const ending of ['complete', 'fail', 'sleep', 'receive', 'wait_tasks', 'release', 'quarantine', 'continue_as_new', 'cancel', 'expired lease'] as const) {
    test(`an attempt's end charges every hold in full, summed by budget: ${ending}`, async ({ db }) => {
      const e = await Engine.open(db);
      await e.putQueue('q', { default_lease_ms: 10_000 });
      await putBudget(e, 'k', 'tokens', { limit: 1000 });
      const l = await withBudgets(e, [{ scope: 'task', unit: 'tokens', limit: 1000 }]);
      // Three holds on two budgets, two of them on the task's: 40 + 5 there, 40 on k.
      expect(await reserve(e, l, 1, { tokens: 40 }, ['k'])).toMatchObject({ status: 'reserved' });
      expect(await reserve(e, l, 2, { tokens: 5 })).toMatchObject({ status: 'reserved' });
      expect(await holds(e, l.task_id)).toBe(3);
      expect(await held(e, l.task_id)).toBe(true);
      const call = (sql: string) => e.one<{ status: string }>(sql, [l.task_id, l.epoch, l.lease_token]);
      switch (ending) {
        case 'complete': expect(await e.complete(l, null)).toBe('ok'); break;
        case 'fail': expect((await e.fail(l, BOOM, true)).status).not.toBe('lease_lost'); break;
        case 'sleep': expect((await call("select status from ripresa_v1.sleep($1, $2, $3, 3, 's', null, 60000)")).status).toBe('suspended'); break;
        case 'receive': expect((await call("select status from ripresa_v1.receive($1, $2, $3, 3, 'r', 't', 60000)")).status).toBe('waiting'); break;
        case 'wait_tasks': {
          // Suspended on a child it spawned, which hasn't run.
          const c = (await e.one<{ child_id: string }>("select child_id from ripresa_v1.spawn($1, $2, $3, 3, 'c', 'job', '{}')", [l.task_id, l.epoch, l.lease_token])).child_id;
          expect((await e.one<{ status: string }>("select status from ripresa_v1.wait_tasks($1, $2, $3, 4, 'w', array[$4]::uuid[])",
            [l.task_id, l.epoch, l.lease_token, c])).status).toBe('waiting');
          break;
        }
        case 'release': expect(await e.one<{ s: string }>('select ripresa_v1.release($1, $2, $3) as s', [l.task_id, l.epoch, l.lease_token])).toEqual({ s: 'ok' }); break;
        case 'quarantine':
          expect(await e.one<{ s: string }>(`select ripresa_v1.quarantine($1, $2, $3, '{"type": "nondeterminism", "message": "m"}') as s`,
            [l.task_id, l.epoch, l.lease_token])).not.toEqual({ s: 'lease_lost' });
          expect(await e.one<{ s: string }>('select state as s from ripresa_test.tasks where id = $1', [l.task_id])).toEqual({ s: 'quarantined' });
          break;
        case 'continue_as_new': expect((await call("select status from ripresa_v1.continue_as_new($1, $2, $3, '{}')")).status).toBe('continued'); break;
        case 'cancel':
          expect(await e.one<{ s: string }>('select ripresa_v1.cancel($1) as s', [l.task_id])).toEqual({ s: 'cancel_requested' });
          expect((await e.fail(l, BOOM, false)).status).not.toBe('lease_lost');
          break;
        case 'expired lease': await e.advance(20_000); await tick(e); break;
      }
      expect(await owned(e, l.task_id)).toEqual([{ scope: 'task', unit: 'tokens', limit: 1000, spent: 45, reserved: 0, overrun: 0 }]);
      expect(await keyBudget(e, 'k')).toEqual([{ scope: 'key', unit: 'tokens', limit: 1000, spent: 40, reserved: 0, overrun: 0 }]);
      expect(await holds(e, l.task_id)).toBe(0);
      expect(await held(e, l.task_id)).toBe(false);
      // The ended attempt's settle fails its fence: its holds were charged already.
      expect(await settle(e, l, 1, { tokens: 1 })).toBe('lease_lost');
      expect(await keyBudget(e, 'k')).toMatchObject([{ spent: 40 }]);
    });
  }

  test('concurrent reservations never overspend: eight attempts reserving and settling on one key budget, sampled', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', {});
    await putBudget(e, 'shared', 'model_calls', { limit: 50 });
    const engines: Engine[] = [];
    const leases: Lease[] = [];
    for (let i = 0; i < 8; i++) {
      const x = await Engine.open(db);
      engines.push(x);
      await x.enqueue('q', 'job', {});
      leases.push(await x.claimOne('q', { caps: CAPS }));
    }
    const sampler = await db.session();
    let over = 0;
    let samples = 0;
    let running = true;
    const sampling = (async () => {
      while (running) {
        const r = (await sampler.query<{ ok: boolean }>("select spent + reserved <= budget_limit as ok from ripresa.budgets where key = 'shared'")).rows[0]!;
        samples++;
        if (!r.ok) over++;
      }
    })();
    const reserved = await Promise.all(engines.map(async (x, i) => {
      let n = 0;
      for (let seq = 0; seq < 12; seq++) {
        const r = await reserve(x, leases[i]!, seq, { model_calls: 1 }, ['shared']);
        if (r.status === 'reserved') {
          n++;
          // Half settled at once (two attempts settling one budget concurrently), half left held.
          if (seq % 2 === 0) expect(await settle(x, leases[i]!, seq, { model_calls: 1 })).toBe('settled');
        } else {
          expect(r).toEqual({ status: 'exhausted', unit: 'model_calls', key: 'shared' });
        }
      }
      return n;
    }));
    running = false;
    await sampling;
    await sampler.end();
    expect(over).toBe(0);
    expect(samples).toBeGreaterThan(0);
    expect(reserved.reduce((a, b) => a + b, 0)).toBe(50);
    const b = (await keyBudget(e, 'shared'))[0]!;
    expect(b.spent + b.reserved).toBe(50);
    expect(b.reserved).toBe((await e.one<{ n: number }>('select coalesce(sum(amount), 0)::int as n from ripresa.budget_holds')).n);
  });

  test('at REPEATABLE READ a reservation whose snapshot predates another\'s commit on its budget raises 40001; the retry reserves', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', {});
    await putBudget(e, 'k', 'tokens', { limit: 100 });
    const a = await withBudgets(e, []);
    const other = await Engine.open(db);
    await other.enqueue('q', 'job', {});
    const b = await other.claimOne('q', { caps: CAPS });
    await e.query('begin isolation level repeatable read');
    await e.query('select 1');
    expect(await reserve(other, b, 0, { tokens: 10 }, ['k'])).toMatchObject({ status: 'reserved' });
    expect((await sqlError(reserve(e, a, 0, { tokens: 10 }, ['k'])))?.code).toBe('40001');
    await e.query('rollback');
    expect(await reserve(e, a, 0, { tokens: 10 }, ['k'])).toMatchObject({ status: 'reserved' });
    expect(await keyBudget(e, 'k')).toMatchObject([{ reserved: 20 }]);
  });

  test('task and tree budgets come only with the task their enqueue creates: a repeat by its idempotency key after it finished creates none, and no pin', async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', {});
    const budgets = [{ scope: 'task', unit: 'tokens', limit: 10 }, { scope: 'tree', unit: 'cost', limit: 10 }];
    expect((await sqlError(e.enqueue('q', 'job', {}, { budgets: [{ scope: 'key', unit: 'tokens', limit: 1 }] })))?.code).toBe('22023');
    expect((await sqlError(e.enqueue('q', 'job', {}, { budgets: [budgets[0], budgets[0]] })))?.code).toBe('22023');
    const l = await withBudgets(e, budgets, { idempotency_key: 'once' });
    expect(await e.complete(l, null)).toBe('ok');
    expect((await place(e, l.task_id)).place).toBe('bucket');
    const again = await e.one<{ task_id: string; created: boolean }>('select * from ripresa_v1.enqueue($1, $2, $3, $4::jsonb)',
      ['q', 'job', '{}', JSON.stringify({ idempotency_key: 'once', budgets })]);
    expect(again).toEqual({ task_id: l.task_id, created: false });
    expect(await e.one<{ n: number }>('select count(*)::int as n from ripresa.budgets')).toEqual({ n: 2 });
    expect(await e.query('select task_id from ripresa.budget_owners')).toEqual([{ task_id: l.task_id }]);
  });

  test("an owner leaves by the cursor with its budgets, its bucket pinned until then; a key budget stays; Resume drops the pin", async ({ db }) => {
    const e = await Engine.open(db);
    await buckets(e);
    await e.putQueue('q', { retention_ms: 3_600_000 });
    await putBudget(e, 'k', 'tokens', { limit: 100 });
    // Resume drops the pin and keeps the budgets.
    await e.putQueue('p', {});
    const r = await withBudgets(e, [{ scope: 'task', unit: 'tokens', limit: 9 }], {}, 'p');
    expect((await e.fail(r, BOOM, false)).status).toBe('failed');
    expect(await e.query('select 1 as one from ripresa.budget_owners where task_id = $1', [r.task_id])).toEqual([{ one: 1 }]);
    expect(await e.one<{ s: string }>('select ripresa_v1.resume($1) as s', [r.task_id])).toEqual({ s: 'resumed' });
    expect(await e.query('select 1 from ripresa.budget_owners where task_id = $1', [r.task_id])).toEqual([]);
    expect(await owned(e, r.task_id)).toHaveLength(1);

    const l = await withBudgets(e, [{ scope: 'task', unit: 'tokens', limit: 50 }]);
    expect(await reserve(e, l, 0, { tokens: 5 }, ['k'])).toMatchObject({ status: 'reserved' });
    expect(await settle(e, l, 0, { tokens: 5 })).toBe('settled');
    expect(await e.complete(l, null)).toBe('ok');
    const f = await e.one<{ bucket: string; row_delete: boolean }>('select bucket::text, row_delete from ripresa.finished where id = $1', [l.task_id]);
    // A budget owner is row_delete whatever its bucket, and pins it.
    expect(f.row_delete).toBe(true);
    expect(await e.query('select bucket::text from ripresa.budget_owners where task_id = $1', [l.task_id])).toEqual([{ bucket: f.bucket }]);
    const hi = (await e.one<{ hi: string }>('select hi::text from ripresa.history_buckets where id = $1', [f.bucket])).hi;
    const state = async () => (await e.one<{ s: string }>('select state as s from ripresa.history_buckets where id = $1', [f.bucket])).s;

    // Past the bucket's end with retention held off (its job's lock, taken elsewhere): the bucket
    // closes and seals, but doesn't retire while the owner's pin names it.
    const ms = (await e.one<{ ms: number }>('select ceil(extract(epoch from ($1::timestamptz - ripresa.now())) * 1000)::bigint + 1000 as ms', [hi])).ms;
    await e.advance(Number(ms));
    const job4 = await db.session();
    await job4.query('select pg_advisory_lock(ripresa.lock_space(), 4)');
    for (let i = 0; i < 4; i++) await tick(e);
    expect(await state()).toBe('sealed');
    expect(await e.query('select 1 as one from ripresa.budget_owners where task_id = $1', [l.task_id])).toEqual([{ one: 1 }]);
    await job4.query('select pg_advisory_unlock(ripresa.lock_space(), 4)');
    await job4.end();

    // Retention's cursor deletes the owner with its budget and its pin; then the bucket retires.
    for (let i = 0; i < 6 && (await e.query('select 1 from ripresa_test.tasks where id = $1', [l.task_id])).length > 0; i++) await tick(e);
    expect(await e.query('select 1 from ripresa_test.tasks where id = $1', [l.task_id])).toEqual([]);
    expect(await owned(e, l.task_id)).toEqual([]);
    expect(await e.query('select 1 from ripresa.budget_owners where task_id = $1', [l.task_id])).toEqual([]);
    expect(await keyBudget(e, 'k')).toEqual([{ scope: 'key', unit: 'tokens', limit: 100, spent: 5, reserved: 0, overrun: 0 }]);
    for (let i = 0; i < 4 && (await state()) === 'sealed'; i++) await tick(e);
    expect(['retiring', 'detached']).toContain(await state());
  });

  // G4b's generator (generative-families.e2e.ts) met this 22023, which the contract's row of
  // budget_reserve left out: a repeat at a seq whose reservation holds other amounts.
  test('a repeat at a seq holding another reservation raises 22023 naming amounts and changes nothing; the same amounts are exists', async ({ db }) => {
    const e = await Engine.open(db);
    const l = await withBudgets(e, [{ scope: 'task', unit: 'tokens', limit: 100 }, { scope: 'task', unit: 'model_calls', limit: 5 }]);
    expect(await reserve(e, l, 0, { tokens: 10, model_calls: 1 })).toMatchObject({ status: 'reserved' });
    for (const amounts of [{ tokens: 11, model_calls: 1 }, { tokens: 10 }, { tokens: 10, model_calls: 2 }]) {
      const err = await sqlError(reserve(e, l, 0, amounts));
      expect([amounts, err?.code, err?.message]).toEqual([amounts, '22023', expect.stringMatching(/^amounts: seq 0 already holds another reservation/)]);
    }
    expect((await owned(e, l.task_id)).map((b) => [b.unit, b.reserved])).toEqual([['model_calls', 1], ['tokens', 10]]);
    expect(await reserve(e, l, 0, { tokens: 10, model_calls: 1 })).toMatchObject({ status: 'exists' });
  });
});

