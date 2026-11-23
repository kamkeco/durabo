// Invalid input to the E06 functions raises 22023 naming the field, before anything is locked or
// written, whether or not the operation's seq is already stored.

import { expect, test } from '../../fixtures/index.ts';
import { Engine, sqlError } from '../engine/helpers.ts';
import { sessionAt, spawn, waitTasks } from './helpers.ts';

const CAPS = [
  { task: 'parent', version: 1 },
  { task: 'child', version: 1 },
];

test.describe('input checks of waits and child workflows', () => {
  test('a child list that is empty, over 1,000 long, nested, null-holding or repeating is invalid input', async ({ db }) => {
    const e = await Engine.open(db);
    await e.enqueue('q', 'parent', {});
    const p = await e.claimOne('q', { caps: CAPS });
    const a = (await spawn(e, p, 0, 's0', 'child', {})).child_id as string;
    const b = (await spawn(e, p, 1, 's1', 'child', {})).child_id as string;
    const call = (children: string) =>
      sqlError(e.query(`select * from ripresa_v1.wait_tasks($1, $2, $3, 2, 'w', ${children}, 'all')`, [p.task_id, p.epoch, p.lease_token]));
    // A wait covers at most 1,000 tasks, which bounds what its resolution records in one transaction.
    const over = `(select array_agg(gen_random_uuid()) from generate_series(1, 1001))`;
    for (const children of [`'{}'::uuid[]`, over, `array[['${a}', '${b}']]::uuid[]`, `array['${a}', null]::uuid[]`, `array['${a}', '${a}']::uuid[]`]) {
      expect(await call(children)).toMatchObject({ code: '22023', message: expect.stringMatching(/^children: /) });
    }
    expect((await waitTasks(e, p, 2, 'w', [a, b])).status).toBe('waiting');
  });

  test("spawn checks its options before taking the lock, and on a replay too", async ({ db, sessions }) => {
    const e = await Engine.open(db);
    const parent = await e.enqueue('q', 'parent', {});
    const p = await e.claimOne('q', { caps: CAPS });
    expect((await spawn(e, p, 0, 's', 'child', {})).status).toBe('stored');
    // A replay of the stored spawn with invalid options is still invalid input.
    for (const options of [{ priority: 99999 }, { deadlines: { run_ms: -1 } }, { retry: { kind: 'sometimes' } }, { run_at: '2030-01-01T00:00:00Z', delay_ms: 5 }]) {
      expect((await sqlError(spawn(e, p, 0, 's', 'child', {}, options)))?.code).toBe('22023');
    }
    // With the parent's row held elsewhere, invalid options fail at once instead of waiting.
    const holder = await sessions.holding('holder', 'select 1 from ripresa.tasks where id = $1 for update', [parent]);
    const caller = await sessionAt(sessions, 'caller', 'read committed');
    await caller.query("select set_config('lock_timeout', '30s', false)");
    const err = await sqlError(caller.query('select * from ripresa_v1.spawn($1, $2, $3, 1, $4, $5, $6, $7)', [
      p.task_id, p.epoch, p.lease_token, 's1', 'child', '{}', JSON.stringify({ deadlines: { nope: 1 } }),
    ]));
    expect(err).toMatchObject({ code: '22023', message: expect.stringMatching(/options\.deadlines\.nope: /) });
    await holder.rollback();
    expect((await spawn(e, p, 0, 's', 'child', {})).status).toBe('exists');
  });

  // G4b's generator (generative-families.e2e.ts, seed 4): the engine's reserved prefixes, a schedule
  // occurrence's key and headers, were checked only where spawn creates the child, so a replay
  // answered exists or conflict, and a stale lease lease_lost, instead of 22023.
  test('spawn refuses the reserved key and header prefixes on a replay and on a lost lease too', async ({ db }) => {
    const e = await Engine.open(db);
    await e.enqueue('q', 'parent', {});
    const p = await e.claimOne('q', { caps: CAPS });
    expect((await spawn(e, p, 0, 's', 'child', {})).status).toBe('stored');
    const reserved = [{ idempotency_key: 'ripresa:schedule:s@2030-01-01T00:00:00.000000Z' }, { headers: { 'ripresa-schedule': 's' } }];
    for (const options of reserved) {
      // A replay of the stored spawn, and a call at another seq.
      for (const seq of [0, 1]) {
        expect(await sqlError(spawn(e, p, seq, 's', 'child', {}, options))).toMatchObject({
          code: '22023',
          message: expect.stringMatching(/^options\.(idempotency_key|headers): .*reserved/),
        });
      }
      // A stale lease's call is invalid input too, not lease_lost.
      const stale = { ...p, lease_token: '00000000-0000-4000-8000-0000000000ff' };
      expect((await sqlError(spawn(e, stale, 1, 's', 'child', {}, options)))?.code).toBe('22023');
    }
    expect((await spawn(e, p, 0, 's', 'child', {})).status).toBe('exists');
  });
});
