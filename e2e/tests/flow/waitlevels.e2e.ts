// RP005 at every isolation level (contract: "Flow control (E09)", "Keeping slots while waiting for
// children"; section 3, Snapshots; review B1 of slice 4): flow_check_wait confirms on current rows
// what it refuses on, so a wait that would complete is never refused because the parent's snapshot
// predates a raise of the limit or a claim of the child. It waits, or raises 40001 and waits on the
// retry. A wait that can't complete is still refused at every level.

import { expect, test } from '../../fixtures/index.ts';
import { Engine, sqlError } from '../engine/helpers.ts';
import { spawn, waitTasks } from '../waits/helpers.ts';
import { i7Violations, lease, states } from './helpers.ts';

const LEVELS = ['read committed', 'repeatable read', 'serializable'] as const;
const KINDS = [
  { kind: 'queue', limit: 'max_running', keep: 'keep_slots', key: null },
  { kind: 'key', limit: 'max_running_per_key', keep: 'keep_slots_per_key', key: 'k' },
] as const;

for (const k of KINDS) {
  const opts = k.key === null ? {} : { concurrency_key: k.key };

  /** A parent holding the only slot of queue q's limit, kept while it waits, and its child under it. */
  async function setup(e: Engine, q: string) {
    await e.putQueue(q, { [k.limit]: 1, [k.keep]: true });
    const parent = await e.enqueue(q, 'job', 'parent', opts);
    const p = await e.claimOne(q);
    expect(p.task_id).toBe(parent);
    const child = (await spawn(e, lease(p), 0, 'c', 'job', 'child', opts)).child_id as string;
    return { parent, p, child };
  }

  for (const change of ['raise', 'raise and claim'] as const) {
    test(`${k.kind} limit: a wait after a committed ${change} of the child, newer than the parent's snapshot, waits at every level, or raises 40001 and waits on the retry; never RP005`, async ({ db }) => {
      const a = await Engine.open(db);
      const b = await Engine.open(db);
      let n = 0;
      for (const level of LEVELS) {
        const q = `q${++n}`;
        const { parent, p, child } = await setup(a, q);
        await a.query(`begin isolation level ${level}`);
        await a.query('select 1');
        await b.putQueue(q, { [k.limit]: 2 });
        let claimed: Awaited<ReturnType<Engine['claimOne']>> | null = null;
        if (change === 'raise and claim') {
          await b.tick();
          claimed = await b.claimOne(q);
          expect(claimed.task_id, level).toBe(child);
        }
        const wait = () => waitTasks(a, lease(p), 1, 'w', [child]);
        const err = await sqlError(wait());
        const first = err === null ? 'waiting' : err.code;
        expect(first, `${level}: ${err?.message}`).toBe(level === 'read committed' ? 'waiting' : '40001');
        if (err === null) {
          await a.query('commit');
        } else {
          await a.query('rollback');
          expect((await wait()).status, level).toBe('waiting');
        }
        // The wait completes: the child runs (or already does) and ends, which wakes the parent.
        if (claimed === null) {
          await b.tick();
          claimed = await b.claimOne(q);
        }
        expect(claimed.task_id, level).toBe(child);
        expect(await b.complete(lease(claimed)), level).toBe('ok');
        expect(await states(a, [parent]), level).toEqual(['ready']);
      }
      expect(await i7Violations(a.client)).toEqual({});
    });
  }

  test(`${k.kind} limit: a wait that can't complete is still refused with RP005 at every level, beside an unrelated change committed after the snapshot`, async ({ db }) => {
    const a = await Engine.open(db);
    const b = await Engine.open(db);
    let n = 0;
    for (const level of LEVELS) {
      const q = `d${++n}`;
      const { parent, p, child } = await setup(a, q);
      await a.query(`begin isolation level ${level}`);
      await a.query('select 1');
      await b.enqueue('elsewhere', 'job', `x${n}`);
      const err = await sqlError(waitTasks(a, lease(p), 1, 'w', [child]));
      expect(err?.code, `${level}: ${err?.message}`).toBe('RP005');
      await a.query('rollback');
      expect(await states(a, [parent, child]), level).toEqual(['running', 'held']);
    }
  });

  test(`${k.kind} limit: while a change of the child is under way the wait isn't refused on it, and the refusal path never waits`, async ({ db }) => {
    const a = await Engine.open(db);
    const b = await Engine.open(db);
    const { p, child } = await setup(a, 'u');
    await b.query('begin');
    await b.query('select 1 from ripresa.tasks where id = $1 for no key update', [child]);
    expect((await waitTasks(a, lease(p), 1, 'w', [child])).status).toBe('waiting');
    await b.query('rollback');
  });
}
