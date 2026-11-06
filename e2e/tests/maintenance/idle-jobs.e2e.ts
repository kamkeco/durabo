// The idle tick's retention and cascade jobs exit early (contract section 8, "Retention"; flow
// control's slice 4 measured them the largest shares of an idle tick left, 9 and 8 buffers, the
// other jobs 5 each). Retention probes its deferred rows once, reads the oldest reservation once
// (deleting only when one is due), and looks at worker registrations only once the bound its sweep
// row keeps has passed; the cascade, with no deferred row, asks three empty index heads. Neither
// skips work owed: a registration whose clock was set back before the last look is looked at again.

import { expect, test } from '../../fixtures/index.ts';
import { callBuffers } from '../claims/helpers.ts';
import { Engine } from '../engine/helpers.ts';

const WEEK = 7 * 24 * 3600 * 1000;
const job = (name: string) => `select ripresa.tick_${name}(ripresa.now(), clock_timestamp() + interval '100 milliseconds', 4)`;

test.describe('the idle tick', () => {
  test("retention and the cascade cost an idle tick no more than promote's probe and one or two buffers", async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', {});
    await e.query(`select ripresa_v1.enqueue('q', 'job', '{}') from generate_series(1, 1000)`);
    await e.query(`select ripresa_v1.register_worker(ripresa.uuidv7(), '{"queues": ["q"]}') from generate_series(1, 500)`);
    await e.query('vacuum analyze ripresa.workers');
    for (const s of ['jit = off', 'enable_seqscan = off', 'enable_bitmapscan = off', 'enable_sort = off']) await e.query(`set ${s}`);
    for (let i = 0; i < 8; i++) await e.tick();
    const cost: Record<string, number> = {};
    for (const name of ['promote', 'cascade', 'retention']) {
      for (let i = 0; i < 4; i++) await e.query(job(name));
      cost[name] = Math.min(await callBuffers(e.client, job(name)), await callBuffers(e.client, job(name)));
    }
    // At 742c615 merged with main, promote 6, cascade 9, retention 10 (15 with item 2's two probes
    // of the registrations); now 6, 6 and 7.
    expect(cost.cascade).toBeLessThanOrEqual(cost.promote! + 1);
    expect(cost.retention).toBeLessThanOrEqual(cost.promote! + 2);
  });

  test("an idle tick reports the oldest registration's due time from the sweep row, and a clock set back before the last look looks again", async ({ db }) => {
    const e = await Engine.open(db);
    const first = '01a1b21d-0000-7000-8000-00000000000a';
    const early = '01a1b21d-0000-7000-8000-00000000000b';
    await e.query("select ripresa_v1.register_worker($1, '{}')", [first]);
    const due = e.now.getTime() + WEEK;
    expect(Date.parse((await e.tick()).report.retention!.next_due_at as string)).toBe(due);
    // Idle ticks read the bound, not the registration: the same due time.
    await e.advance(1000);
    expect(Date.parse((await e.tick()).report.retention!.next_due_at as string)).toBe(due);

    // The clock set back two weeks: a registration made then is due before the bound, and is deleted.
    await e.advance(-2 * WEEK);
    await e.query("select ripresa_v1.register_worker($1, '{}')", [early]);
    await e.advance(WEEK + 1);
    expect((await e.tick()).report.retention).toMatchObject({ workers_deleted: 1, errors: 0 });
    expect(await e.query('select id from ripresa.workers')).toEqual([{ id: first }]);
  });
});
