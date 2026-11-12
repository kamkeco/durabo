// Flow control under crashes (E09 "done when"; E15's kind of fault): workers killed in the middle of
// a claim, workers that vanish holding leases, and every way an attempt ends, in a random order.
// After every step I7's catalog queries hold (slots never over-allocated, each owned by its
// attempt), and a reaper pass that can lock every expired holder frees all their slots: none stays
// leaked past one eligible pass. RIPRESA_E2E_SEED replays a run, RIPRESA_E2E_STEPS makes it longer.

import { signalBackend } from '../../support/backends.ts';
import { expect, test } from '../../fixtures/index.ts';
import { Engine, type Lease, Rng, seedFromEnv } from '../engine/helpers.ts';
import { spawn, waitTasks } from '../waits/helpers.ts';
import { i7Violations, lease } from './helpers.ts';

const STEPS = Number(process.env.RIPRESA_E2E_STEPS ?? 250);
const KEYS = ['k0', 'k1', 'k2', null] as const;

test('random claims, exits, sleeps and kills never over-allocate a slot or leak one past an eligible reaper pass', { timeout: 300_000 }, async ({ db }) => {
  const seed = seedFromEnv();
  const rng = new Rng(seed);
  const monitor = await Engine.open(db);
  // The queue's own limit frees slots on suspension; its keys' limits keep them.
  await monitor.putQueue('q', { max_running: 5, max_running_per_key: 2, keep_slots_per_key: true, default_max_attempts: 3 });
  for (let i = 0; i < 40; i++) {
    const key = rng.pick(KEYS);
    await monitor.enqueue('q', 'job', i, key === null ? {} : { concurrency_key: key });
  }
  const workers: Engine[] = [];
  for (let i = 0; i < 4; i++) workers.push(await Engine.open(db));
  const leases: Lease[] = [];
  // Each task's next seq for a child wait (E06): a spawn and a wait_tasks per wait.
  const seqs = new Map<string, number>();
  let now = monitor.now.getTime();
  const everyone = () => [monitor, ...workers];
  const advance = async (ms: number) => {
    now += ms;
    for (const e of everyone()) await e.setNow(new Date(now));
  };
  const check = async (what: string) => {
    expect(await i7Violations(monitor.client), `seed ${seed}: after ${what}`).toEqual({});
  };
  // The expired holders a pass will find, when no session holds a row: their slots must all be gone
  // after it (I7(3), an eligible pass).
  const tickFreesExpired = async (what: string) => {
    const expired = await monitor.query<{ task_id: string; epoch: string }>(`
      select s.task_id, s.epoch from ripresa.flow_slots as s
      join ripresa.tasks as t on t.id = s.task_id and t.epoch = s.epoch and t.state = 'running'
      left join ripresa.leases as l on l.task_id = t.id
      where l.task_id is null or l.expires_at <= $1`, [new Date(now)]);
    await monitor.tick();
    const left = await monitor.query('select task_id, epoch from ripresa.flow_slots where (task_id, epoch) in (select * from unnest($1::uuid[], $2::bigint[]))', [
      expired.map((r) => r.task_id),
      expired.map((r) => r.epoch),
    ]);
    expect(left, `seed ${seed}: ${what}: slots of expired holders left after an eligible pass`).toEqual([]);
  };

  for (let step = 0; step < STEPS; step++) {
    const roll = rng.next();
    const w = rng.int(0, workers.length - 1);
    const worker = workers[w] as Engine;
    let what: string;
    if (roll < 0.3) {
      what = 'claim';
      for (const c of await worker.claim('q', { limit: rng.int(1, 3), leaseMs: 5_000 })) if (c.task_id !== null) leases.push(lease(c));
    } else if (roll < 0.62 && leases.length > 0) {
      const l = leases.splice(rng.int(0, leases.length - 1), 1)[0] as Lease;
      // The run's first exit is a child wait, so every seed waits on children at least once.
      const how = seqs.size === 0 ? 'wait' : rng.pick(['complete', 'complete', 'fail', 'sleep', 'release', 'wait'] as const);
      what = how;
      if (how === 'wait') {
        // A child wait (E06): the child, without a key, runs under the queue's own limit only, so
        // parents keeping key slots can't hold back what they wait for.
        const seq = seqs.get(l.task_id) ?? 0;
        seqs.set(l.task_id, seq + 2);
        const child = await spawn(worker, l, seq, `c${seq}`, 'job', 'child');
        if (child.child_id !== null) await waitTasks(worker, l, seq + 1, `w${seq}`, [child.child_id]);
      } else if (how === 'complete') await worker.complete(l);
      else if (how === 'fail') await worker.fail(l, { type: 'Boom', message: 'boom' }, true);
      else if (how === 'sleep') await worker.sleep(l, 0, 'nap', { delayMs: rng.int(500, 4_000) });
      else await worker.release(l);
    } else if (roll < 0.7) {
      // Killed in the middle of a claim: the claim's transaction rolls back.
      what = 'a worker killed mid-claim';
      worker.client.on('error', () => {});
      const pid = await worker.pid();
      await worker.client.query('begin');
      await worker.claim('q', { limit: rng.int(1, 3), leaseMs: 5_000 });
      expect(await signalBackend(db.directUrl, pid, 'terminate')).toBe(true);
      await worker.client.query('select 1').catch(() => {});
      for (let i = 0; i < 200; i++) {
        const alive = await monitor.query('select 1 from pg_stat_activity where pid = $1', [pid]);
        if (alive.length === 0) break;
        await new Promise((r) => setTimeout(r, 10));
      }
      workers[w] = await Engine.open(db, new Date(now).toISOString());
    } else if (roll < 0.76 && leases.length > 0) {
      // A worker that vanishes holding a lease: only the reaper can free its slots.
      what = 'a lease abandoned';
      leases.splice(rng.int(0, leases.length - 1), 1);
    } else {
      what = 'time passing and tick';
      await advance(rng.int(500, 6_000));
      await tickFreesExpired(`step ${step}`);
    }
    await check(`step ${step} (${what})`);
  }

  // Drain: every task finishes, and every slot is free again.
  for (let round = 0; round < 300; round++) {
    const open = await monitor.query<{ n: number }>("select count(*)::int as n from ripresa.tasks where state not in ('succeeded', 'failed', 'cancelled')");
    if (open[0]?.n === 0) break;
    await advance(6_000);
    await tickFreesExpired(`drain ${round}`);
    for (const c of await monitor.claim('q', { limit: 10, leaseMs: 5_000 })) if (c.task_id !== null) await monitor.complete(lease(c));
    await check(`drain round ${round}`);
  }
  expect(await monitor.query("select count(*)::int as n from ripresa.tasks where state not in ('succeeded', 'failed', 'cancelled')"), `seed ${seed}`).toEqual([{ n: 0 }]);
  expect(await monitor.query('select count(*)::int as n from ripresa.flow_slots'), `seed ${seed}`).toEqual([{ n: 0 }]);
  // The run waited on children.
  expect((await monitor.query<{ n: number }>('select count(*)::int as n from ripresa_test.tasks where parent_id is not null'))[0]?.n, `seed ${seed}`).toBeGreaterThan(0);
  await check('the drain');
});
