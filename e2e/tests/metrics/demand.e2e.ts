// The demand read for autoscalers (E18, contract "Observability (E18)", design 2.4 and 2.9's
// "Waking from zero"): ripresa_v1.demand(p_queue, p_cap) counts the due work no tick has promoted
// yet, says when its capped walks can't exclude any (due_unknown), and gives each field its own time.
import { expect, test } from '../../fixtures/index.ts';
import { Engine } from '../engine/helpers.ts';
import { type Workflow, drain, waitRow } from '../waits/helpers.ts';
import { settle } from './helpers.ts';

interface Demand {
  ready: string;
  running: string;
  counts_as_of: Date;
  counts_exact: boolean;
  due: string;
  due_as_of: Date;
  due_unknown: boolean;
  oldest_ready_age_ms: string;
}

const demand = (e: Engine, queue: string, cap = 10_000) => e.one<Demand>('select * from ripresa_v1.demand($1, $2)', [queue, cap]);
/** KEDA's query from the design's example: any ready, running or due task, or due work unknown, wakes a worker. */
const keda = async (e: Engine, queue: string, cap = 10_000) =>
  Number((await e.one<{ v: string }>(
    'select ready + running + due + case when due_unknown then 1 else 0 end as v from ripresa_v1.demand($1, $2)', [queue, cap])).v);

test.describe('waking from zero', () => {
  test('a delay, a retry and a sleep whose time has passed are due with no worker and no tick, exactly', async ({ db }) => {
    const e = await Engine.open(db);
    await e.enqueue('delayed', 'job', {}, { delay_ms: 1_000 });
    await e.enqueue('retried', 'job', {});
    const r = await e.claimOne('retried');
    expect((await e.fail(r, { type: 'step_timeout', message: 'slow' })).status).toBe('retry_scheduled');
    await e.enqueue('slept', 'job', {});
    const s = await e.claimOne('slept');
    expect((await e.sleep(s, 1, 'nap', { delayMs: 1_000 })).status).toBe('suspended');
    for (const q of ['delayed', 'retried', 'slept']) {
      expect(await demand(e, q), q).toMatchObject({ ready: '0', running: '0', due: '0', due_unknown: false, counts_exact: true });
      expect(await keda(e, q), q).toBe(0);
    }
    await e.advance(24 * 3_600_000);
    for (const q of ['delayed', 'retried', 'slept']) {
      const d = await demand(e, q);
      expect(d, q).toMatchObject({ ready: '0', due: '1', due_unknown: false });
      // No round published recently: ready and running counted, at the read's fence time.
      expect(d.counts_as_of.getTime(), q).toBe(e.now.getTime());
      expect(d.due_as_of.getTime(), q).toBe(e.now.getTime());
      expect(await keda(e, q), q).toBe(1);
    }
  });

  test("past p_cap, the walk can't exclude a queue's due work: unknown, KEDA's query 1 on every poll, until a tick", async ({ db }) => {
    const e = await Engine.open(db);
    await e.query(
      `select count(*) from generate_series(1, 100) as g,
         lateral ripresa_v1.enqueue('first', 'job', jsonb_build_object('g', g), '{"delay_ms": 1000}') as x`,
    );
    await e.enqueue('last', 'job', {}, { delay_ms: 2_000 });
    await e.enqueue('later', 'job', {}, { delay_ms: 600_000 });
    await e.advance(3_000);
    for (let poll = 0; poll < 3; poll++) {
      expect(await demand(e, 'last', 100)).toMatchObject({ ready: '0', due: '0', due_unknown: true });
      expect(await keda(e, 'last', 100)).toBe(1);
      expect(await demand(e, 'first', 100)).toMatchObject({ due: '100', due_unknown: true });
      expect(await demand(e, 'later', 100)).toMatchObject({ due: '0', due_unknown: true });
    }
    // Uncapped, the walks see every due entry: exact.
    expect(await demand(e, 'last')).toMatchObject({ due: '1', due_unknown: false });
    // One worker's tick promotes the due work of every queue; the rounds publish it.
    await e.tick();
    await settle(e.client);
    const last = await demand(e, 'last', 100);
    expect(last).toMatchObject({ ready: '1', due: '0', due_unknown: false, counts_exact: true });
    // A recent cut: ready and running as of its seal.
    const pub = await e.one<{ as_of: Date }>('select as_of from ripresa.metric_published order by gen desc limit 1');
    expect(last.counts_as_of.getTime()).toBe(pub.as_of.getTime());
    expect(await demand(e, 'first', 100)).toMatchObject({ ready: '100', due: '0', due_unknown: false });
    expect(await demand(e, 'later', 100)).toMatchObject({ due: '0', due_unknown: false });
    expect(await keda(e, 'later', 100)).toBe(0);
  });

  test("a wait whose timeout has passed is due with no worker and no tick; a capped walk past other queues' says unknown", async ({ db }) => {
    const e = await Engine.open(db);
    const short: Workflow = (ctx) => ctx.receive('r', 'never-sent', 1_000);
    const long: Workflow = (ctx) => ctx.receive('r', 'never-sent', 2_000);
    await e.enqueue('other', 'short', 1);
    await e.enqueue('other', 'short', 2);
    const id = await e.enqueue('timed', 'long', {});
    expect(await drain(e, { short }, 'other')).toEqual(['waiting', 'waiting']);
    expect(await drain(e, { long }, 'timed')).toEqual(['waiting']);
    expect(await waitRow(e, id)).toMatchObject({ kind: 'receive', deadline_at: new Date(e.now.getTime() + 2_000) });
    expect(await demand(e, 'timed')).toMatchObject({ ready: '0', running: '0', due: '0', due_unknown: false });
    expect(await keda(e, 'timed')).toBe(0);
    // The other queue's two waits time out first: the walk orders by deadline, so a cap of 1 stops
    // on them with entries still due and can't exclude this queue's; uncapped it can.
    await e.advance(1_999);
    expect(await demand(e, 'timed')).toMatchObject({ due: '0', due_unknown: false });
    expect(await demand(e, 'timed', 1)).toMatchObject({ due: '0', due_unknown: true });
    expect(await keda(e, 'timed', 1)).toBe(1);
    expect(await demand(e, 'other')).toMatchObject({ due: '2', due_unknown: false });
    await e.advance(1);
    const d = await demand(e, 'timed');
    expect(d).toMatchObject({ ready: '0', running: '0', due: '1', due_unknown: false });
    expect(d.due_as_of.getTime()).toBe(e.now.getTime());
    expect(await keda(e, 'timed')).toBe(1);
    // A tick resolves the timed-out waits: the tasks are ready, and nothing is due any more.
    expect((await e.tick(60_000)).report.waits).toMatchObject({ resolved: 3 });
    await settle(e.client);
    expect(await demand(e, 'timed', 1)).toMatchObject({ ready: '1', due: '0', due_unknown: false, counts_exact: true });
    expect(await demand(e, 'other', 1)).toMatchObject({ ready: '2', due: '0', due_unknown: false });
  });

  test('a REPEATABLE READ or SERIALIZABLE call raises 25000 with its hint', async ({ db }) => {
    const e = await Engine.open(db);
    for (const level of ['repeatable read', 'serializable']) {
      await e.query(`begin isolation level ${level}`);
      const err = await demand(e, 'q').then(() => null, (x: { code?: string; hint?: string }) => x);
      await e.query('rollback');
      expect(err?.code, level).toBe('25000');
      expect(err?.hint, level).toMatch(/READ COMMITTED/);
    }
  });
});
