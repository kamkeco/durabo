// Faults the research reproduced in Absurd that no other test reproduced as such
// (docs/spec/research-faults.md lists them all, each with the test that shows Ripresa doesn't have
// it): a checkpoint written by a finished attempt or under another task's lease (research/astra,
// probe 3), and a malformed time policy that wedges every claim on its queue (research/opus e15,
// research/astra probe 2).

import { expect, test } from '../../fixtures/index.ts';
import { type Claimed, Engine, sqlError } from './helpers.ts';

const LOST = { status: 'lease_lost', value: null };

test.describe('faults the research reproduced in Absurd', () => {
  test("a checkpoint from an attempt that has completed, or under another task's lease, is lease_lost and writes nothing", async ({ db }) => {
    const e = await Engine.open(db);
    const a = await e.enqueue('q', 'job', {});
    const b = await e.enqueue('q', 'job', {});
    const claimed = await e.claim('q', { limit: 2 });
    const la = claimed.find((c) => c.task_id === a) as Claimed;
    const lb = claimed.find((c) => c.task_id === b) as Claimed;
    expect(await e.complete(la, 'done')).toBe('ok');

    // Absurd accepted both: a completed run's checkpoint, and a run owning another task's.
    expect(await e.putCheckpoint(la, 0, 'step', 's', { ok: 'after the end' })).toEqual(LOST);
    expect(await e.putCheckpoint({ task_id: a, epoch: lb.epoch, lease_token: lb.lease_token }, 0, 'step', 's', { ok: 'borrowed' })).toEqual(LOST);
    expect(await e.putCheckpoint({ task_id: b, epoch: la.epoch, lease_token: la.lease_token }, 0, 'step', 's', { ok: 'borrowed' })).toEqual(LOST);
    expect(await e.checkpoints(a)).toEqual([]);
    expect(await e.checkpoints(b)).toEqual([]);
    expect((await e.task(a)).state).toBe('succeeded');
    // b's own lease still writes.
    expect(await e.putCheckpoint(lb, 0, 'step', 's', { ok: 'mine' })).toEqual({ status: 'stored', value: { ok: 'mine' } });
  });

  test("deadlines that are fractional, strings or out of range (Absurd's poison cancellation policy) never wedge their queue: enqueue refuses them, or claims and tick process them", async ({ db }) => {
    const e = await Engine.open(db);
    // Absurd: max_duration=45.0 (Python's total_seconds()), maxDelay: 2.5, max_delay: "oops".
    const bad: Record<string, unknown>[] = [
      { total_ms: 45.0 },
      { start_ms: 2.5 },
      { total_ms: 45.5 },
      { start_ms: 'oops' },
      { total_ms: '45000' },
      { start_ms: 1e300 },
      { total_ms: -0.5 },
    ];
    const accepted: string[] = [];
    for (const deadlines of bad) {
      const err = await sqlError(e.enqueue('q', 'job', {}, { deadlines }));
      if (err === null) accepted.push(JSON.stringify(deadlines));
      else expect({ deadlines, code: err.code }).toEqual({ deadlines, code: '22023' });
    }
    console.log(`deadlines accepted: ${accepted.length === 0 ? 'none' : accepted.join(', ')}`);

    // Healthy work on the same queue is claimed and finished, and tick runs every job without an
    // error, before and after any accepted deadline has passed.
    const healthy = await e.enqueue('q', 'job', {});
    const claimed = await e.claim('q', { limit: 20 });
    expect(claimed.map((c) => c.task_id)).toContain(healthy);
    for (const c of claimed) expect(await e.complete(c, 'done')).toBe('ok');
    const errors = (report: Record<string, Record<string, unknown>>) =>
      Object.entries(report).filter(([, r]) => typeof r === 'object' && r !== null && (Number(r.errors ?? 0) > 0 || Number(r.quarantined ?? 0) > 0));
    expect(errors((await e.tick(60_000)).report)).toEqual([]);
    await e.advance(3_600_000);
    expect(errors((await e.tick(60_000)).report)).toEqual([]);
    const again = await e.enqueue('q', 'job', {});
    expect((await e.claimOne('q')).task_id).toBe(again);
  });
});
