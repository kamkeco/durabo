// Ports of research/pgtask/p4_waits.py (a) to (c): timeouts are recorded outcomes, so replays
// take the same branch. Driven on the database clock (ripresa.fake_now) with tick called by hand.

import { expect, test } from '../../fixtures/index.ts';
import { Engine } from '../engine/helpers.ts';
import { type Workflow, checkpointAt, drain, mailbox, send, waitRow } from './helpers.ts';

test.describe('wait timeouts', () => {
  test('a timeout ladder on a message that never arrives climbs every rung', async ({ db }) => {
    const e = await Engine.open(db);
    const ladder: Workflow = async (ctx) => {
      let rungs = 0;
      let outcome: unknown = null;
      while (rungs < 3) {
        const o = await ctx.receive(`w${rungs}`, 'never-sent', 1_000);
        if (o.outcome === 'value') {
          outcome = o;
          break;
        }
        rungs++;
      }
      return { rungs, outcome };
    };
    const id = await e.enqueue('q', 'ladder', {});
    const ends: string[] = [];
    for (let rung = 0; rung < 3; rung++) {
      ends.push(...(await drain(e, { ladder })));
      const deadline = new Date(e.now.getTime() + 1_000);
      expect(await waitRow(e, id)).toMatchObject({ seq: rung, kind: 'receive', deadline_at: deadline });
      // tick says when the deadline falls due, and leaves the wait alone until then.
      await e.advance(999);
      const early = await e.tick(60_000);
      expect(early.next_due_at).toEqual(deadline);
      expect(early.report.waits).toMatchObject({ resolved: 0, more: false });
      expect(await drain(e, { ladder })).toEqual([]);
      await e.advance(1);
      expect((await e.tick(60_000)).report.waits).toMatchObject({ resolved: 1 });
    }
    ends.push(...(await drain(e, { ladder })));
    expect(ends).toEqual(['waiting', 'waiting', 'waiting', 'complete:ok']);
    expect((await e.task(id)).result).toEqual({ rungs: 3, outcome: null });
    expect((await e.checkpoints(id)).map((c) => [c.seq, c.kind, c.name, c.value])).toEqual([
      [0, 'receive', 'w0', { outcome: 'timeout' }],
      [1, 'receive', 'w1', { outcome: 'timeout' }],
      [2, 'receive', 'w2', { outcome: 'timeout' }],
    ]);
  });

  for (const failOnce of [false, true]) {
    const after = failOnce ? 'a failure and retry' : 'a sleep';
    test(`an approval landing just after its 2 s timeout keeps the timeout branch after ${after}: one email`, async ({ db, fx }) => {
      const e = await Engine.open(db);
      const approval: Workflow = async (ctx) => {
        const id = ctx.lease.task_id;
        const decision = await ctx.receive('approval', 'decision', 2_000);
        const approved = decision.outcome === 'value';
        await ctx.step(approved ? 'send-approval-email' : 'send-rejection-email', async () => {
          await fx.record(`${approved ? 'approval' : 'rejection'}-email:${id}`);
          return 'sent';
        });
        if (ctx.payload.fail_once && ctx.lease.failures === 0) throw new Error('fail after deciding, to force a retry');
        await ctx.sleep('cooldown', 1_000);
        return { approved, failures: ctx.lease.failures };
      };
      const id = await e.enqueue('q', 'approval', { fail_once: failOnce }, { retry: { kind: 'fixed', delay_ms: 500 } });
      expect(await drain(e, { approval })).toEqual(['waiting']);
      await e.advance(2_000);
      expect((await e.tick(60_000)).report.waits).toMatchObject({ resolved: 1 });
      expect((await checkpointAt(e, id, 0))?.value).toEqual({ outcome: 'timeout' });

      // The approval lands 0.6 s after the timeout, before the task runs again.
      await e.advance(600);
      expect((await send(e, id, 'decision', { approved: true })).status).toBe('queued');
      if (failOnce) {
        expect(await drain(e, { approval })).toEqual(['fail:retry_scheduled']);
        await e.advance(500);
        await e.tick(60_000);
      }
      expect(await drain(e, { approval })).toEqual(['suspended']);
      await e.advance(1_000);
      await e.tick(60_000);
      expect(await drain(e, { approval })).toEqual(['complete:ok']);

      const t = await e.task(id);
      expect(t.state).toBe('succeeded');
      expect(t.result).toEqual({ approved: false, failures: failOnce ? 1 : 0 });
      await fx.expectExactlyOnce(`rejection-email:${id}`);
      await fx.expectNever(`approval-email:${id}`);
      // The late approval was kept, not dropped: a later receive on the topic would take it.
      expect(await mailbox(e, id, 'decision')).toEqual([{ approved: true }]);
    });
  }
});
