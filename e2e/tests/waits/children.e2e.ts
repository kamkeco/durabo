import { expect, test } from '../../fixtures/index.ts';
import { Engine, sqlError } from '../engine/helpers.ts';
import { type ChildResult, type Outcome, type Workflow, checkpointAt, childWaitAt, drain, waitResults, mailbox, send, spawn, waitTasks, continueAsNew } from './helpers.ts';

const CHILD_CAPS = [{ task: 'parent', version: 1 }, { task: 'child', version: 1 }];

test.describe('child workflows', () => {
  test('spawn creates the child and checkpoints its id in one transaction, so a replay finds the same child', async ({ db }) => {
    const e = await Engine.open(db);
    const root = await e.enqueue('q', 'parent', {});
    const p = await e.claimOne('q', { caps: CHILD_CAPS });
    const first = await spawn(e, p, 0, 'spawn-child', 'child', { n: 1 }, { priority: 5 });
    expect(first).toMatchObject({ status: 'stored', created: true });
    const child = first.child_id as string;
    expect(await spawn(e, p, 0, 'spawn-child', 'child', { n: 1 }, { priority: 5 })).toEqual({ status: 'exists', child_id: child, created: true });
    expect((await spawn(e, p, 0, 'another', 'child', {})).status).toBe('conflict');
    expect(await checkpointAt(e, root, 0)).toEqual({ kind: 'spawn', name: 'spawn-child', value: { task_id: child, created: true } });
    expect(await e.query('select queue, priority, parent_id, root_id, state from ripresa.tasks where id = $1', [child])).toEqual([
      { queue: 'q', priority: 5, parent_id: root, root_id: root, state: 'ready' },
    ]);
    // A grandchild keeps the root; options.queue places a child elsewhere.
    const c = await e.claimOne('q', { caps: CHILD_CAPS });
    expect(c).toMatchObject({ task_id: child, parent_id: root, root_id: root });
    const g = await spawn(e, c, 0, 'grandchild', 'child', {}, { queue: 'other' });
    expect(await e.query('select queue, parent_id, root_id from ripresa.tasks where id = $1', [g.child_id])).toEqual([
      { queue: 'other', parent_id: child, root_id: root },
    ]);
    // Invalid options are refused and create nothing.
    const err = await sqlError(spawn(e, p, 1, 'bad', 'child', {}, { priority: 99999 }));
    expect(err).toMatchObject({ code: '22023', message: expect.stringMatching(/^options\.priority: /) });
    expect((await sqlError(spawn(e, p, 1, 'bad', 'child', {}, { nope: 1 })))?.message).toMatch(/^options\.nope: /);
    expect((await db.one<{ n: number }>('select count(*)::int as n from ripresa.tasks')).n).toBe(3);
  });

  test('a parent waiting for all of its children suspends, and gets their results in spawn order', async ({ db }) => {
    const e = await Engine.open(db);
    const root = await e.enqueue('q', 'parent', {});
    const p = await e.claimOne('q', { caps: CHILD_CAPS });
    const kids: string[] = [];
    for (let i = 0; i < 3; i++) kids.push((await spawn(e, p, i, `spawn-${i}`, 'child', { i })).child_id as string);
    // Only the parent's own children can be waited for.
    const stranger = await e.enqueue('q', 'job', {});
    expect((await sqlError(waitTasks(e, p, 3, 'all', [...kids, stranger])))?.message).toMatch(/is not a child of this task/);

    expect(await waitTasks(e, p, 3, 'all', kids)).toEqual({ status: 'waiting', outcome: null, deadline_at: null });
    expect((await e.task(root)).state).toBe('waiting');
    expect(await e.query('select * from ripresa.leases')).toEqual([]);

    // Children finish out of order: the second fails, the third, then the first succeed.
    const claimed = await e.claim('q', { caps: CHILD_CAPS, limit: 3 });
    const byId = new Map(claimed.map((c) => [c.task_id, c]));
    await e.fail(byId.get(kids[1] as string)!, { type: 'Boom', message: 'second' }, false);
    await e.complete(byId.get(kids[2] as string)!, 'third');
    expect((await e.task(root)).state).toBe('waiting');
    await e.complete(byId.get(kids[0] as string)!, 'first');
    expect((await e.task(root)).state).toBe('ready');

    const want = [
      { task_id: kids[0], state: 'succeeded', result: 'first', error: null },
      { task_id: kids[1], state: 'failed', result: null, error: { type: 'Boom', message: 'second' } },
      { task_id: kids[2], state: 'succeeded', result: 'third', error: null },
    ];
    // The checkpoint holds the outcome and the count; the rows hold each child, in spawn order.
    expect((await checkpointAt(e, root, 3))?.value).toEqual({ outcome: 'value', value: { mode: 'all', count: 3 } });
    expect(await childWaitAt(e, root, 3)).toEqual({ outcome: 'value', value: want });
    expect(await waitResults(e, root, 3, 2)).toEqual(want.map((row, idx) => ({ idx, ...row })));
    const p2 = await e.claimOne('q', { caps: CHILD_CAPS });
    expect(await waitTasks(e, p2, 3, 'all', kids)).toMatchObject({ status: 'exists', outcome: { outcome: 'value', value: { mode: 'all', count: 3 } } });
    // All finished already: the next wait resolves at once and keeps the lease.
    expect(await waitTasks(e, p2, 4, 'again', [kids[2] as string])).toMatchObject({ status: 'resolved' });
    expect((await e.task(root)).state).toBe('running');
  });

  test('wait-for-first records the winner, and the replay gets it after the others finish', async ({ db }) => {
    const e = await Engine.open(db);
    const root = await e.enqueue('q', 'parent', {});
    const p = await e.claimOne('q', { caps: CHILD_CAPS });
    const kids: string[] = [];
    for (let i = 0; i < 3; i++) kids.push((await spawn(e, p, i, `spawn-${i}`, 'child', { i })).child_id as string);
    expect((await waitTasks(e, p, 3, 'race', kids, 'first')).status).toBe('waiting');
    const claimed = new Map((await e.claim('q', { caps: CHILD_CAPS, limit: 3 })).map((c) => [c.task_id, c]));
    await e.complete(claimed.get(kids[1] as string)!, 'winner');
    const winner = { outcome: 'value', value: { index: 1, task_id: kids[1], state: 'succeeded', result: 'winner', error: null } };
    const stored = { outcome: 'value', value: { mode: 'first', count: 1, index: 1 } };
    expect((await checkpointAt(e, root, 3))?.value).toEqual(stored);
    expect(await childWaitAt(e, root, 3)).toEqual(winner);
    // The others finish before the parent runs again; the parent replays the same winner.
    await e.complete(claimed.get(kids[0] as string)!, 'late');
    await e.complete(claimed.get(kids[2] as string)!, 'later');
    const p2 = await e.claimOne('q', { caps: CHILD_CAPS });
    expect(await waitTasks(e, p2, 3, 'race', kids, 'first')).toEqual({ status: 'exists', outcome: stored, deadline_at: null });
    expect(await childWaitAt(e, root, 3)).toEqual(winner);
  });

  test('a parent waiting for a child on its own queue completes with a single worker slot', async ({ db }) => {
    const e = await Engine.open(db);
    let leasesWhileWaiting = -1;
    const workflows: Record<string, Workflow> = {
      parent: async (ctx) => {
        const child = await ctx.spawn('spawn-child', 'child', {});
        const outcome = await ctx.waitTasks('wait-child', [child], 'all', 30_000);
        return outcome;
      },
      child: async (ctx) => {
        leasesWhileWaiting = (await db.query('select * from ripresa.leases')).length;
        return `child-done:${ctx.lease.task_id}`;
      },
    };
    const root = await e.enqueue('q', 'parent', {});
    // drain runs one claimed task at a time: one slot. The parent's wait gives it up.
    expect(await drain(e, workflows, 'q', 1)).toEqual(['waiting', 'complete:ok', 'complete:ok']);
    expect(leasesWhileWaiting).toBe(1);
    const t = await e.task(root);
    expect(t.state).toBe('succeeded');
    const value = (t.result as { outcome: string; value: ChildResult[] }).value;
    expect(value).toEqual([{ task_id: value[0]?.task_id, state: 'succeeded', result: `child-done:${value[0]?.task_id}`, error: null }]);
  });

  for (const keep of [false, true]) {
    test(`a child-wait timeout replays its branch after a retry, and ${keep ? 'keeps the child when asked' : 'cancels the abandoned child'}`, async ({ db, fx }) => {
      const e = await Engine.open(db);
      const workflows: Record<string, Workflow> = {
        parent: async (ctx) => {
          const child = await ctx.spawn('spawn-child', 'child', {});
          const outcome: Outcome = await ctx.waitTasks('wait-child', [child], 'all', 1_000, keep ? { cancel_on_timeout: false } : {});
          const branch = outcome.outcome === 'timeout' ? 'timeout' : 'result';
          await ctx.step(`after-${branch}`, async () => {
            await fx.record(`after-${branch}:${ctx.lease.task_id}`);
            return branch;
          });
          if (ctx.lease.failures === 0) throw new Error('fail after deciding, to force a retry');
          return { child, branch };
        },
        // A child that waits for a message nobody sends.
        child: async (ctx) => (await ctx.receive('never', 'never')).outcome,
      };
      const root = await e.enqueue('q', 'parent', {}, { retry: { kind: 'fixed', delay_ms: 0 } });
      expect(await drain(e, workflows)).toEqual(['waiting', 'waiting']);
      await e.advance(1_000);
      const tick = await e.tick(60_000);
      expect(tick.report.waits).toMatchObject({ resolved: 1 });
      const child = (await checkpointAt(e, root, 0))?.value as { task_id: string };
      const kid = await e.task(child.task_id);
      if (keep) {
        expect(kid.state).toBe('waiting');
      } else {
        expect(tick.report.cascade).toMatchObject({ cancelled: 1 });
        expect(kid).toMatchObject({ state: 'cancelled', error: { type: 'cancelled', reason: 'abandoned' } });
        expect((await checkpointAt(e, child.task_id, 0))?.value).toEqual({ outcome: 'cancelled' });
      }
      expect(await drain(e, workflows)).toEqual(['fail:retry_scheduled', 'complete:ok']);
      expect((await e.task(root)).result).toEqual({ child: child.task_id, branch: 'timeout' });
      await fx.expectExactlyOnce(`after-timeout:${root}`);
      await fx.expectNever(`after-result:${root}`);
      // The parent finished: ownership cancels a child it kept.
      await e.tick(60_000);
      expect((await e.task(child.task_id)).state).toBe('cancelled');
    });
  }

  test('continue_as_new starts a fresh history for the same workflow, keeping its mailbox', async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'parent', { run: 1 }, { idempotency_key: 'entity-1', retry: { kind: 'fixed', delay_ms: 0 } });
    const p = await e.claimOne('q', { caps: CHILD_CAPS });
    const kid = (await spawn(e, p, 0, 'spawn', 'child', {})).child_id as string;
    expect((await e.putCheckpoint(p, 1, 'step', 's', { ok: 1 })).status).toBe('stored');
    await send(e, id, 'inbox', { m: 1 });
    await e.fail(p);
    const p2 = await e.claimOne('q', { caps: [{ task: 'parent', version: 1 }] });
    expect(await continueAsNew(e, p2, { run: 2 }, { handler_version: 2 })).toEqual({ status: 'continued', run_at: e.now });
    expect(await e.task(id)).toMatchObject({ state: 'ready', failures: 0, epoch: '2', result: null, error: null });
    expect(await e.checkpoints(id)).toEqual([]);
    expect(await mailbox(e, id)).toEqual([{ m: 1 }]);
    expect(await e.attempts(id)).toEqual([
      expect.objectContaining({ epoch: '1', outcome: 'failed' }),
      expect.objectContaining({ epoch: '2', outcome: 'succeeded' }),
    ]);
    // The old run's child is cancelled; the key still reaches the workflow.
    await e.tick(60_000);
    expect((await e.task(kid)).state).toBe('cancelled');
    expect((await send(e, { queue: 'q', idempotency_key: 'entity-1' }, 'inbox', { m: 2 })).task_id).toBe(id);
    const p3 = await e.claimOne('q', { caps: [{ task: 'parent', version: 2 }] });
    expect(p3).toMatchObject({ task_id: id, epoch: '3', payload: { run: 2 }, handler_version: 2 });
    expect(await continueAsNew(e, p2, {})).toEqual({ status: 'lease_lost', run_at: null });
  });
});
