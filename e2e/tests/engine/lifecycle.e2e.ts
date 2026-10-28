import { expect, test } from '../../fixtures/index.ts';
import { Engine, WORKER_A, sqlError } from './helpers.ts';

test.describe('task lifecycle', () => {
  test('enqueue, claim and complete', async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', { n: 1 }, { headers: { traceparent: '00-abc-01' } });
    expect((await e.task(id)).state).toBe('ready');

    const c = await e.claimOne();
    expect(c).toMatchObject({
      task_id: id,
      epoch: '1',
      queue: 'q',
      task: 'job',
      handler_version: 1,
      payload: { n: 1 },
      headers: { traceparent: '00-abc-01' },
      failures: 0,
      max_attempts: 5,
      parent_id: null,
      root_id: id,
      deadline_at: null,
    });
    expect(c.lease_expires_at.getTime()).toBe(e.now.getTime() + 10_000);
    expect((await e.task(id)).state).toBe('running');
    expect(await e.claim()).toHaveLength(0);

    expect(await e.complete(c, { ok: true })).toBe('ok');
    const done = await e.task(id);
    expect(done).toMatchObject({ state: 'succeeded', result: { ok: true }, epoch: '1', failures: 0 });
    expect(done.finished_at?.getTime()).toBe(e.now.getTime());
    expect(await e.attempts(id)).toEqual([{ epoch: '1', outcome: 'succeeded', worker_id: WORKER_A }]);
    // Completing again with another result is a lost lease, not a second result.
    expect(await e.complete(c, 'again')).toBe('lease_lost');
    expect((await e.task(id)).result).toEqual({ ok: true });
  });

  test('a delayed task becomes claimable only after tick promotes it', async ({ db }) => {
    const e = await Engine.open(db);
    const delayed = await e.enqueue('q', 'job', {}, { delay_ms: 5000 });
    const at = await e.enqueue('q', 'job', {}, { run_at: new Date(e.now.getTime() + 8000).toISOString() });
    expect((await e.task(delayed)).state).toBe('scheduled');
    expect((await e.task(at)).run_at.getTime()).toBe(e.now.getTime() + 8000);

    expect((await e.tick()).next_due_at?.getTime()).toBe(e.now.getTime() + 5000);
    await e.advance(5000);
    // Due, but only tick makes it ready: the claim never looks at scheduled tasks.
    expect(await e.claim()).toHaveLength(0);
    const tick = await e.tick();
    expect(tick.report.promote).toMatchObject({ promoted: 1 });
    expect(tick.next_due_at?.getTime()).toBe(e.now.getTime() + 3000);
    expect((await e.claimOne()).task_id).toBe(delayed);

    await e.advance(3000);
    await e.tick();
    expect((await e.claimOne()).task_id).toBe(at);
    expect((await e.tick()).next_due_at?.getTime()).toBe(e.now.getTime() + 10_000 - 3000);
  });

  test('claims go by priority, then run_at, then id', async ({ db }) => {
    const e = await Engine.open(db);
    const low = await e.enqueue('q', 'job', 'low', { priority: -5 });
    const mid = await e.enqueue('q', 'job', 'mid', { priority: 5 });
    const high = await e.enqueue('q', 'job', 'high', { priority: 32767 });
    const olderMid = await e.enqueue('q', 'job', 'older-mid', {
      priority: 5,
      run_at: new Date(e.now.getTime() - 60_000).toISOString(),
    });
    const plain = await e.enqueue('q', 'job', 'plain');
    const claimed = await e.claim('q', { limit: 10 });
    expect(claimed.map((c) => c.task_id)).toEqual([high, olderMid, mid, plain, low]);
  });

  test('a claim takes at most its limit, and skips rows another claim holds', async ({ db }) => {
    const e = await Engine.open(db);
    const other = await Engine.open(db);
    for (let i = 0; i < 5; i++) await e.enqueue('q', 'job', i);
    await other.query('begin');
    const first = await other.claim('q', { limit: 2 });
    expect(first).toHaveLength(2);
    // The first claim hasn't committed: its rows are skipped, not waited for.
    const second = await e.claim('q', { limit: 10 });
    expect(second).toHaveLength(3);
    await other.query('commit');
    expect(new Set([...first, ...second].map((c) => c.task_id)).size).toBe(5);
  });

  test('capabilities filter claims: a version no worker runs stays ready', async ({ db }) => {
    const e = await Engine.open(db);
    const v1 = await e.enqueue('q', 'job', {}, { handler_version: 1 });
    const v2 = await e.enqueue('q', 'job', {}, { handler_version: 2 });
    const other = await e.enqueue('q', 'other', {});

    const claimed = await e.claim('q', { caps: [{ task: 'job', version: 1 }] });
    expect(claimed.map((c) => c.task_id)).toEqual([v1]);
    expect(await e.claim('q', { caps: [{ task: 'job', version: 1 }] })).toHaveLength(0);
    expect(await e.claim('q', { caps: [] })).toHaveLength(0);
    expect((await e.task(v2)).state).toBe('ready');
    expect((await e.task(other)).state).toBe('ready');

    const both = await e.claim('q', {
      caps: [
        { task: 'job', version: 2 },
        { task: 'other', version: 1 },
      ],
    });
    expect(both.map((c) => c.task_id).sort()).toEqual([v2, other].sort());
    expect(both.find((c) => c.task_id === v2)?.handler_version).toBe(2);
  });

  test('a paused queue hands out nothing until it is resumed', async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {});
    expect(await e.putQueue('q', { paused: true })).toMatchObject({ name: 'q', paused: true });
    expect(await e.claim()).toHaveLength(0);
    // Enqueueing into a paused queue still works.
    await e.enqueue('q', 'job', {});
    expect(await e.putQueue('q', { paused: false })).toMatchObject({ paused: false });
    expect((await e.claim()).map((c) => c.task_id)).toContain(id);
  });

  test('put_queue applies settings, and new tasks snapshot the defaults', async ({ db }) => {
    const e = await Engine.open(db);
    const settings = await e.putQueue('q', {
      retention_ms: 1000,
      default_max_attempts: 7,
      default_retry: { kind: 'fixed', delay_ms: 250 },
      default_lease_ms: 2000,
    });
    expect(settings).toMatchObject({
      name: 'q',
      paused: false,
      retention_ms: '1000',
      default_max_attempts: 7,
      default_retry: { kind: 'fixed', delay_ms: 250 },
      default_lease_ms: 2000,
    });
    // Options that aren't given keep their value.
    expect(await e.putQueue('q', { paused: true })).toMatchObject({ default_max_attempts: 7, paused: true });
    await e.putQueue('q', { paused: false });

    const id = await e.enqueue('q', 'job', {});
    // A later change doesn't touch the task's snapshot.
    await e.putQueue('q', { default_max_attempts: 2, default_retry: { kind: 'none' } });
    const claimed = await e.query<{ max_attempts: number; lease_expires_at: Date }>(
      "select * from ripresa_v1.claim($1, 'q', '[{\"task\": \"job\", \"version\": 1}]', 1, null)",
      [WORKER_A],
    );
    expect(claimed[0]?.max_attempts).toBe(7);
    // A NULL lease uses the queue's default_lease_ms.
    expect(claimed[0]?.lease_expires_at.getTime()).toBe(e.now.getTime() + 2000);
    const failed = await e.fail({ task_id: id, epoch: 1, lease_token: (claimed[0] as unknown as { lease_token: string }).lease_token });
    expect(failed.status).toBe('retry_scheduled');
    expect(failed.retry_at?.getTime()).toBe(e.now.getTime() + 250);
  });

  test('enqueue_many is all or nothing, in request order', async ({ db }) => {
    const e = await Engine.open(db);
    const rows = await e.query<{ idx: number; task_id: string; created: boolean }>(
      'select * from ripresa_v1.enqueue_many($1)',
      [
        JSON.stringify([
          { queue: 'a', task: 'job', payload: 1 },
          { queue: 'b', task: 'job', payload: 2, options: { priority: 3, idempotency_key: 'k' } },
          { queue: 'b', task: 'job', payload: 3, options: { idempotency_key: 'k' } },
        ]),
      ],
    );
    expect(rows.map((r) => [r.idx, r.created])).toEqual([
      [0, true],
      [1, true],
      [2, false],
    ]);
    expect(rows[2]?.task_id).toBe(rows[1]?.task_id);

    const err = await sqlError(
      e.query('select * from ripresa_v1.enqueue_many($1)', [
        JSON.stringify([
          { queue: 'a', task: 'job', payload: 4 },
          { queue: 'a', task: 'job', payload: 5, options: { priority: 99999 } },
        ]),
      ]),
    );
    expect(err?.code).toBe('22023');
    expect(err?.message).toContain('items[1].options.priority');
    const { count } = await e.one<{ count: string }>('select count(*) from ripresa.tasks');
    expect(count).toBe('2');
  });

  test('enqueue_many rejects an invalid item before it locks or writes anything, even behind a held key', async ({ db }) => {
    const e = await Engine.open(db);
    const holder = await Engine.open(db);
    const many = 'select * from ripresa_v1.enqueue_many($1)';
    const keyed = { queue: 'b', task: 'job', payload: 1, options: { idempotency_key: 'k' } };
    await e.query(many, [JSON.stringify([keyed])]);
    // Another producer's open transaction holds the key's reservation: it enqueued the same key.
    await holder.query('begin');
    expect(await holder.query(many, [JSON.stringify([keyed])])).toMatchObject([{ idx: 0, created: false }]);

    // Waiting for that lock would end in 55P03 here, not 22023.
    await e.query("set lock_timeout = '500ms'");
    const batch = [
      { queue: 'new-queue', task: 'job', payload: 0 },
      keyed,
      { queue: 'b', task: 'job', payload: 2, options: { priority: 32768 } },
    ];
    const err = await sqlError(e.query(many, [JSON.stringify(batch)]));
    expect({ code: err?.code, message: err?.message }).toEqual({
      code: '22023',
      message: expect.stringMatching(/^items\[2\]\.options\.priority: /),
    });
    await e.query('reset lock_timeout');
    await holder.query('rollback');

    // Nothing was written, not even the queue the first item would have created.
    const state = await e.one<{ queues: string[]; tasks: string }>(
      'select (select array_agg(name order by name) from ripresa.queues) as queues, (select count(*) from ripresa.tasks) as tasks',
    );
    expect(state).toEqual({ queues: ['b'], tasks: '1' });
  });
});
