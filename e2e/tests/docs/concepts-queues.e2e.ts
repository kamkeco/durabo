// Concepts, "Queues and flow control" (site/docs/concepts/queues.md): its Python sample runs as the
// page has it (concepts.ts says how), and its SQL runs as written on the test database.

import { rmSync } from 'node:fs';

import { expect, test } from '../../fixtures/index.ts';
import { lines, runBeside, script } from './concepts.ts';
import { docPage } from './support.ts';
import { Engine } from "../engine/helpers.ts";
import { enqueueKeyed, i7Violations, keyUse, lease } from "../flow/helpers.ts";

test.describe('docs: concepts, queues and flow control', () => {
  test('a repeated idempotency key returns the same task, which sends one welcome', { timeout: 180_000 }, async ({ db, procs }) => {
    const at = script(docPage('concepts/queues.md').sample('welcome'), db.url);
    try {
      const { worker, printed } = await runBeside(procs, at);
      expect(printed.slice(-2)).toEqual(['same task: True, created: True, False', 'ada@example.com']);
      expect(lines(worker, 'welcome sent to ')).toEqual([expect.stringMatching(/^welcome sent to ada@example\.com, key \S+:\d+:send$/)]);
      expect((await db.one<{ n: number }>("select count(*)::int as n from ripresa_test.tasks where task = 'welcome'")).n).toBe(1);
      await worker.kill();
    } finally {
      rmSync(at.dir, { recursive: true, force: true });
    }
  });

  test("the page's put_queue sets the queue's limits, and returns them", async ({ db }) => {
    const sql = docPage('concepts/queues.md').sample('limits').code;
    const rows = await db.query<Record<string, unknown>>(sql);
    expect(rows.map((r) => ({ name: r.name, max_running: Number(r.max_running), max_running_per_key: Number(r.max_running_per_key), max_outstanding: Number(r.max_outstanding) }))).toEqual([
      { name: 'emails', max_running: 5, max_running_per_key: 1, max_outstanding: 10_000 },
    ]);
    // In force for every worker: flow_status reports the queue's own limit and its admission limit.
    const status = await db.query<{ kind: string }>("select kind from ripresa_v1.flow_status('emails')");
    expect(status.map((s) => s.kind)).toEqual(expect.arrayContaining(['admission', 'queue']));
  });

  // Review B3 (slice 4): the page promised an immediate bound on running tasks. A limit governs the
  // slots granted from the change on: the page's put_queue, lowering a key's limit from 3 to 1 under
  // three running tasks, stops none of them and grants nothing until their debt has drained.
  test("the page's lowered limit preempts no running task, and grants no slot until the tasks above it finish", async ({ db }) => {
    const page = docPage('concepts/queues.md');
    expect(page.markdown, 'the page links the lowered-limit regression').toContain(
      "[a lowered limit takes slots back as tasks finish, and a raised one's held tasks are admitted by the next tick](../../../e2e/tests/flow/limits.e2e.ts)",
    );
    const e = await Engine.open(db);
    await e.putQueue('emails', { max_running_per_key: 3 });
    await enqueueKeyed(e, 5, 'k', 'emails');
    const running = await e.claim('emails', { limit: 10 });
    expect(running).toHaveLength(3);
    await e.query('begin isolation level read committed');
    await e.query(page.sample('limits').code);
    await e.query('commit');
    expect(await keyUse(e, 'k', 'emails')).toEqual({ inUse: 3, held: 2, owed: 2, max: 1 });
    // The queue's own limit, new here, doesn't count the three tasks already running (I7's `running`
    // check excepts a limit set after the claims, as the page says).
    expect(await keyUse(e, null, 'emails')).toEqual({ inUse: 0, held: 0, owed: 0, max: 5 });
    const { running: notCounted, ...violations } = await i7Violations(e.client);
    expect(notCounted).toHaveLength(3);
    expect(violations).toEqual({});
    expect(await e.claim('emails', { limit: 10 })).toHaveLength(0);
    // Two finishes pay the debt and admit nothing; the third frees the one slot.
    await e.complete(lease(running[0] as never));
    await e.complete(lease(running[1] as never));
    expect(await keyUse(e, 'k', 'emails')).toEqual({ inUse: 1, held: 2, owed: 0, max: 1 });
    expect(await e.claim('emails', { limit: 10 })).toHaveLength(0);
    await e.complete(lease(running[2] as never));
    expect(await e.claim('emails', { limit: 10 })).toHaveLength(1);
    expect(await i7Violations(e.client)).toEqual({});
  });
});
