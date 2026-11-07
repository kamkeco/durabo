// Concepts, "Queues and flow control" (site/docs/concepts/queues.md): its Python sample runs as the
// page has it (concepts.ts says how), and its SQL runs as written on the test database.

import { rmSync } from 'node:fs';

import { expect, test } from '../../fixtures/index.ts';
import { lines, runBeside, script } from './concepts.ts';
import { docPage } from './support.ts';

test.describe('docs: concepts, queues and flow control', () => {
  test('a repeated idempotency key returns the same task, which sends one welcome', { timeout: 180_000 }, async ({ db, procs }) => {
    const at = script(docPage('concepts/queues.md').sample('welcome'), db.url);
    try {
      const { worker, printed } = await runBeside(procs, at);
      expect(printed.slice(-2)).toEqual(['same task: True, created: True, False', 'ada@example.com']);
      expect(lines(worker, 'welcome sent to ')).toEqual([expect.stringMatching(/^welcome sent to ada@example\.com, key \S+:\d+:send$/)]);
      expect((await db.one<{ n: number }>("select count(*)::int as n from ripresa.tasks where task = 'welcome'")).n).toBe(1);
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
});
