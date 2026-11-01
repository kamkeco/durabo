// CLI slice 5, item 10: `tasks find --key <key> [--queue <queue>]`, through find_tasks_by_key's
// lookups of each queue's reservation (ripresa.idempotency_keys' primary key): the task an
// idempotency key names, in one queue or each queue that has it, for the roles that read task
// detail, the key never shown back. At 7a19862 there was no such command.

import { expect, test } from '../../fixtures/index.ts';
import { cli, enqueue, json, withLoginRoles } from './helpers.ts';

type Found = { queue: string; task_id: string; reserved_until: string | null; task: { task_id: string; state: string } | null };

test('CLI slice 5, item 10: tasks find --key finds the task an idempotency key names, in one queue or every queue, for observers and administrators, never showing the key back', async ({ db, procs }) => {
  const key = 'order-4711-customer-secret';
  const [a] = await enqueue(db, 'qa', 'job', 1, { idempotency_key: key }) as [string];
  const [b] = await enqueue(db, 'qb', 'job', 1, { idempotency_key: key }) as [string];
  await enqueue(db, 'qc', 'job', 1, { idempotency_key: 'another-key' });
  const message = (r: { stderr: string }) => (JSON.parse(r.stderr) as { error: { message: string } }).error.message;
  await withLoginRoles(db, { watcher: ['observer'], admin: ['administrator'], app: ['producer'] }, async (urls) => {
    for (const url of [urls.watcher as string, urls.admin as string]) {
      const all = await cli(procs, null, ['tasks', 'find', '--key', key, '--json'], { url });
      expect(all.code).toBe(0);
      expect(json<{ tasks: Found[]; probed: number; next: string | null }>(all)).toEqual({
        tasks: [
          { queue: 'qa', task_id: a, reserved_until: null, task: expect.objectContaining({ task_id: a, queue: 'qa', task: 'job', state: 'ready', version: 1 }) },
          { queue: 'qb', task_id: b, reserved_until: null, task: expect.objectContaining({ task_id: b, queue: 'qb', state: 'ready' }) },
        ],
        probed: 3, next: null,
      });
      const one = await cli(procs, null, ['tasks', 'find', '--key', key, '--queue', 'qb'], { url });
      expect(one.stdout).toMatch(new RegExp(`^${b} +qb +job@1 +ready +while the task exists$`, 'm'));
      expect(one.stdout).not.toContain(a);
      // Never the key: not in the output, JSON or text.
      for (const r of [all, one]) expect(`${r.stdout}${r.stderr}`).not.toContain(key);
    }
    // No task holds it: exit 6, the key not in the message.
    const watcher = urls.watcher as string;
    const none = await cli(procs, null, ['tasks', 'find', '--key', 'no-such-key', '--json'], { url: watcher });
    expect({ code: none.code, message: message(none) }).toEqual({ code: 6, message: 'no task holds that key in the 3 queue(s) probed' });
    const elsewhere = await cli(procs, null, ['tasks', 'find', '--key', key, '--queue', 'qc', '--json'], { url: watcher });
    expect({ code: elsewhere.code, message: message(elsewhere) }).toEqual({ code: 6, message: 'no task holds that key in queue qc' });
    expect(`${none.stderr}${elsewhere.stderr}`).not.toMatch(/no-such-key|order-4711/);
    // A producer reads tasks through task(), not task detail: exit 5.
    expect((await cli(procs, null, ['tasks', 'find', '--key', key], { url: urls.app as string })).code).toBe(5);
    // Usage, exit 2, never quoting the key.
    const long = 'k'.repeat(513);
    for (const args of [['tasks', 'find'], ['tasks', 'find', '--key', ''], ['tasks', 'find', '--key', long], ['tasks', 'find', '--key', key, '--queue', 'qa', '--after', 'cWE']]) {
      const r = await cli(procs, null, [...args, '--json'], { url: watcher });
      expect({ args: args.length, code: r.code, quoted: r.stderr.includes(long) || r.stderr.includes(key) }).toEqual({ args: args.length, code: 2, quoted: false });
    }
  });
  // A task retention deleted: its reservation lives on until it expires, shown as such.
  await db.query('delete from ripresa.tasks where id = $1', [a]);
  await db.query("update ripresa.idempotency_keys set expires_at = '2030-01-08T00:00:00Z' where task_id = $1", [a]);
  const gone = await cli(procs, db, ['tasks', 'find', '--key', key]);
  expect(gone.stdout).toMatch(new RegExp(`^${a} +qa +- +deleted by retention +2030-01-08 00:00:00Z$`, 'm'));
  expect(gone.stdout).toMatch(new RegExp(`^${b} +qb +job@1 +ready +while the task exists$`, 'm'));
});
