// CLI slice 5, item 10: `tasks find --key <key> [--queue <queue>]`, through find_tasks_by_key's
// lookups of each queue's reservation (ripresa.idempotency_keys' primary key): the task an
// idempotency key names, in one queue or each queue that has it, the key never shown back. At
// 7a19862 there was no such command. CLI Astra review 3, B5: the lookup is the producer's alone
// (the owner keeps it); an observer-only or administrator-only login gets 42501, the same for a
// key a task holds and one none does, so it learns nothing. At e1099db both found the task.

import pg from 'pg';

import { expect, test } from '../../fixtures/index.ts';
import { cli, enqueue, json, withLoginRoles } from './helpers.ts';

/** find_tasks_by_key called directly as the login: 'ok', or the error's SQLSTATE and message. */
async function lookUp(url: string, key: string): Promise<string> {
  const client = new pg.Client({ connectionString: url });
  await client.connect();
  try {
    await client.query('select ripresa_v1.find_tasks_by_key($1, null, null)', [key]);
    return 'ok';
  } catch (err) {
    return `${(err as { code?: string }).code}: ${(err as Error).message}`;
  } finally {
    await client.end();
  }
}

type Found = { queue: string; task_id: string; reserved_until: string | null; task: { task_id: string; state: string } | null };

test('CLI slice 5, item 10, and CLI Astra review 3, B5: tasks find --key finds the task an idempotency key names, in one queue or every queue, for a producer alone, never showing the key back; an observer or administrator learns nothing, refused alike for a key a task holds and one none does', async ({ db, procs }) => {
  const key = 'order-4711-customer-secret';
  const [a] = await enqueue(db, 'qa', 'job', 1, { idempotency_key: key }) as [string];
  const [b] = await enqueue(db, 'qb', 'job', 1, { idempotency_key: key }) as [string];
  await enqueue(db, 'qc', 'job', 1, { idempotency_key: 'another-key' });
  const message = (r: { stderr: string }) => (JSON.parse(r.stderr) as { error: { message: string } }).error.message;
  await withLoginRoles(db, { watcher: ['observer'], admin: ['administrator'], app: ['producer'] }, async (urls, roles) => {
    // Observer-only and administrator-only logins: 42501, the same error for a key a task holds and
    // one none does, called directly or through the CLI, which says the producer role is needed (exit 5).
    for (const who of ['watcher', 'admin'] as const) {
      const url = urls[who] as string;
      const held = await lookUp(url, key);
      expect({ who, held }).toEqual({ who, held: expect.stringMatching(/^42501: permission denied for function find_tasks_by_key$/) });
      expect(await lookUp(url, 'no-such-key')).toBe(held);
      const runs = [];
      for (const k of [key, 'no-such-key']) runs.push(await cli(procs, null, ['tasks', 'find', '--key', k, '--json'], { url }));
      const [present, absent] = runs as [{ code: number | null; stdout: string; stderr: string }, { code: number | null; stdout: string; stderr: string }];
      expect({ who, code: present.code, stdout: present.stdout, message: message(present) }).toEqual({
        who, code: 5, stdout: '', message: expect.stringContaining(`tasks find needs a login with the producer role, which ${roles[who]} doesn't have`),
      });
      expect({ code: absent.code, stderr: absent.stderr }).toEqual({ code: present.code, stderr: present.stderr });
      expect(present.stderr).not.toContain(key);
    }
    // A producer-only login finds it.
    {
      const url = urls.app as string;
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
    const producer = urls.app as string;
    expect(await lookUp(producer, key)).toBe('ok');
    const none = await cli(procs, null, ['tasks', 'find', '--key', 'no-such-key', '--json'], { url: producer });
    expect({ code: none.code, message: message(none) }).toEqual({ code: 6, message: 'no task holds that key in the 3 queue(s) probed' });
    const elsewhere = await cli(procs, null, ['tasks', 'find', '--key', key, '--queue', 'qc', '--json'], { url: producer });
    expect({ code: elsewhere.code, message: message(elsewhere) }).toEqual({ code: 6, message: 'no task holds that key in queue qc' });
    expect(`${none.stderr}${elsewhere.stderr}`).not.toMatch(/no-such-key|order-4711/);
    // Usage, exit 2, never quoting the key.
    const long = 'k'.repeat(513);
    for (const args of [['tasks', 'find'], ['tasks', 'find', '--key', ''], ['tasks', 'find', '--key', long], ['tasks', 'find', '--key', key, '--queue', 'qa', '--after', 'cWE']]) {
      const r = await cli(procs, null, [...args, '--json'], { url: producer });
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
