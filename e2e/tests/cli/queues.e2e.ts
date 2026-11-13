// CLI slice 5, item 5: `queues pause`, `queues resume` and `queues set`, an administrator's changes
// to a queue through put_queue, each audited with --on-behalf-of (the transaction's
// ripresa.on_behalf_of) and shown as what changed. An unknown queue is refused with exit 6
// (put_queue would create it), an unknown setting, a bad value or one out of the engine's range with
// exit 2, each changing nothing. At 7a19862 none of the three commands exists.

import { userInfo } from 'node:os';

import { expect, test } from '../../fixtures/index.ts';
import { cli, json, withLoginRoles } from './helpers.ts';

type Change = Record<string, { from: unknown; to: unknown }>;
type Audit = { actor: string; on_behalf_of: string | null; details: { queue: string; changes: Change } };

test('CLI slice 5, item 5: queues pause, resume and set change a queue through put_queue as an administrator, show what changed and are audited with --on-behalf-of; an unknown queue exits 6 and creates nothing, an unknown setting or a bad value exits 2 and changes nothing', async ({ db, procs }) => {
  await db.query(`select * from ripresa_v1.put_queue('q', '{"max_running": 1}')`);
  const audit = async () => db.query<Audit>("select actor, on_behalf_of, details from ripresa.audit where action = 'put_queue' order by at, id");
  const settings = async () => (await db.query<{ s: Record<string, unknown> }>("select to_jsonb(q) - 'updated_at' as s from ripresa.queues as q where name = 'q'"))[0]?.s;
  const startAudit = (await audit()).length;
  await withLoginRoles(db, { admin: ['administrator'], watcher: ['observer'] }, async (urls, roles) => {
    const as = (args: string[], env: Record<string, string> = {}, who = urls.admin as string) => cli(procs, null, args, { url: who, env });
    const message = (r: { stderr: string }) => (JSON.parse(r.stderr) as { error: { message: string } }).error.message;

    const paused = await as(['queues', 'pause', 'q', '--on-behalf-of', 'alice']);
    expect({ code: paused.code, stdout: paused.stdout.trim() }).toEqual({ code: 0, stdout: 'queue q: paused: nothing in it is claimed until `ripresa queues resume q`\n  paused: false -> true' });
    // Nothing to change: said so, and nothing audited.
    expect((await as(['queues', 'pause', 'q'])).stdout.trim()).toBe('queue q: already paused, nothing changed');

    const set = await as(['queues', 'set', 'q', 'max_running=3', 'keep_slots=true', 'max_outstanding=50', 'retention_ms=86400000', '--json'], { RIPRESA_ON_BEHALF_OF: 'bob' });
    expect(set.code).toBe(0);
    expect(json(set)).toEqual({
      queue: 'q',
      changes: { retention_ms: { from: 604800000, to: 86400000 }, max_running: { from: 1, to: 3 }, keep_slots: { from: false, to: true }, max_outstanding: { from: null, to: 50 } },
      settings: expect.objectContaining({ paused: true, retention_ms: 86400000, max_running: 3, keep_slots: true, max_outstanding: 50, max_running_per_key: null }),
    });
    // A limit removed, a per-key one set, at READ COMMITTED whatever the session's default (put_queue
    // refuses a per-key change at SERIALIZABLE).
    const removed = await as(['queues', 'set', 'q', 'max_outstanding=none', 'max_running_per_key=2'], { PGOPTIONS: '-c default_transaction_isolation=serializable' });
    expect({ code: removed.code, stdout: removed.stdout.trim() }).toEqual({ code: 0, stdout: 'queue q: changed\n  max_running_per_key: none -> 2\n  max_outstanding: 50 -> none' });
    // E06's per-task bounds, set through put_queue's options.
    const bounds = await as(['queues', 'set', 'q', 'max_task_messages=500', 'max_task_children=20']);
    expect({ code: bounds.code, stdout: bounds.stdout.trim() }).toEqual({ code: 0, stdout: 'queue q: changed\n  max_task_messages: 10,000 -> 500\n  max_task_children: 10,000 -> 20' });
    // E22's bound on a log's entries, the same way (S5).
    const logs = await as(['queues', 'set', 'q', 'max_log_entries=2500', '--json']);
    expect({ code: logs.code, out: json(logs) }).toEqual({ code: 0, out: {
      queue: 'q', changes: { max_log_entries: { from: 100000, to: 2500 } }, settings: expect.objectContaining({ max_task_children: 20, max_log_entries: 2500 }),
    } });
    const resumed = await as(['queues', 'resume', 'q']);
    expect(resumed.stdout.trim()).toBe('queue q: resumed: its tasks are claimed again\n  paused: true -> false');
    expect((await as(['queues', 'resume', 'q'])).stdout.trim()).toBe('queue q: not paused, nothing changed');

    // Each change audited as put_queue's: the CLI's login, who asked, and the settings it changed.
    const me = userInfo().username;
    expect((await audit()).slice(startAudit)).toEqual([
      { actor: roles.admin, on_behalf_of: 'alice', details: { queue: 'q', changes: { paused: { from: false, to: true } } } },
      { actor: roles.admin, on_behalf_of: 'bob', details: { queue: 'q', changes: { retention_ms: { from: 604800000, to: 86400000 }, max_running: { from: 1, to: 3 }, keep_slots: { from: false, to: true }, max_outstanding: { from: null, to: 50 } } } },
      { actor: roles.admin, on_behalf_of: me, details: { queue: 'q', changes: { max_running_per_key: { from: null, to: 2 }, max_outstanding: { from: 50, to: null } } } },
      { actor: roles.admin, on_behalf_of: me, details: { queue: 'q', changes: { max_task_messages: { from: 10000, to: 500 }, max_task_children: { from: 10000, to: 20 } } } },
      { actor: roles.admin, on_behalf_of: me, details: { queue: 'q', changes: { max_log_entries: { from: 100000, to: 2500 } } } },
      { actor: roles.admin, on_behalf_of: me, details: { queue: 'q', changes: { paused: { from: true, to: false } } } },
    ]);

    // Refused, each changing nothing: an unknown queue (exit 6, none created), then usage (exit 2).
    const kept = await settings();
    const audited = (await audit()).length;
    const nosuch = await as(['queues', 'pause', 'nosuch', '--json']);
    expect({ code: nosuch.code, message: message(nosuch) }).toEqual({ code: 6, message: 'no queue "nosuch"' });
    expect((await as(['queues', 'set', 'nosuch', 'max_running=1'])).code).toBe(6);
    expect(await db.query("select name from ripresa.queues where name = 'nosuch'")).toEqual([]);
    const refusals: Array<[string[], string]> = [
      [['bogus=1'], 'unknown setting "bogus": `queues set` changes max_running, max_running_per_key, keep_slots, keep_slots_per_key, max_outstanding, retention_ms, max_task_messages, max_task_children, max_log_entries'],
      [['paused=true'], 'unknown setting "paused": `ripresa queues pause` and `queues resume` pause and resume a queue'],
      [['default_lease_ms=5000'], 'unknown setting "default_lease_ms"'],
      [['max_running=lots'], 'max_running takes a whole number, or none to remove the limit, not "lots"'],
      [['retention_ms=none'], 'retention_ms takes a whole number of milliseconds, not "none"'],
      [['keep_slots=yes'], 'keep_slots takes true or false, not "yes"'],
      [['max_task_children=none'], 'max_task_children takes a whole number, not "none"'],
      [['max_task_messages=0'], 'max_task_messages'],
      [['max_log_entries=none'], 'max_log_entries takes a whole number, not "none"'],
      [['max_log_entries=10000001'], 'max_log_entries'],
      [['max_running=2', 'max_running=4'], 'max_running given twice'],
      [['max_running'], '"max_running" isn\'t <setting>=<value>'],
      [['=4'], '"=4" isn\'t <setting>=<value>'],
      [['max_running=0'], 'max_running'],
      [['max_running_per_key=1001'], 'max_running_per_key'],
      [[], '`ripresa queues set` needs <setting>=<value>'],
    ];
    for (const [words, said] of refusals) {
      const r = await as(['queues', 'set', 'q', ...words, '--json']);
      expect({ words, code: r.code, message: message(r) }).toEqual({ words, code: 2, message: expect.stringContaining(said) });
    }
    expect((await as(['queues', 'pause', 'q', '--on-behalf-of', '', '--json'])).code).toBe(2);
    expect((await as(['queues', 'pause', 'bad name', '--json'])).code).toBe(2);
    // An observer may read the queue but not change it: exit 5, rolled back.
    expect((await as(['queues', 'pause', 'q'], {}, urls.watcher)).code).toBe(5);
    expect(await settings()).toEqual(kept);
    expect((await audit()).length).toBe(audited);
  });
});
