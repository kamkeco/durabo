// A durable call that resolves at once (a receive with a timeout of 0 on an empty topic, a send to
// a task that's already final, a wait on a finished child) writes its checkpoint without changing
// the task's row. Repeated from a snapshot older than its commit, it gets the recorded outcome
// under READ COMMITTED and 40001 under REPEATABLE READ and SERIALIZABLE, which the caller retries
// into the recorded outcome, never a unique violation. spawn, which writes the parent's row, is
// the control. Isolation tests of suspended waits: isolation.e2e.ts.

import { expect, test } from '../../fixtures/index.ts';
import { Engine } from '../engine/helpers.ts';
import { LEVELS, RECEIVE_SQL, sessionAt, settle, spawn } from './helpers.ts';

const CAPS = [
  { task: 'parent', version: 1 },
  { task: 'child', version: 1 },
];
const SEND_SQL = 'select * from ripresa_v1.send($1, $2, $3, $4, $5, $6::jsonb, $7, $8::jsonb)';
const WAIT_SQL = 'select * from ripresa_v1.wait_tasks($1, $2, $3, $4, $5, $6::uuid[], $7, $8, $9)';
const SPAWN_SQL = 'select * from ripresa_v1.spawn($1, $2, $3, $4, $5, $6, $7, $8)';

for (const kind of ['receive', 'send', 'wait', 'spawn'] as const) {
  for (const level of LEVELS) {
    test(`${level}: an immediate ${kind} repeated from a snapshot older than its commit gets its recorded outcome${kind === 'spawn' ? ' (control)' : ''}`, async ({
      db,
      sessions,
    }) => {
      const e = await Engine.open(db);
      await e.enqueue('q', 'parent', {});
      const p = await e.claimOne('q', { caps: CAPS, leaseMs: 60_000 });
      const child = (await spawn(e, p, 0, 'spawn', 'child', {}, { queue: 'kids' })).child_id as string;
      expect(await e.complete(await e.claimOne('kids', { caps: CAPS }), 'done')).toBe('ok');
      const lease = [p.task_id, p.epoch, p.lease_token];
      const [sql, params] = {
        receive: [RECEIVE_SQL, [...lease, 1, 'r', 't', 0]],
        send: [SEND_SQL, [...lease, 1, 's', JSON.stringify({ task_id: child }), 't', 'null']],
        wait: [WAIT_SQL, [...lease, 1, 'w', [child], 'all', null, '{}']],
        spawn: [SPAWN_SQL, [...lease, 1, 'again', 'child', '{}', JSON.stringify({ queue: 'kids' })]],
      }[kind] as [string, unknown[]];

      // A's transaction takes its snapshot; B makes the call and commits; A makes it again.
      const a = await sessionAt(sessions, 'a', level);
      await a.begin();
      await a.query('select 1');
      const b = await sessionAt(sessions, 'b', 'read committed');
      const [first] = await b.query<Record<string, unknown>>(sql, params);
      expect(first!.status).toBe(kind === 'spawn' ? 'stored' : kind === 'send' ? 'stored' : 'resolved');
      const [again] = await settle<Record<string, unknown>>(level, a, a.query(sql, params), sql, params);
      expect(again).toEqual({ ...first, status: 'exists', ...(kind === 'spawn' ? { created: true } : {}) });
    });
  }
}
