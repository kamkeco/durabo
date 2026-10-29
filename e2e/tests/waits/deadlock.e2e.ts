// A workflow's durable send to its own child, while that child finishes. The child's final
// transition locks the child, then the parent; a send that locked the sender first, then the
// child, deadlocked with it (40P01). The send now takes both rows in the same order: the child
// first.

import { expect, test } from '../../fixtures/index.ts';
import { type Claimed, Engine } from '../engine/helpers.ts';
import { sessionAt, spawn } from './helpers.ts';

const CAPS = [
  { task: 'parent', version: 1 },
  { task: 'child', version: 1 },
];
const SEND_SQL = 'select * from ripresa_v1.send($1, $2, $3, $4, $5, $6::jsonb, $7, $8::jsonb)';
const COMPLETE_SQL = 'select ripresa_v1.complete($1, $2, $3, $4) as s';

async function parentAndChild(e: Engine) {
  await e.enqueue('q', 'parent', {});
  const p = await e.claimOne('q', { caps: CAPS });
  const child = (await spawn(e, p, 0, 'spawn', 'child', {})).child_id as string;
  const c = await e.claimOne('q', { caps: CAPS });
  return { p, c, child };
}

const sendArgs = (p: Claimed, child: string) => [p.task_id, p.epoch, p.lease_token, 1, 'tell', JSON.stringify({ task_id: child }), 'news', '1'];
const completeArgs = (c: Claimed) => [c.task_id, c.epoch, c.lease_token, '"done"'];

test.describe('a durable send to a child that is finishing', () => {
  test('the send waits for the finishing child without holding the parent, so neither deadlocks', async ({ db, sessions }) => {
    const e = await Engine.open(db);
    const { p, c, child } = await parentAndChild(e);
    // The child's row is held, so the completion and then the send queue up behind it, in that
    // order: the completion will want the parent next.
    const holder = await sessions.holding('holder', 'select 1 from ripresa.tasks where id = $1 for update', [child]);
    const finisher = await sessionAt(sessions, 'finisher', 'read committed');
    const sender = await sessionAt(sessions, 'sender', 'read committed');
    const completing = finisher.start(COMPLETE_SQL, completeArgs(c));
    await finisher.expectBlocked({ by: holder });
    const sending = sender.start(SEND_SQL, sendArgs(p, child));
    await sender.expectBlocked();
    // The sender holds nothing the completion needs: it waits for the child's row first.
    expect(await db.query("select count(*)::int as n from pg_locks where pid = $1 and locktype = 'tuple' and granted", [sender.pid])).toEqual([{ n: 0 }]);
    await holder.commit();

    expect(await completing).toEqual([{ s: 'ok' }]);
    expect(await sending).toEqual([{ status: 'stored', value: { task_id: child, delivery: 'finished' } }]);
    expect((await e.task(child)).state).toBe('succeeded');
  });

  test('racing a send to a child against its completion forty times never deadlocks', async ({ db, sessions }) => {
    const e = await Engine.open(db);
    const finisher = await sessionAt(sessions, 'finisher', 'read committed');
    const sender = await sessionAt(sessions, 'sender', 'read committed');
    const deliveries = new Map<string, number>();
    for (let i = 0; i < 40; i++) {
      const { p, c, child } = await parentAndChild(e);
      const [done, sent] = await Promise.all([
        finisher.query<{ s: string }>(COMPLETE_SQL, completeArgs(c)),
        sender.query<{ status: string; value: { delivery: string } }>(SEND_SQL, sendArgs(p, child)),
      ]);
      expect(done).toEqual([{ s: 'ok' }]);
      expect(sent[0]?.status).toBe('stored');
      const delivery = sent[0]!.value.delivery;
      deliveries.set(delivery, (deliveries.get(delivery) ?? 0) + 1);
      // A message that arrived before the child finished is kept; one after is refused.
      const kept = await db.query('select 1 from ripresa.messages where task_id = $1', [child]);
      expect(kept.length).toBe(delivery === 'queued' ? 1 : 0);
      expect(['queued', 'finished']).toContain(delivery);
      expect(await e.complete(p, null)).toBe('ok');
    }
    console.log('deliveries:', Object.fromEntries(deliveries));
  });
});
