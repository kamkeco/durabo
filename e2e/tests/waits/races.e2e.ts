// Ports of research/pgtask/p4_waits.py (d) and (e): no lost wake-ups when sends race wait
// registrations. Workers and senders are separate sessions running at once; every waiter must end
// with exactly its own message.

import { expect, test } from '../../fixtures/index.ts';
import type { TestDb } from '../../fixtures/index.ts';
import { Engine } from '../engine/helpers.ts';
import { receive, send } from './helpers.ts';

const N = 1000;

/** A deterministic shuffle (LCG), so a failure replays with the same order. */
function shuffle<T>(xs: T[], seed = 7): T[] {
  const out = [...xs];
  let s = seed;
  for (let i = out.length - 1; i > 0; i--) {
    s = (s * 1103515245 + 12345) % 2147483648;
    const j = s % (i + 1);
    [out[i], out[j]] = [out[j] as T, out[i] as T];
  }
  return out;
}

const pause = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

async function enqueueMany(e: Engine, task: string, n: number): Promise<string[]> {
  const ids: string[] = [];
  for (let i = 0; i < n; i += 500) {
    const items = Array.from({ length: Math.min(500, n - i) }, (_, k) => ({ queue: 'q', task, payload: { i: i + k } }));
    const rows = await e.query<{ task_id: string }>('select task_id from ripresa_v1.enqueue_many($1) order by idx', [
      JSON.stringify(items),
    ]);
    ids.push(...rows.map((r) => r.task_id));
  }
  return ids;
}

/** Every task succeeded with its own message as its result, and no message is left over. */
async function expectEachGotItsOwn(db: TestDb, ids: string[]): Promise<void> {
  const rows = await db.query<{ state: string; n: number }>(
    'select state, count(*)::int as n from ripresa_test.tasks where id = any($1::uuid[]) group by state',
    [ids],
  );
  expect(rows).toEqual([{ state: 'succeeded', n: ids.length }]);
  const wrong = await db.query('select id, result from ripresa_test.tasks where id = any($1::uuid[]) and result is distinct from jsonb_build_object($2::text, id)', [
    ids,
    'v',
  ]);
  expect(wrong).toEqual([]);
  expect(await db.query('select task_id from ripresa_test.messages')).toEqual([]);
  expect(await db.query('select task_id from ripresa.waits')).toEqual([]);
}

test.describe('no lost wake-ups', () => {
  test('1,000 waiters, sends from 8 sessions, many before the wait registers: each gets its own message', { timeout: 300_000 }, async ({ db }) => {
    const e = await Engine.open(db);
    const ids = await enqueueMany(e, 'waiter', N);
    const order = shuffle(ids);
    // 300 sends certainly land before their wait registers, 100 certainly after, and the 600
    // between race the workers.
    const early = order.slice(0, 300);
    const middle = order.slice(300, 900);
    const late = order.slice(900);
    const sendStatus: Record<string, number> = {};
    const receiveStatus: Record<string, number> = {};
    const senders = await Promise.all(Array.from({ length: 8 }, () => Engine.open(db)));
    const sendAll = (list: string[], jitter: boolean) =>
      Promise.all(
        senders.map(async (s, k) => {
          for (const id of list.filter((_, i) => i % 8 === k)) {
            if (jitter && Math.random() < 0.5) await pause(1);
            const r = await send(s, id, 'go', { v: id });
            sendStatus[r.status] = (sendStatus[r.status] ?? 0) + 1;
          }
        }),
      );
    await sendAll(early, false);

    let done = 0;
    const deadline = Date.now() + 120_000;
    const workers = await Promise.all(Array.from({ length: 4 }, () => Engine.open(db)));
    const work = Promise.all(
      workers.map(async (w) => {
        while (done < N && Date.now() < deadline) {
          const claimed = await w.claim('q', { caps: [{ task: 'waiter', version: 1 }], limit: 20 });
          if (claimed.length === 0) await pause(5);
          for (const c of claimed) {
            const r = await receive(w, c, 0, 'wait', 'go');
            receiveStatus[r.status] = (receiveStatus[r.status] ?? 0) + 1;
            if (r.status === 'resolved' || r.status === 'exists') {
              expect(await w.complete(c, (r.outcome as { value: unknown }).value)).toBe('ok');
              done++;
            } else {
              expect(r.status).toBe('waiting');
            }
          }
        }
      }),
    );
    await sendAll(middle, true);
    await expect
      .poll(async () => (await db.one<{ n: number }>('select count(*)::int as n from ripresa.waits where task_id = any($1::uuid[])', [late])).n, {
        timeout: 60_000,
      })
      .toBe(late.length);
    await sendAll(late, true);
    await work;

    await expectEachGotItsOwn(db, ids);
    expect(sendStatus.queued).toBeGreaterThan(299);
    expect(sendStatus.delivered).toBeGreaterThan(99);
    expect((sendStatus.queued ?? 0) + (sendStatus.delivered ?? 0)).toBe(N);
    expect(receiveStatus.resolved).toBeGreaterThan(299);
    console.log(`sends ${JSON.stringify(sendStatus)}, receives ${JSON.stringify(receiveStatus)}`);
  });

  test('sends issued the moment the previous step commits reach their waiters, 1,000 times', { timeout: 300_000 }, async ({ db }) => {
    const e = await Engine.open(db);
    const ids = await enqueueMany(e, 'racer', N);
    // Ids whose 'request' step just committed, handed to the senders at once.
    const ready: string[] = [];
    const idle: Array<() => void> = [];
    const sendStatus: Record<string, number> = {};
    let done = 0;
    const deadline = Date.now() + 120_000;

    const senders = await Promise.all(Array.from({ length: 4 }, () => Engine.open(db)));
    const sending = Promise.all(
      senders.map(async (s) => {
        let sent = 0;
        while (Date.now() < deadline && sendStatus.total !== N) {
          const id = ready.shift();
          if (!id) {
            await new Promise<void>((resolve) => {
              idle.push(resolve);
              setTimeout(resolve, 20);
            });
            continue;
          }
          const r = await send(s, id, 'callback', { v: id });
          sendStatus[r.status] = (sendStatus[r.status] ?? 0) + 1;
          sendStatus.total = (sendStatus.total ?? 0) + 1;
          sent++;
        }
        return sent;
      }),
    );
    const workers = await Promise.all(Array.from({ length: 4 }, () => Engine.open(db)));
    await Promise.all(
      workers.map(async (w) => {
        while (done < N && Date.now() < deadline) {
          const claimed = await w.claim('q', { caps: [{ task: 'racer', version: 1 }], limit: 10 });
          if (claimed.length === 0) await pause(5);
          for (const c of claimed) {
            const step = await w.putCheckpoint(c, 0, 'step', 'request', { ok: 'sent' });
            if (step.status === 'stored') {
              ready.push(c.task_id);
              for (const resolve of idle.splice(0)) resolve();
            }
            const r = await receive(w, c, 1, 'callback', 'callback');
            if (r.status === 'resolved' || r.status === 'exists') {
              expect(await w.complete(c, (r.outcome as { value: unknown }).value)).toBe('ok');
              done++;
            } else {
              expect(r.status).toBe('waiting');
            }
          }
        }
      }),
    );
    await sending;
    await expectEachGotItsOwn(db, ids);
    expect((sendStatus.queued ?? 0) + (sendStatus.delivered ?? 0)).toBe(N);
    console.log(`sends ${JSON.stringify(sendStatus)}`);
  });
});
