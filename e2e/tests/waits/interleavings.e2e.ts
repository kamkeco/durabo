// The lock protocol under forced interleavings: every pair of wait registration, send, timeout
// resolution and cancel, in both orders. The first operation runs in an open transaction; the
// second starts while it holds its locks, and blocks on the task row (or, for tick, skips it), and
// the first commits. In every order the wait resolves exactly once and nothing is lost.

import { expect, test } from '../../fixtures/index.ts';
import type { Session } from '../../fixtures/index.ts';
import { Engine, T0, sqlError } from '../engine/helpers.ts';
import { RECEIVE_SQL, SEND_SQL, mailbox, receive, send, waitRow } from './helpers.ts';

const OPS = ['register', 'send', 'timeout', 'cancel'] as const;
type Op = (typeof OPS)[number];
const LATER = '2030-01-01T00:00:05.000Z';
const MSG = { msg: 1 };
const VALUE = { outcome: 'value', value: MSG };
const TIMEOUT = { outcome: 'timeout' };
const CANCELLED = { outcome: 'cancelled' };

// The final state, the outcome checkpointed for the wait, and what's left in the mailbox.
const EXPECTED: Record<string, { state: string; outcome: unknown; queued: unknown[] }> = {
  'register>send': { state: 'ready', outcome: VALUE, queued: [] },
  'send>register': { state: 'running', outcome: VALUE, queued: [] },
  'register>timeout': { state: 'ready', outcome: TIMEOUT, queued: [] },
  'timeout>register': { state: 'ready', outcome: TIMEOUT, queued: [] },
  'register>cancel': { state: 'cancelled', outcome: CANCELLED, queued: [] },
  'cancel>register': { state: 'cancelled', outcome: CANCELLED, queued: [] },
  'send>timeout': { state: 'ready', outcome: VALUE, queued: [] },
  'timeout>send': { state: 'ready', outcome: TIMEOUT, queued: [MSG] },
  'send>cancel': { state: 'cancelled', outcome: VALUE, queued: [] },
  'cancel>send': { state: 'cancelled', outcome: CANCELLED, queued: [] },
  'timeout>cancel': { state: 'cancelled', outcome: TIMEOUT, queued: [] },
  'cancel>timeout': { state: 'cancelled', outcome: CANCELLED, queued: [] },
};

// Does `second` wait for `first`'s row lock? tick skips locked rows instead of waiting, and a tick
// with nothing due holds no row lock.
function blocks(first: Op, second: Op): boolean {
  return second !== 'timeout' && !(first === 'timeout' && second === 'register');
}

test.describe('forced interleavings of the wait lock protocol', () => {
  for (const first of OPS) {
    for (const second of OPS) {
      if (first === second) continue;
      test(`${first}, then ${second} while the ${first} is uncommitted`, async ({ db, sessions, invariants }) => {
        const expected = EXPECTED[`${first}>${second}`];
        if (expected?.state === 'ready' && expected.outcome === TIMEOUT) {
          invariants.optOut("its tick runs 5 s ahead of the worker on the virtual clock, so the worker's reclaim starts before the run_at the timeout wrote", ['I4']);
        }
        const e = await Engine.open(db);
        const id = await e.enqueue('q', 'job', {});
        const lease = await e.claimOne();
        // Registration is one of the pair, or else already done: deadline T0 + 1 s.
        if (first !== 'register' && second !== 'register') {
          expect((await receive(e, lease, 0, 'w', 'topic', 1_000)).status).toBe('waiting');
        }
        const s: Record<Op, Session> = {
          register: await sessions.adopt(e.client, 'worker'),
          send: await sessions.open('sender'),
          timeout: await sessions.open('ticker'),
          cancel: await sessions.open('canceller'),
        };
        // Every session on the database clock: the worker's at T0, tick 5 s later.
        for (const op of ['send', 'cancel'] as const) {
          await s[op].query("select set_config('ripresa.fake_now', $1, false)", [T0]);
        }
        await s.timeout.query("select set_config('ripresa.fake_now', $1, false)", [LATER]);
        const sql: Record<Op, [string, unknown[]]> = {
          register: [RECEIVE_SQL, [id, lease.epoch, lease.lease_token, 0, 'w', 'topic', 1_000]],
          send: [SEND_SQL, [JSON.stringify({ task_id: id }), 'topic', JSON.stringify(MSG)]],
          timeout: ["select report -> 'waits' as waits from ripresa_v1.tick(null, 60000)", []],
          cancel: ['select ripresa_v1.cancel($1) as status', [id]],
        };

        await s[first].begin();
        const [firstRow] = await s[first].query(...sql[first]);
        const pending = s[second].start(...sql[second]);
        if (blocks(first, second)) await s[second].expectBlocked({ by: s[first], on: 'transactionid' });
        await s[first].commit();
        const [secondRow] = await pending;
        // Whatever a skipped tick left due is resolved by the next one.
        await s.timeout.query('select ripresa_v1.tick(null, 60000)');

        const want = EXPECTED[`${first}>${second}`]!;
        const t = await e.task(id);
        expect({ first: firstRow, second: secondRow, state: t.state }).toMatchObject({ state: want.state });
        expect(await e.query('select seq, kind, value from ripresa.checkpoints where task_id = $1', [id])).toEqual([
          { seq: 0, kind: 'receive', value: want.outcome },
        ]);
        expect(await waitRow(e, id)).toBeUndefined();
        expect(await mailbox(e, id)).toEqual(want.queued);
        // The message is in exactly one place: the checkpoint or the mailbox, unless the task was
        // already finished, which the sender was told.
        const sendRow = (first === 'send' ? firstRow : second === 'send' ? secondRow : undefined) as
          | { status: string }
          | undefined;
        if (sendRow) {
          const places = (want.outcome === VALUE ? 1 : 0) + want.queued.length;
          expect(places).toBe(sendRow.status === 'finished' ? 0 : 1);
        }
        // Once woken, the task replays the recorded outcome.
        if (t.state === 'ready') {
          const c = await e.claimOne();
          expect(await receive(e, c, 0, 'w', 'topic', 1_000)).toMatchObject({ status: 'exists', outcome: want.outcome });
        }
      });
    }
  }

  test('in REPEATABLE READ the later of a send and a registration fails with 40001 instead of losing the wake-up', async ({ db, sessions }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {});
    const c = await e.claimOne();

    // A producer whose snapshot predates the registration.
    const producer = await sessions.open('producer');
    await producer.begin('isolation level repeatable read');
    await producer.query('select 1');
    expect((await receive(e, c, 0, 'w', 'topic')).status).toBe('waiting');
    expect((await sqlError(producer.query(SEND_SQL, [JSON.stringify({ task_id: id }), 'topic', '1'])))?.code).toBe('40001');
    await producer.rollback();
    expect((await send(e, id, 'topic', 1)).status).toBe('delivered');

    // A worker whose snapshot predates a send.
    const c2 = await e.claimOne();
    expect((await receive(e, c2, 0, 'w', 'topic')).status).toBe('exists');
    await e.query('begin isolation level repeatable read');
    await e.query('select 1');
    expect((await send(db, id, 'topic', 2)).status).toBe('queued');
    expect((await sqlError(receive(e, c2, 1, 'w2', 'topic')))?.code).toBe('40001');
    await e.query('rollback');
    expect(await receive(e, c2, 1, 'w2', 'topic')).toMatchObject({ status: 'resolved', outcome: { outcome: 'value', value: 2 } });
  });
});
