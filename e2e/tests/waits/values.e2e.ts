// What the engine stores for waits and child workflows: values that fit the profile whatever the
// input, child waits recorded as immutable rows, provenance on every outcome, per-task bounds, and
// stored data that is decoded defensively on replay.

import { expect, test } from '../../fixtures/index.ts';
import { Engine, sqlError } from '../engine/helpers.ts';
import { checkpointAt, childWaitAt, deleteTask, receive, send, sendDurable, spawn, waitResults, waitTasks } from './helpers.ts';

const CAPS = [
  { task: 'parent', version: 1 },
  { task: 'child', version: 1 },
  { task: 'job', version: 1 },
];
const MIB = 1_048_576;

/** A JSON value nested `depth` containers deep. */
const nested = (depth: number): unknown => (depth === 0 ? 1 : [nested(depth - 1)]);

test.describe('stored values of waits and child workflows', () => {
  test('a message is accepted only if its outcome envelope fits the profile, so delivery never fails', async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {});
    // The envelope {"value": ..., "outcome": "value"} adds 31 bytes and one level.
    const largest = 'x'.repeat(MIB - 31 - 2);
    expect((await send(e, id, 't', largest)).status).toBe('queued');
    expect(await sqlError(send(e, id, 't', `${largest}x`))).toMatchObject({ code: '22023', message: expect.stringMatching(/^payload: /) });
    expect((await send(e, id, 't', nested(63))).status).toBe('queued');
    expect(await sqlError(send(e, id, 't', nested(64)))).toMatchObject({ code: '22023', message: expect.stringMatching(/^payload: /) });
    // Both accepted messages become checkpoints the profile accepts.
    const c = await e.claimOne('q', { caps: CAPS });
    for (const seq of [0, 1]) {
      expect((await receive(e, c, seq, `r${seq}`, 't')).status).toBe('resolved');
      const cp = await e.one<{ ok: boolean }>(
        "select ripresa.check_json('stored', value) is not null as ok from ripresa.checkpoints where task_id = $1 and seq = $2",
        [id, seq],
      );
      expect(cp.ok).toBe(true);
    }
  });

  test('a wait for all children records one immutable row per child, whatever their size', async ({ db }) => {
    const e = await Engine.open(db);
    const root = await e.enqueue('q', 'parent', {});
    const p = await e.claimOne('q', { caps: CAPS });
    const kids = [0, 1].map(async (i) => (await spawn(e, p, i, `s${i}`, 'child', {})).child_id as string);
    const [a, b] = [await kids[0]!, await kids[1]!] as [string, string];
    expect((await waitTasks(e, p, 2, 'all', [a, b])).status).toBe('waiting');
    // Two results of 600,000 bytes: 1.2 MB together, more than one value may hold.
    const big = 'y'.repeat(600_000);
    for (const c of await e.claim('q', { caps: CAPS, limit: 2 })) expect(await e.complete(c, big)).toBe('ok');
    expect((await checkpointAt(e, root, 2))?.value).toEqual({ outcome: 'value', value: { mode: 'all', count: 2 } });
    const rows = await waitResults(e, root, 2, 1);
    expect(rows.map((r) => [r.idx, r.task_id, r.state, (r.result as string).length])).toEqual([
      [0, a, 'succeeded', 600_000],
      [1, b, 'succeeded', 600_000],
    ]);
    // A child resumed and finished again later doesn't change what the parent recorded.
    // The child has moved to its bucket (E17's history layout): its finished row is the one changed.
    for (const place of ['ripresa.finished', 'ripresa.finished_overflow']) {
      await e.query(`update ${place} set state = 'failed', error = '{"type": "x", "message": "later"}' where id = $1`, [a]);
    }
    expect((await e.one<{ s: string }>('select ripresa_v1.resume($1) as s', [a])).s).toBe('resumed');
    const ready = await e.claim('q', { caps: CAPS, limit: 5 });
    expect(await e.complete(ready.find((c) => c.task_id === a)!, 'second run')).toBe('ok');
    expect((await waitResults(e, root, 2))[0]).toMatchObject({ task_id: a, state: 'succeeded', result: big });
    // A later wait on a child deleted after the parent recorded it uses the record.
    const p2 = ready.find((c) => c.task_id === root)!;
    await deleteTask(e, b);
    expect(await e.query('select 1 from ripresa_test.tasks where id = $1', [b])).toEqual([]);
    expect(await waitTasks(e, p2, 3, 'first', [b], 'first')).toMatchObject({ status: 'resolved' });
    expect(await childWaitAt(e, root, 3)).toEqual({ outcome: 'value', value: { index: 0, task_id: b, state: 'succeeded', result: big, error: null } });
  });

  test('every outcome records who wrote it, and a resolver writes the registering epoch', async ({ db }) => {
    const e = await Engine.open(db);
    const id = await e.enqueue('q', 'job', {});
    const c = await e.claimOne('q', { caps: CAPS });
    expect((await receive(e, c, 0, 'waited', 't')).status).toBe('waiting');
    expect((await send(e, id, 't', 1)).status).toBe('delivered');
    const c2 = await e.claimOne('q', { caps: CAPS });
    expect((await send(e, id, 't', 2)).status).toBe('queued');
    expect((await receive(e, c2, 1, 'at-once', 't')).status).toBe('resolved');
    expect((await receive(e, c2, 2, 'timed', 't', 1_000)).status).toBe('waiting');
    await e.advance(2_000);
    await e.tick(60_000);
    const c3 = await e.claimOne('q', { caps: CAPS });
    expect((await receive(e, c3, 3, 'cancelled', 't')).status).toBe('waiting');
    expect(await e.cancel(id)).toBe('cancelled');
    expect(await e.query('select seq, epoch::int as epoch, written_by from ripresa.checkpoints where task_id = $1 order by seq', [id])).toEqual([
      { seq: 0, epoch: 1, written_by: 'resolver' },
      { seq: 1, epoch: 2, written_by: 'holder' },
      { seq: 2, epoch: 2, written_by: 'resolver' },
      { seq: 3, epoch: 3, written_by: 'resolver' },
    ]);
  });

  test('per-task bounds on unconsumed messages and unfinished children raise RP003', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('q', {});
    await e.query("update ripresa.queues set max_task_messages = 2, max_task_children = 2 where name = 'q'");
    const id = await e.enqueue('q', 'parent', {});
    for (const n of [1, 2]) expect((await send(e, id, 't', n)).status).toBe('queued');
    expect(await sqlError(send(e, id, 'other', 3))).toMatchObject({ code: 'RP003' });
    const p = await e.claimOne('q', { caps: CAPS });
    expect((await receive(e, p, 0, 'r', 't')).status).toBe('resolved');
    expect((await send(e, id, 't', 3)).status).toBe('queued');
    // A durable send from a workflow meets the same bound.
    expect(await sqlError(sendDurable(e, p, 1, 'tell', id, 't', 4))).toMatchObject({ code: 'RP003' });
    expect((await spawn(e, p, 1, 's1', 'child', {})).status).toBe('stored');
    const second = (await spawn(e, p, 2, 's2', 'child', {})).child_id as string;
    expect(await sqlError(spawn(e, p, 3, 's3', 'child', {}))).toMatchObject({ code: 'RP003' });
    // A finished child no longer counts.
    const kid = (await e.claim('q', { caps: CAPS, limit: 5 })).find((c) => c.task_id === second)!;
    expect(await e.complete(kid, null)).toBe('ok');
    expect((await spawn(e, p, 3, 's3', 'child', {})).status).toBe('stored');
  });

  test('put_queue sets max_task_messages and max_task_children, returns and audits them, and send and spawn meet the new bounds at their next call', async ({ db }) => {
    const e = await Engine.open(db);
    const put = async (options: Record<string, unknown>) =>
      e.one<{ max_task_messages: number; max_task_children: number }>(
        'select max_task_messages, max_task_children from ripresa_v1.put_queue($1, $2::jsonb)', ['q', JSON.stringify(options)]);
    // The defaults, then each set, then one changed alone: the other keeps its value.
    expect(await put({})).toEqual({ max_task_messages: 10_000, max_task_children: 10_000 });
    expect(await put({ max_task_messages: 1, max_task_children: 1 })).toEqual({ max_task_messages: 1, max_task_children: 1 });
    expect(await put({ max_task_children: 2 })).toEqual({ max_task_messages: 1, max_task_children: 2 });
    // Out of range, of the wrong kind or null: 22023 naming the option, nothing changed.
    for (const bad of [{ max_task_messages: 0 }, { max_task_children: 1_000_001 }, { max_task_messages: null }, { max_task_children: 'many' }]) {
      const err = await sqlError(put(bad));
      expect({ bad, code: err?.code, names: err?.message?.startsWith(`options.${Object.keys(bad)[0]}`) }).toEqual({ bad, code: '22023', names: true });
    }
    expect(await put({})).toEqual({ max_task_messages: 1, max_task_children: 2 });
    // Audited like put_queue's other settings.
    const audited = await e.query<{ changes: unknown }>("select details -> 'changes' as changes from ripresa.audit where action = 'put_queue' order by at, id");
    expect(audited).toEqual([
      { changes: { max_task_messages: { from: 10_000, to: 1 }, max_task_children: { from: 10_000, to: 1 } } },
      { changes: { max_task_children: { from: 1, to: 2 } } },
    ]);
    // The bounds as set: one unconsumed message, two children that aren't final.
    const id = await e.enqueue('q', 'parent', {});
    expect((await send(e, id, 't', 1)).status).toBe('queued');
    expect(await sqlError(send(e, id, 't', 2))).toMatchObject({ code: 'RP003', constraint: 'max_task_messages' });
    const p = await e.claimOne('q', { caps: CAPS });
    for (const [seq, name] of [[0, 's0'], [1, 's1']] as const) expect((await spawn(e, p, seq, name, 'child', {})).status).toBe('stored');
    expect(await sqlError(spawn(e, p, 2, 's2', 'child', {}))).toMatchObject({ code: 'RP003', constraint: 'max_task_children' });
    // Raised: the next call is admitted.
    await put({ max_task_children: 3 });
    expect((await spawn(e, p, 2, 's2', 'child', {})).status).toBe('stored');
  });

  test('a replay that finds a corrupt engine checkpoint quarantines the task instead of failing on a cast', async ({ db, invariants }) => {
    invariants.optOut('stores corrupt engine checkpoints directly, to see replays quarantine them', ['I2', 'I3']);
    const e = await Engine.open(db);
    const forged: Array<[string, string, unknown, string]> = [
      ['spawn', 's', { task_id: 'not-a-uuid', created: true }, 'select * from ripresa_v1.spawn($1, $2, $3, 0, $4, \'child\', \'{}\')'],
      ['receive', 'r', { outcome: 'not-an-outcome' }, "select * from ripresa_v1.receive($1, $2, $3, 0, $4, 't')"],
      ['send', 'n', { task_id: null, delivery: 'made-up' }, `select * from ripresa_v1.send($1, $2, $3, 0, $4, '{"task_id": "00000000-0000-4000-8000-000000000000"}', 't', '1')`],
      ['wait', 'w', { outcome: 'value', value: 17 }, "select * from ripresa_v1.wait_tasks($1, $2, $3, 0, $4, array['00000000-0000-4000-8000-000000000000']::uuid[])"],
    ];
    for (const [kind, name, value, sql] of forged) {
      const id = await e.enqueue('q', 'job', { kind });
      const c = await e.claimOne('q', { caps: CAPS });
      await e.query('insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at) values ($1, 0, $2, $3, $4, 1, now())', [
        id,
        kind,
        name,
        JSON.stringify(value),
      ]);
      const [row] = await e.query<{ status: string }>(sql, [id, c.epoch, c.lease_token, name]);
      expect({ kind, status: row?.status }).toEqual({ kind, status: 'quarantined' });
      expect(await e.one('select state, error ->> $2 as type from ripresa_test.tasks where id = $1', [id, 'type'])).toEqual({
        state: 'quarantined',
        type: 'corrupt_checkpoint',
      });
    }
  });

  test('a replay checks the whole stored envelope, typed counts and the recorded rows, and quarantines what fails', async ({ db, invariants }) => {
    invariants.optOut('stores corrupt engine checkpoints and records directly, to see replays quarantine them', ['I2', 'I3', 'I8']);
    const e = await Engine.open(db);
    const kid = '00000000-0000-4000-8000-000000000000';
    const receiveSql = "select * from ripresa_v1.receive($1, $2, $3, 0, $4, 't')";
    const waitSql = `select * from ripresa_v1.wait_tasks($1, $2, $3, 0, $4, array['${kid}']::uuid[])`;
    // [what is wrong, kind, the stored value, the positions of its rows in wait_results, the replay]
    const corrupt: Array<[string, string, unknown, number[], string]> = [
      ['a number beyond 2^53 - 1', 'receive', { outcome: 'value', value: 9007199254740992 }, [], receiveSql],
      // {"value": "x…x", "outcome": "value"} is 33 bytes more than the string's characters.
      ['an envelope one byte over 1 MiB', 'receive', { outcome: 'value', value: 'x'.repeat(MIB - 32) }, [], receiveSql],
      ['an envelope 65 levels deep', 'receive', { outcome: 'value', value: nested(64) }, [], receiveSql],
      ['a count as text', 'wait', { outcome: 'value', value: { mode: 'all', count: '0' } }, [], waitSql],
      ['a count of 0', 'wait', { outcome: 'value', value: { mode: 'all', count: 0 } }, [], waitSql],
      ['a fractional index', 'wait', { outcome: 'value', value: { mode: 'first', count: 1, index: 0.5 } }, [0], waitSql],
      ['fewer rows than the count', 'wait', { outcome: 'value', value: { mode: 'all', count: 2 } }, [0], waitSql],
      ['rows at other positions', 'wait', { outcome: 'value', value: { mode: 'all', count: 2 } }, [0, 5], waitSql],
      ['a winner beside other rows', 'wait', { outcome: 'value', value: { mode: 'first', count: 1, index: 0 } }, [0, 1], waitSql],
    ];
    for (const [what, kind, value, rows, sql] of corrupt) {
      const id = await e.enqueue('q', 'job', { what });
      const c = await e.claimOne('q', { caps: CAPS });
      await e.query("insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at) values ($1, 0, $2, 'n', $3, 1, now())", [
        id,
        kind,
        JSON.stringify(value),
      ]);
      for (const idx of rows) {
        await e.query("insert into ripresa.wait_results (task_id, seq, idx, child_id, state) values ($1, 0, $2, $3, 'succeeded')", [id, idx, kid]);
      }
      const [row] = await e.query<{ status: string }>(sql, [id, c.epoch, c.lease_token, 'n']);
      expect({ what, status: row?.status }).toEqual({ what, status: 'quarantined' });
      expect({ what, ...(await e.one('select state, error ->> $2 as type from ripresa_test.tasks where id = $1', [id, 'type'])) }).toEqual({
        what,
        state: 'quarantined',
        type: 'corrupt_checkpoint',
      });
    }
    // The largest envelope the profile accepts, and a wait whose rows match, still replay.
    const valid: Array<[string, unknown, number[], string]> = [
      ['receive', { outcome: 'value', value: 'x'.repeat(MIB - 33) }, [], receiveSql],
      ['wait', { outcome: 'value', value: { mode: 'all', count: 1 } }, [0], waitSql],
    ];
    for (const [kind, value, rows, sql] of valid) {
      const id = await e.enqueue('q', 'job', { kind });
      const c = await e.claimOne('q', { caps: CAPS });
      await e.query("insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at) values ($1, 0, $2, 'n', $3, 1, now())", [
        id,
        kind,
        JSON.stringify(value),
      ]);
      for (const idx of rows) {
        await e.query("insert into ripresa.wait_results (task_id, seq, idx, child_id, state) values ($1, 0, $2, $3, 'succeeded')", [id, idx, kid]);
      }
      const [row] = await e.query<{ status: string }>(sql, [id, c.epoch, c.lease_token, 'n']);
      expect({ kind, status: row?.status }).toEqual({ kind, status: 'exists' });
    }
  });

  test("whichever call meets a stored checkpoint checks it against its own kind's schema, the engine's calls and E06's alike", async ({ db, invariants }) => {
    invariants.optOut('stores corrupt engine checkpoints directly, to see each call quarantine them', ['I2', 'I4', 'I8']);
    const e = await Engine.open(db);
    // [the stored kind and value, the call at its seq, what the call answers]
    const cases: Array<[string, unknown, string, string]> = [
      // The engine's put_checkpoint over a corrupt spawn: the spawn's schema, not just the profile.
      ['spawn', { task_id: 'not-a-uuid', created: true }, "select status from ripresa_v1.put_checkpoint($1, $2, $3, 0, 'step', 'x', '{\"ok\": 1}')", 'quarantined'],
      ['receive', { outcome: 'value', value: 9007199254740992 }, "select status from ripresa_v1.put_checkpoint($1, $2, $3, 0, 'step', 'x', '{\"ok\": 1}')", 'quarantined'],
      // E06's calls over another kind's checkpoint, before answering conflict with it.
      ['step', { neither: 1 }, "select status from ripresa_v1.receive($1, $2, $3, 0, 'x', 't')", 'quarantined'],
      ['sleep', { wake_at: 'soon' }, "select status from ripresa_v1.spawn($1, $2, $3, 0, 'x', 'job', '{}')", 'quarantined'],
      // Valid checkpoints of another kind are conflicts, as before.
      ['spawn', { task_id: '00000000-0000-4000-8000-000000000000', created: true }, "select status from ripresa_v1.put_checkpoint($1, $2, $3, 0, 'step', 'x', '{\"ok\": 1}')", 'conflict'],
      ['step', { ok: 1 }, "select status from ripresa_v1.receive($1, $2, $3, 0, 'x', 't')", 'conflict'],
    ];
    for (const [kind, value, sql, answer] of cases) {
      const id = await e.enqueue('q', 'job', { kind, answer });
      const c = await e.claimOne('q', { caps: CAPS });
      await e.query("insert into ripresa.checkpoints (task_id, seq, kind, name, value, epoch, created_at) values ($1, 0, $2, 'n', $3, 1, now())", [
        id,
        kind,
        JSON.stringify(value),
      ]);
      expect({ kind, sql, ...(await e.one(sql, [id, c.epoch, c.lease_token])) }).toEqual({ kind, sql, status: answer });
      if (answer === 'quarantined') {
        // The error names the checkpoint, never its value.
        const { error } = await e.one<{ error: Record<string, unknown> }>('select error from ripresa_test.tasks where id = $1', [id]);
        expect(error).toEqual({ type: 'corrupt_checkpoint', message: expect.any(String), seq: 0, kind, name: 'n' });
      }
    }
  });
});
