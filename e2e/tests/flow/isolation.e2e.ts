// put_queue and isolation levels (contract section 3, "Snapshots"; "Flow control (E09)"). The
// per-key settings, max_running_per_key and keep_slots_per_key, are copied into the limit a key's
// first claim makes, so a change to either must reach limits that claims may be inserting meanwhile.
// put_queue takes the queue's flow lock exclusively, which waits for every claim creating one, and
// its next statement sees them under READ COMMITTED only: no lock refreshes a REPEATABLE READ or
// SERIALIZABLE snapshot. So put_queue refuses such a change there with 25000, before it changes
// anything, and allows every other setting at every level.

import { expect, test } from '../../fixtures/index.ts';
import { waitUntil } from '../../support/wait.ts';
import { Engine, type PgError, sqlError } from '../engine/helpers.ts';
import { enqueueKeyed, i7Violations, keyUse } from './helpers.ts';

const STRONG = ['repeatable read', 'serializable'];

/** What put_queue may change for `queue`: its row, its limits, and its audit rows. */
async function footprint(e: Engine, queue: string): Promise<unknown> {
  return e.one(
    `select (select to_jsonb(q) from ripresa.queues as q where q.name = $1) as queue,
            (select coalesce(jsonb_agg(jsonb_build_array(k.key, k.max_running, k.keep_slots) order by k.key), '[]')
             from ripresa.flow_keys as k where k.queue = $1) as limits,
            (select count(*)::int from ripresa.flow_free as f join ripresa.flow_keys as k on k.id = f.key_id
             where k.queue = $1) as tokens,
            (select count(*)::int from ripresa.audit as a where a.action = 'put_queue' and a.details ->> 'queue' = $1) as audits`,
    [queue],
  );
}

/** put_queue in a transaction at `level`, committed when it succeeds: its error, or null. */
async function putAt(e: Engine, level: string, queue: string, options: Record<string, unknown>): Promise<PgError | null> {
  await e.query(`begin isolation level ${level}`);
  const err = await sqlError(e.putQueue(queue, options));
  await e.query(err === null ? 'commit' : 'rollback');
  return err;
}

/** A queue with a per-key limit of 2 (keeping slots or not) and key k's limit, made by a claim. */
async function keyed(e: Engine, queue: string, keep = false): Promise<void> {
  await e.putQueue(queue, { max_running_per_key: 2, keep_slots_per_key: keep });
  await enqueueKeyed(e, 1, 'k', queue);
  expect(await e.claim(queue, { limit: 1, leaseMs: 3_600_000 })).toHaveLength(1);
}

test.describe('put_queue and isolation levels', () => {
  test('a change of a per-key setting under REPEATABLE READ or SERIALIZABLE raises 25000 and changes nothing', async ({ db }) => {
    const e = await Engine.open(db);
    const cases: { name: string; base: 'none' | 'keyed' | 'kept'; options: Record<string, unknown>; settings: string }[] = [
      { name: 'max_running_per_key on a new queue', base: 'none', options: { max_running_per_key: 2 }, settings: 'max_running_per_key' },
      { name: 'keep_slots_per_key on a new queue', base: 'none', options: { keep_slots_per_key: true }, settings: 'keep_slots_per_key' },
      { name: 'max_running_per_key set', base: 'keyed', options: { max_running_per_key: 3 }, settings: 'max_running_per_key' },
      { name: 'max_running_per_key removed', base: 'keyed', options: { max_running_per_key: null }, settings: 'max_running_per_key' },
      { name: 'keep_slots_per_key set', base: 'keyed', options: { keep_slots_per_key: true }, settings: 'keep_slots_per_key' },
      { name: 'keep_slots_per_key cleared', base: 'kept', options: { keep_slots_per_key: false }, settings: 'keep_slots_per_key' },
      {
        name: 'both, beside settings allowed alone',
        base: 'keyed',
        options: { paused: true, max_running: 5, retention_ms: 1000, max_running_per_key: 1, keep_slots_per_key: true },
        settings: 'max_running_per_key and keep_slots_per_key',
      },
    ];
    let n = 0;
    for (const level of STRONG) {
      for (const c of cases) {
        const queue = `r${++n}`;
        if (c.base !== 'none') await keyed(e, queue, c.base === 'kept');
        const before = await footprint(e, queue);
        const err = await putAt(e, level, queue, c.options);
        const what = `${c.name} at ${level}`;
        expect({ code: err?.code, message: err?.message }, what).toEqual({
          code: '25000',
          message: `put_queue: changing ${c.settings} must run at READ COMMITTED, not ${level.toUpperCase()}`,
        });
        expect(await footprint(e, queue), what).toEqual(before);
      }
    }
  });

  test('every other setting, and per-key settings given unchanged, change under REPEATABLE READ and SERIALIZABLE', async ({ db }) => {
    const e = await Engine.open(db);
    const allowed: [string, unknown, unknown][] = [
      ['paused', true, true],
      ['retention_ms', 1000, '1000'],
      ['default_max_attempts', 7, 7],
      ['default_retry', { kind: 'fixed', delay_ms: 5 }, { kind: 'fixed', delay_ms: 5 }],
      ['default_lease_ms', 5000, 5000],
      ['max_running', 4, 4],
      ['keep_slots', true, true],
      ['max_outstanding', 9, '9'],
      ['max_running_per_key', 2, 2],
      ['keep_slots_per_key', false, false],
      ['max_running', null, null],
      ['max_outstanding', null, null],
    ];
    let n = 0;
    for (const level of STRONG) {
      const queue = `a${++n}`;
      await keyed(e, queue);
      for (const [setting, value, stored] of allowed) {
        expect(await putAt(e, level, queue, { [setting]: value }), `${setting} at ${level}`).toBeNull();
        const [row] = await e.query(`select q.${setting} as v from ripresa.queues as q where q.name = $1`, [queue]);
        expect(row?.v, `${setting} at ${level}`).toEqual(stored);
      }
      // The queue's own limit came and went; key k's is as it was.
      expect(await e.query('select key, max_running from ripresa.flow_keys where queue = $1', [queue])).toEqual([{ key: 'k', max_running: 2 }]);
      // A new queue with no per-key setting.
      expect(await putAt(e, level, `new${n}`, { max_running: 2, max_running_per_key: null, keep_slots_per_key: false }), level).toBeNull();
      expect(await keyUse(e, null, `new${n}`)).toEqual({ inUse: 0, held: 0, owed: 0, max: 2 });
    }
    expect(await i7Violations(e.client)).toEqual({});
  });

  test('a put_queue that waited for an uncommitted claim making a key limit changes that limit once the claim commits', async ({ db }) => {
    // Astra's interleaving: the claim holds the queue's flow lock shared until it commits; put_queue
    // waits for it exclusively, and its next statement, under READ COMMITTED, sees the new limit.
    // A claim of another new key meanwhile leaves its task ready rather than queue behind put_queue.
    const e = await Engine.open(db);
    const worker = await Engine.open(db);
    const other = await Engine.open(db);
    const admin = await Engine.open(db);
    await e.putQueue('q', { max_running_per_key: 3 });
    await enqueueKeyed(e, 3, 'k');
    const [j] = await enqueueKeyed(e, 1, 'j');
    await worker.query('begin isolation level read committed');
    expect(await worker.claim('q', { limit: 1, leaseMs: 3_600_000, caps: [{ task: 'job', version: 1 }] })).toHaveLength(1);
    // Under REPEATABLE READ or SERIALIZABLE the change is refused at once, without waiting (a wait
    // would end in 55P03).
    await admin.query("set lock_timeout = '2s'");
    for (const level of STRONG) {
      expect((await putAt(admin, level, 'q', { max_running_per_key: 1 }))?.code, level).toBe('25000');
    }
    await admin.query('reset lock_timeout');
    const adminPid = await admin.pid();
    const change = admin.putQueue('q', { max_running_per_key: 1 });
    await waitUntil(
      async () => ((await e.query("select 1 from pg_stat_activity where pid = $1 and wait_event = 'advisory'", [adminPid])).length > 0 ? true : undefined),
      "put_queue waiting for the queue's flow lock",
    );
    await other.query("set lock_timeout = '500ms'");
    await other.query('begin isolation level read committed');
    const meanwhile = (await other.claim('q', { limit: 10, leaseMs: 3_600_000 })).map((r) => r.task_id);
    await other.query('commit');
    expect(meanwhile).toEqual([]);
    await worker.query('commit');
    expect((await change).max_running_per_key).toBe(1);
    expect(await keyUse(e, 'k')).toEqual({ inUse: 1, held: 0, owed: 0, max: 1 });
    // After it: key j's limit is made with the new setting, and key k has no slot left.
    const after = (await other.claim('q', { limit: 10, leaseMs: 3_600_000 })).map((r) => r.task_id);
    expect(after).toEqual([j]);
    expect(await keyUse(e, 'j')).toEqual({ inUse: 1, held: 0, owed: 0, max: 1 });
    expect(await keyUse(e, 'k')).toMatchObject({ inUse: 1, max: 1 });
    expect(await i7Violations(e.client)).toEqual({});
  });
});
