// put_queue is audited (contract: "Roles, privileges and audit (E20)"): a call that changes settings
// writes one record naming each setting it changed, with the old and the new value, the flow-control
// limits (contract: "Flow control (E09)") included; a call that changes nothing writes none. Review
// B2: the flow settings were left out, so disabling a concurrency or admission limit went unaudited.

import { expect, test } from '../../fixtures/index.ts';
import { Engine } from '../engine/helpers.ts';

/** Every setting put_queue accepts, each with a value other than its default. */
const SETTINGS: [string, unknown][] = [
  ['paused', true],
  ['retention_ms', 1234],
  ['default_max_attempts', 7],
  ['default_retry', { kind: 'fixed', delay_ms: 5 }],
  ['default_lease_ms', 5000],
  ['max_running', 3],
  ['max_running_per_key', 2],
  ['keep_slots', true],
  ['keep_slots_per_key', true],
  ['max_outstanding', 100],
];

/** The limits put_queue removes when given JSON null. */
const LIMITS = ['max_running', 'max_running_per_key', 'max_outstanding'];

async function settings(e: Engine, queue: string): Promise<Record<string, unknown>> {
  return (await e.one<{ s: Record<string, unknown> }>('select to_jsonb(q) as s from ripresa.queues as q where q.name = $1', [queue])).s;
}

async function audited(e: Engine, queue: string): Promise<unknown[]> {
  const rows = await e.query<{ changes: unknown }>(
    "select details -> 'changes' as changes from ripresa.audit where action = 'put_queue' and details ->> 'queue' = $1 order by at, id",
    [queue],
  );
  return rows.map((r) => r.changes);
}

test.describe('the queue-settings audit', () => {
  test('each setting changed alone is recorded with its old and new value', async ({ db }) => {
    const e = await Engine.open(db);
    for (const [setting, value] of SETTINGS) {
      const queue = `alone_${setting}`;
      await e.putQueue(queue, {});
      const before = await settings(e, queue);
      await e.putQueue(queue, { [setting]: value });
      expect(await audited(e, queue), setting).toEqual([{ [setting]: { from: before[setting], to: value } }]);
    }
  });

  test('each limit removed is recorded, to null', async ({ db }) => {
    const e = await Engine.open(db);
    for (const setting of LIMITS) {
      const queue = `removed_${setting}`;
      const value = SETTINGS.find(([name]) => name === setting)?.[1];
      await e.putQueue(queue, { [setting]: value });
      await e.putQueue(queue, { [setting]: null });
      // Two calls within one millisecond share `at` and order by UUIDv7 ids at random, so the records
      // are compared as a set: what this test pins is that the removal is recorded, to null.
      const records = await audited(e, queue);
      expect(records, setting).toHaveLength(2);
      expect(records, setting).toEqual(expect.arrayContaining([{ [setting]: { from: null, to: value } }, { [setting]: { from: value, to: null } }]));
    }
  });

  test('a mixed change is one record naming exactly the settings it changed', async ({ db }) => {
    const e = await Engine.open(db);
    await e.putQueue('mixed', {});
    const defaults = await settings(e, 'mixed');
    await e.putQueue('mixed', { max_running: 4, retention_ms: 1000 });
    // retention_ms and max_running are given again unchanged: not recorded.
    await e.putQueue('mixed', { paused: true, max_running: 4, retention_ms: 1000, keep_slots: true, max_outstanding: 9, max_running_per_key: 1 });
    expect(await audited(e, 'mixed')).toEqual([
      { max_running: { from: null, to: 4 }, retention_ms: { from: defaults.retention_ms, to: 1000 } },
      {
        paused: { from: false, to: true },
        keep_slots: { from: false, to: true },
        max_outstanding: { from: null, to: 9 },
        max_running_per_key: { from: null, to: 1 },
      },
    ]);
  });

  test('a call that changes nothing writes nothing', async ({ db }) => {
    const e = await Engine.open(db);
    // Creating a queue with its defaults isn't a change.
    await e.putQueue('same', {});
    expect(await audited(e, 'same')).toEqual([]);
    const all = Object.fromEntries(SETTINGS);
    await e.putQueue('same', all);
    expect(await audited(e, 'same')).toHaveLength(1);
    await e.putQueue('same', {});
    await e.putQueue('same', all);
    expect(await audited(e, 'same')).toHaveLength(1);
  });
});
