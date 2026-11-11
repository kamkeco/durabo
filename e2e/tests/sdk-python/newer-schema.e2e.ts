// A 1.x worker against a newer 1.x schema (E17; Python round 13, Part 4 item 7). A compatible
// migration, applied by the reference client on top of the shipped bundle with E17's test-bundle
// helpers: a new nullable column on ripresa.tasks, and a new public function in the role map with
// protocol_range() raised to (1, 2), as an engine that also speaks a protocol 2 would. This SDK's
// migrate(), whose bundle stops before that migration, runs nothing and reports it as newer; its
// worker and producer then run e2e/workers/python/secret_values.py's workflow (steps, a
// transactional step, a retry, a sleep, a child, messages) end to end. What "compatible" must mean
// for the engine's migrations is in the round's report: the expand-only rules this test samples.

import { expect, test } from '../../fixtures/index.ts';
import { migrate } from '../../support/migrate.ts';
import { DEMO, FINISH, type Step, bundleWith } from '../migrations/helpers.ts';
import { taskState } from './support.ts';

const COLUMN: Step = {
  kind: 'tx',
  statement: 'alter table ripresa.tasks add column e17_note text',
  verify: { column: ['ripresa.tasks', 'e17_note'] },
  locks: 'AccessExclusiveLock',
  lock_budget_ms: 300,
  timeout_ms: 5_000,
  estimate: { fixed_ms: 5 },
};
// DEMO's last expand step: ripresa_v1.e17_ping() for producers and workers, protocol_range() (1, 2).
const FUNCTION = DEMO.find((s) => String(s.statement).includes('e17_ping')) as Step;

function last(stdout: string): Record<string, unknown> {
  return JSON.parse(stdout.trim().split('\n').at(-1) ?? '{}') as Record<string, unknown>;
}

test.describe('python sdk: a newer 1.x schema (E17)', () => {
  test("a worker and a producer of this SDK run a workflow end to end on a schema a compatible migration moved past the SDK's bundle", { timeout: 180_000 }, async ({ db, python }) => {
    const bundle = await bundleWith(db, [{ name: 'compatible: a nullable column and a new function', steps: [COLUMN, FUNCTION, FINISH] }]);
    const version = Number(bundle.migrations.at(-1)?.version);
    const applied = await migrate({ url: db.directUrl, bundle: JSON.stringify(bundle) });
    expect(applied.schemaVersion).toBe(version);
    expect(await db.one('select ripresa_v1.e17_ping() as ping, (select max from ripresa_v1.protocol_range()) as max')).toEqual({ ping: 'pong', max: 2 });

    const script = async (...args: string[]): Promise<Record<string, unknown>> => {
      const run = await python.run('secret_values.py', ['-', '-', ...args], { name: `newer-${args[0] ?? ''}`, timeoutMs: 90_000 });
      expect(run.code, run.process.output()).toBe(0);
      return last(run.stdout);
    };
    // This SDK's migrate() at deploy time: its bundle ends before the newer migration, so nothing runs.
    const migrated = await script('migrate');
    expect(migrated).toMatchObject({ ran: 0, statuses: { [String(version)]: 'newer' } });

    await python.spawn('secret_values.py', ['-', '-', 'work', 'enc'], { name: 'newer-worker', ready: /ripresa\.worker: worker \S+ started/ });
    const id = String((await script('enqueue', 'enc', 'enc_flow', 'newer-schema')).task_id);
    await expect.poll(() => taskState(db, id), { timeout: 90_000 }).toBe('succeeded');
    expect(await script('result', id)).toEqual({
      value: {
        secret: 'newer-schema',
        step: { step: 'newer-schema' },
        tx: { tx: 'newer-schema' },
        child: { child: 'newer-schema' },
        note: { secret: 'newer-schema', from: 'child' },
        hello: { secret: 'newer-schema', from: 'producer' },
      },
    });
    // The SDK neither reads nor writes what it doesn't know: the new column stays null on its tasks,
    // live or finished (the migration's step mirrored it into the history layout's finished tables).
    expect(await db.one<{ n: number; noted: number }>(
      `select count(*)::int as n, count(e17_note)::int as noted from (select e17_note from ripresa.tasks
         union all select e17_note from ripresa.finished union all select e17_note from ripresa.finished_overflow) as t`,
    )).toEqual({ n: 2, noted: 0 });
  });
});
