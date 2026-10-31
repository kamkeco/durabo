// A cancelled async migrate() (PY11-B1, Astra's focused review of Python round 11): once cancelled,
// the run sends no other statement (every statement, every run of a batch, the setup and the install
// check the stop first), and migrate() returns only once its thread is joined, its session closed, or
// terminated when it doesn't close within its bound, and the session's backend gone, however often
// it is cancelled meanwhile. e2e/workers/python/migrate_cancel.py stops the run's thread between two
// statements, cancels, and lets it go on. At f9ba44e the batch ran to its end after the cancellation
// (the again loop checked nothing), and a second cancellation returned at once, the session running.

import { expect, test } from '../../fixtures/index.ts';
import { uniqueApplicationName } from '../../support/sessions.ts';
import { FINISH, bundleFile, bundleWith } from '../migrations/helpers.ts';
import type { Step } from '../migrations/helpers.ts';

interface Out {
  readonly outcome: string;
  readonly after: string[];
  readonly returned_early: boolean;
  readonly terminated: boolean;
  readonly backends: number[];
  readonly lock: string;
  readonly ticks: number;
}

const MODES = [
  ['again', 1, 'right after a batch run that answered again committed'],
  ['between', 0, 'between two statements of a run\'s transaction'],
  ['twice', 1, 'twice, the second time while the first one\'s cleanup waits for the run'],
  ['stuck', 1, 'and its thread doesn\'t close the session within the bound: the cleanup terminates the session, then joins the thread'],
] as const;

test.describe('python sdk: a cancelled migrate() (PY11-B1)', () => {
  for (const [mode, ticks, title] of MODES) {
    test(`cancelled ${title}: no statement after the cancellation; once migrate() returns, no backend of its session is left and the lock is free`, { timeout: 120_000 }, async ({ db, python }) => {
      await db.query('create sequence public.e17_cancel_seq');
      // Each run of the batch takes a number and answers again until the 50th.
      await db.query("create function public.e17_cancel_tick() returns boolean language sql as $$ select nextval('public.e17_cancel_seq') < 50 $$");
      const batch: Step = { kind: 'batch', statement: 'select 1 from public.e17_cancel_tick() as t (more) where more', locks: 'AccessShareLock', lock_budget_ms: 0, timeout_ms: 5_000 };
      const file = bundleFile(await bundleWith(db, [{ name: 'long batch', steps: [batch, FINISH] }]));
      try {
        const url = new URL(db.directUrl);
        url.searchParams.set('application_name', uniqueApplicationName(`py-e17-${mode}`));
        const run = await python.run('migrate_cancel.py', [mode, file.path], { env: { RIPRESA_DSN: url.toString() }, timeoutMs: 100_000 });
        expect(run.code, run.process.output()).toBe(0);
        const out = JSON.parse(run.stdout.trim().split('\n').at(-1) ?? '{}') as Out;
        expect(out, run.process.output()).toMatchObject({ outcome: 'cancelled', after: [], backends: [], lock: 'acquired', ticks });
        expect(out.returned_early, 'returned while the run still held its session').toBe(false);
        if (mode === 'stuck') expect(out.terminated, 'the session terminated before migrate() returned').toBe(true);
      } finally {
        file.cleanup();
      }
    });
  }
});
