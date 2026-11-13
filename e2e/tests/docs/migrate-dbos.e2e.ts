// The DBOS migration guide (site/docs/guides/from-dbos.md): DBOS's starter app, moved to Ripresa,
// runs end to end as the page has it, and so does its queue example. The page's files are written
// as the page has them and run on the SDK's own virtualenv against the test database, with
// RIPRESA_DSN, as the page's programs read it.
//
// The app's process (its routes and its worker) dies twice in the greeting's transactional step, at
// the SDK's own fault points, through e2e/tests/docs/faulted.py: before the commit, so nothing is
// counted, and after it, before the worker hears back, so the greeting is counted with the step's
// record. Each time its lease runs out on the virtual clock (no worker holds it then), and the next
// process takes the task over. The third replays the transaction from its record: one greeting row,
// whatever the crashes, and the task's result is that row's greeting.

import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { REPO_ROOT } from '../../fixtures/db.ts';
import { expect, test } from '../../fixtures/index.ts';
import type { Processes } from '../../fixtures/index.ts';
import { waitUntil } from '../../support/wait.ts';
import { docPage, type Sample } from './support.ts';
import pg from "pg";

const FAULTED = join(REPO_ROOT, 'e2e', 'tests', 'docs', 'faulted.py');

/** Writes a file sample under its title, its file name. */
function writeSample(dir: string, sample: Sample): string {
  const name = sample.attrs.title;
  if (name === undefined) throw new Error(`${sample.page}:${sample.line}: a file sample has a title, its file name`);
  writeFileSync(join(dir, name), sample.code);
  return name;
}

/** Runs one of the page's programs on the SDK's virtualenv, with only the page's own settings (RIPRESA_DSN, PORT), and RIPRESA_FAULTS through the driver. */
function program(procs: Processes, dir: string, name: string, args: string[], env: Record<string, string>) {
  return procs.spawn(name, ['uv', 'run', '--project', join(REPO_ROOT, 'sdk', 'python'), '--frozen', '--quiet', 'python', ...args], {
    cwd: dir,
    env: { PGOPTIONS: undefined, VIRTUAL_ENV: undefined, UV_PROJECT_ENVIRONMENT: undefined, PYTHONPATH: undefined, RIPRESA_FAULTS: undefined, PYTHONDONTWRITEBYTECODE: '1', ...env },
  });
}

test.describe('docs: moving from DBOS', () => {
  test("DBOS's starter app, moved: its process dies before and after the greeting's commit, and the greeting is counted once", { timeout: 240_000 }, async ({ clock, db, procs }) => {
    const page = docPage('guides/from-dbos.md');
    const dir = mkdtempSync(join(tmpdir(), 'ripresa-from-dbos-'));
    try {
      expect([writeSample(dir, page.sample('main')), writeSample(dir, page.sample('migrate'))]).toEqual(['main.py', 'migrate.py']);
      await clock.set('2030-01-01T00:00:00.000Z');
      await clock.followDatabase();
      const env = { RIPRESA_DSN: db.url, PORT: '0' };

      // dbos migrate's job: the engine is there already (a test install), and the table is made.
      const migrate = await program(procs, dir, 'dbos-migrate', ['migrate.py'], env);
      expect((await migrate.waitForExit({ timeoutMs: 120_000 })).code, migrate.output()).toBe(0);
      expect(migrate.output('out').trim().split('\n')).toEqual([expect.stringMatching(/^schema version \d+$/), 'dbos_hello is there']);
      const rows = async () => db.query<{ greet_count: number; name: string }>('select greet_count, name from public.dbos_hello order by greet_count');

      // The first process dies inside the transaction, before its commit: the visit gets no answer.
      const start = async (name: string, faults?: string) => {
        const proc = await program(procs, dir, name, faults === undefined ? ['main.py'] : [FAULTED, 'main.py'], faults === undefined ? env : { ...env, RIPRESA_FAULTS: faults });
        const serving = await proc.waitForLine(/^serving http:\/\/127\.0\.0\.1:(\d+)$/, { timeoutMs: 120_000 });
        await proc.waitForLine(/ripresa\.worker: worker \S+ started/, { timeoutMs: 120_000 });
        return { proc, url: `http://127.0.0.1:${serving.match[1]}` };
      };
      const first = await start('dbos-app-1', 'transaction.before_commit:kill');
      const visit = await fetch(`${first.url}/greeting/dbos`, { signal: AbortSignal.timeout(60_000) }).then(
        (r) => `answered ${r.status}`,
        (e: Error) => `no answer (${e.name})`,
      );
      expect(visit).toBe('no answer (TypeError)');
      expect((await first.proc.waitForExit({ timeoutMs: 60_000 })).code).toBe(137);
      const task = await waitUntil(async () => (await db.query<{ id: string }>("select id from ripresa.tasks where task = 'greeting'"))[0], 'the greeting task', { timeoutMs: 10_000 });
      expect((await db.one<{ state: string }>('select state from ripresa_v1.task($1)', [task.id])).state).toBe('running');
      expect(await rows(), 'rolled back with the step').toEqual([]);

      // Its lease runs out; the next process takes the task over and dies after the commit, before
      // the worker hears back: the greeting is counted, with the step's record.
      await clock.advance(31_000);
      const second = await start('dbos-app-2', 'transaction.commit_unanswered:kill');
      expect((await second.proc.waitForExit({ timeoutMs: 60_000 })).code).toBe(137);
      const counted = await rows();
      expect(counted).toHaveLength(1);
      expect(counted[0]?.name).toBe('dbos');
      const greeting = `Greetings, dbos! You have been greeted ${counted[0]?.greet_count} times.`;
      expect(second.proc.output('out')).toContain(greeting);

      // The third replays the transaction from its record, without running it, and finishes. A
      // second loss waits out the 1 s recovery backoff (contract, section 2, Retries): a tick on a
      // session of the test's own, at the database's time, reaps the lease first, and the clock
      // passes the backoff before the process starts (its sessions keep the time they start at).
      await clock.advance(31_000);
      const session = new pg.Client({ connectionString: db.url });
      await session.connect();
      try {
        await session.query('select ripresa_v1.tick()');
      } finally {
        await session.end();
      }
      expect((await db.one<{ state: string }>('select state from ripresa_v1.task($1)', [task.id])).state).toBe('scheduled');
      await clock.advance(2_000);
      const third = await start('dbos-app-3');
      await expect.poll(async () => (await db.one<{ state: string }>('select state from ripresa_v1.task($1)', [task.id])).state, { timeout: 60_000 }).toBe('succeeded');
      const done = await db.one<{ result: string; failures: number; losses: number }>('select result, failures, losses from ripresa_v1.task($1)', [task.id]);
      expect(done.result).toBe(greeting);
      expect(done.losses, 'two lost leases, no failure').toBe(2);
      expect(done.failures).toBe(0);
      expect(await rows()).toEqual(counted);
      expect(third.proc.output('out')).not.toContain('Greetings, dbos!');

      // The next visit is the next greeting, answered.
      const reply = await fetch(`${third.url}/greeting/dbos`, { signal: AbortSignal.timeout(60_000) });
      expect(reply.status).toBe(200);
      const after = await rows();
      expect(after).toHaveLength(2);
      expect(await reply.text()).toBe(`Greetings, dbos! You have been greeted ${after[1]?.greet_count} times.`);
      expect((await fetch(`${third.url}/`)).headers.get('content-type')).toBe('text/html; charset=utf-8');
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("DBOS's queue example, moved: fanned out to child tasks and fanned in, its results in order", { timeout: 120_000 }, async ({ db, procs }) => {
    const page = docPage('guides/from-dbos.md');
    const dir = mkdtempSync(join(tmpdir(), 'ripresa-from-dbos-'));
    try {
      expect(writeSample(dir, page.sample('fanout'))).toBe('fanout.py');
      const run = await program(procs, dir, 'dbos-fanout', ['fanout.py', 'a', 'b', 'c'], { RIPRESA_DSN: db.url });
      const exit = await run.waitForExit({ timeoutMs: 90_000 });
      expect(exit.code, run.output()).toBe(0);
      expect(run.output('out').trim()).toBe("['A', 'B', 'C']");
      // One parent and its three children, each succeeded: finished tasks, read over both places.
      const tasks = await db.query<{ task: string; state: string }>("select task, state from ripresa_test.tasks where task in ('process-tasks', 'process-task') order by task");
      expect(tasks).toEqual([
        { task: 'process-task', state: 'succeeded' },
        { task: 'process-task', state: 'succeeded' },
        { task: 'process-task', state: 'succeeded' },
        { task: 'process-tasks', state: 'succeeded' },
      ]);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
