// The Python quickstart (site/docs/get-started/quickstart.md), followed literally: every command
// is typed into a terminal as the page has it (only the database URL is the test's own), every file
// is written as the page has it, and every output the page shows is what the run printed. The first
// worker is killed with SIGKILL while the workflow sleeps; a second one finishes it, and the
// workbench's ledger shows each step's effect happened once.
//
// The page's 30-second sleep passes on the virtual clock: the database default moves on, and the
// second worker's sessions start there.
//
// Step 4 runs twice. First as the reader runs it, on a database without Ripresa (a scratch one,
// dropped at the end): its output is the page's, and a second run there installs nothing. Then on
// the test database, whose engine is installed already (a test install), where it installs nothing
// either and the rest of the page runs.

import { mkdtempSync, readFileSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import pg from 'pg';

import { ADMIN_URL, REPO_ROOT, urlFor } from '../../fixtures/db.ts';
import { expect, test } from '../../fixtures/index.ts';
import { waitUntil } from '../../support/wait.ts';
import { docPage, type Sample, Terminal, withDatabaseUrl } from './support.ts';

function writeSample(dir: string, sample: Sample): void {
  const name = sample.attrs.title;
  if (name === undefined) throw new Error(`${sample.page}:${sample.line}: a file sample has a title, its file name`);
  writeFileSync(join(dir, name), sample.code);
}

function trimmed(text: string): string {
  return text.replace(/\s+$/, '');
}

/** Runs `fn` with the URL of a new, empty database, dropped afterwards. */
async function withEmptyDatabase<T>(fn: (url: string) => Promise<T>): Promise<T> {
  const name = `t_${Date.now()}_docsqs${Math.random().toString(16).slice(2, 8)}`;
  const admin = new pg.Client({ connectionString: ADMIN_URL });
  await admin.connect();
  try {
    await admin.query(`create database "${name}"`);
    return await fn(urlFor(name));
  } finally {
    await admin.query(`drop database if exists "${name}" with (force)`).catch(() => {});
    await admin.end();
  }
}

test.describe('docs: the Python quickstart', () => {
  test("followed literally, a SIGKILLed worker's workflow finishes on another worker with each effect once", { timeout: 290_000 }, async ({ clock, db, fx, procs }) => {
    const began = Date.now();
    const page = docPage('get-started/quickstart.md');
    const home = mkdtempSync(join(tmpdir(), 'ripresa-quickstart-'));
    try {
      // Step 1: "a checkout of the repository, in a directory named ripresa".
      symlinkSync(REPO_ROOT, join(home, 'ripresa'));
      await clock.set('2030-01-01T00:00:00.000Z');
      await clock.followDatabase();
      // A reader's shell: nothing of the harness's own Python or database settings.
      const env = { RIPRESA_DSN: undefined, PGOPTIONS: undefined, VIRTUAL_ENV: undefined, UV_PROJECT_ENVIRONMENT: undefined, PYTHONPATH: undefined };
      const dsn = withDatabaseUrl(page.sample('dsn').code, db.url);
      expect(dsn).not.toBe(page.sample('dsn').code);

      const first = await Terminal.open(procs, 'terminal-1', home, env);
      await first.run(dsn);
      await first.run(page.sample('project').code, { timeoutMs: 240_000 });
      // Step 4 on a database without Ripresa, as the reader's of step 2: it installs the engine and
      // says so as the page shows; run again, it finds nothing left to do.
      const migrateOutput = trimmed(page.sample('migrate-output').code);
      expect(migrateOutput.split('\n')[0]).toBe('installed the engine');
      await withEmptyDatabase(async (url) => {
        await first.run(withDatabaseUrl(page.sample('dsn').code, url));
        expect(trimmed(await first.run(page.sample('migrate').code, { timeoutMs: 120_000 }))).toBe(migrateOutput);
        expect(trimmed(await first.run(page.sample('migrate').code, { timeoutMs: 60_000 }))).toBe(migrateOutput.split('\n').slice(1).join('\n'));
      });
      // The test database has the engine (a test install): nothing to install, and the rest of the
      // page runs there.
      await first.run(dsn);
      const again = trimmed(await first.run(page.sample('migrate').code, { timeoutMs: 60_000 }));
      expect(again).not.toContain('installed the engine');
      expect(again).toMatch(/^schema version \d+$/m);
      const project = join(home, 'quickstart');
      writeSample(project, page.sample('workflow'));
      const worker1 = first.start(page.sample('worker-1').code);
      await first.proc.waitForLine(/ripresa\.worker: worker \S+ started/, { after: worker1.from, timeoutMs: 120_000 });

      // The ledger watches the outside world of the page: every row a step writes to
      // public.effects (the worker has created the table) is recorded as an effect.
      await db.query(`
        create function public.quickstart_effect() returns trigger language plpgsql as $$
        begin
          perform e2e.fx_record(new.order_id || '/' || new.step, 'done', null, null, null,
                                jsonb_build_object('key', new.idempotency_key));
          return new;
        end $$;
        create trigger quickstart_effect after insert on public.effects
          for each row execute function public.quickstart_effect();`);

      const second = await Terminal.open(procs, 'terminal-2', project, env);
      await second.run(dsn);
      writeSample(project, page.sample('enqueue-py'));
      expect(trimmed(await second.run(page.sample('enqueue').code, { timeoutMs: 60_000 }))).toBe(trimmed(page.sample('enqueue-output').code));

      // The first worker runs two steps; the workflow sleeps, held by no worker.
      await first.proc.waitForLine(/^order-1: reserve$/, { after: worker1.from, timeoutMs: 60_000 });
      const task = await waitUntil(
        async () => (await db.query<{ id: string; state: string }>("select id, state from ripresa.tasks where task = 'checkout'"))[0],
        'the checkout task',
        { timeoutMs: 10_000 },
      );
      await expect.poll(async () => (await db.one<{ state: string }>('select state from ripresa_v1.task($1)', [task.id])).state, { timeout: 30_000 }).toBe('scheduled');
      expect(trimmed(first.outputSince(worker1.from))).toBe(trimmed(page.sample('worker-1-output').code));

      // Step 8, typed in the second terminal: SIGKILL, no cleanup.
      const pid = Number(readFileSync(join(project, 'worker.pid'), 'utf8'));
      await second.run(page.sample('kill').code);
      const killedAt = new Date();
      const status = await worker1.done;
      expect(status, 'the worker command ended in failure').not.toBe(0);
      const alive = (() => {
        try {
          process.kill(pid, 0);
          return true;
        } catch {
          return false;
        }
      })();
      expect(alive, `the first worker (pid ${pid}) is gone`).toBe(false);
      await fx.expectExactlyOnce(['order-1/charge', 'order-1/reserve']);
      await fx.expectNever('order-1/ship');

      // The 30 seconds pass; a second worker, started the same way, takes the workflow over.
      await clock.advance(31_000);
      const worker2 = first.start(page.sample('worker-2').code);
      await first.proc.waitForLine(/^order-1: done$/, { after: worker2.from, timeoutMs: 120_000 });
      await expect.poll(async () => (await db.one<{ state: string }>('select state from ripresa_v1.task($1)', [task.id])).state, { timeout: 30_000 }).toBe('succeeded');
      expect(trimmed(first.outputSince(worker2.from).replace(/^.*__sample_\d+_done__.*$/gm, ''))).toBe(trimmed(page.sample('worker-2-output').code));
      expect(Number(readFileSync(join(project, 'worker.pid'), 'utf8'))).not.toBe(pid);

      writeSample(project, page.sample('effects-py'));
      expect(trimmed(await second.run(page.sample('effects').code, { timeoutMs: 60_000 }))).toBe(trimmed(page.sample('effects-output').code));

      // Each step's effect once: the first two by the first worker, before the kill, and the last
      // by the second, after it.
      await fx.expectExactlyOnce(['order-1/charge', 'order-1/reserve', 'order-1/ship']);
      const entries = await fx.entries();
      for (const e of entries) {
        if (e.effect === 'order-1/ship') expect(e.at.getTime()).toBeGreaterThan(killedAt.getTime());
        else expect(e.at.getTime()).toBeLessThan(killedAt.getTime());
      }
      const keys = entries.map((e) => (e.detail as { key: string }).key);
      expect(new Set(keys).size).toBe(3);
      for (const key of keys) expect(key).toMatch(new RegExp(`^${task.id}:\\d+:(charge|reserve|ship)$`));
      console.log(`docs: the quickstart, followed literally, took ${((Date.now() - began) / 1000).toFixed(1)} s`);
    } finally {
      rmSync(home, { recursive: true, force: true });
    }
  });
});
