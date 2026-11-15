// The Absurd migration guide (site/docs/guides/from-absurd.md): Absurd's Python quickstart, moved to
// Ripresa, runs end to end as the page has it. Its three files are written as the page has them and
// run on the SDK's own virtualenv against the test database, with RIPRESA_DSN, as the page's
// programs read it. The first attempt records the user and fails on purpose; the retry, a second
// later on the real clock, replays the record and sends the email; while the task waits for the
// activation, its worker is SIGKILLed; the activation is sent with no worker running; a second worker
// replays every step from its checkpoint, takes the message and finishes; the client, waiting
// throughout, prints the result. Each step's work happened once.

import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { REPO_ROOT } from '../../fixtures/db.ts';
import { expect, test } from '../../fixtures/index.ts';
import type { Processes } from '../../fixtures/index.ts';
import { docPage, type Sample } from './support.ts';

/** Writes a file sample under its title, its file name. */
function writeSample(dir: string, sample: Sample): string {
  const name = sample.attrs.title;
  if (name === undefined) throw new Error(`${sample.page}:${sample.line}: a file sample has a title, its file name`);
  writeFileSync(join(dir, name), sample.code);
  return name;
}

/** Runs one of the page's programs on the SDK's virtualenv, with only the page's own setting: RIPRESA_DSN. */
function program(procs: Processes, dir: string, name: string, file: string, args: string[], dsn: string) {
  return procs.spawn(name, ['uv', 'run', '--project', join(REPO_ROOT, 'sdk', 'python'), '--frozen', '--quiet', 'python', file, ...args], {
    cwd: dir,
    env: { RIPRESA_DSN: dsn, PGOPTIONS: undefined, VIRTUAL_ENV: undefined, UV_PROJECT_ENVIRONMENT: undefined, PYTHONPATH: undefined, PYTHONDONTWRITEBYTECODE: '1' },
  });
}

function count(text: string, pattern: RegExp): number {
  return text.split('\n').filter((l) => pattern.test(l)).length;
}

test.describe('docs: moving from Absurd', () => {
  test("Absurd's quickstart, moved: retried once, its worker SIGKILLed while it waits, activated with no worker, finished by another worker with each step once", { timeout: 240_000 }, async ({ db, procs }) => {
    const page = docPage('guides/from-absurd.md');
    const dir = mkdtempSync(join(tmpdir(), 'ripresa-from-absurd-'));
    try {
      const worker = writeSample(dir, page.sample('worker'));
      const client = writeSample(dir, page.sample('client'));
      const activate = writeSample(dir, page.sample('activate'));
      expect([worker, client, activate]).toEqual(['worker.py', 'client.py', 'activate.py']);

      const first = await program(procs, dir, 'absurd-worker-1', worker, [], db.url);
      await first.waitForLine(/^worker listening on queue default$/, { timeoutMs: 120_000 });
      await first.waitForLine(/ripresa\.worker: worker \S+ started/, { timeoutMs: 120_000 });

      const waiting = await program(procs, dir, 'absurd-client', client, ['alice', 'alice@example.com', '--await'], db.url);
      const spawned = await waiting.waitForLine(/^spawned: ([0-9a-f-]{36})$/, { timeoutMs: 60_000 });
      const taskId = spawned.match[1] as string;
      await waiting.waitForLine(/^waiting for completion; run activate\.py alice$/, { timeoutMs: 60_000 });

      // The first attempt records the user and fails; the retry sends the email, then the task waits
      // for the activation, held by no worker.
      await first.waitForLine(new RegExp(`^\\[${taskId}\\] sending activation email to alice@example\\.com$`), { timeoutMs: 60_000 });
      await expect.poll(async () => (await db.one<{ state: string }>('select state from ripresa_v1.task($1)', [taskId])).state, { timeout: 30_000 }).toBe('waiting');
      const before = first.output('out');
      expect(count(before, /creating user record for alice$/)).toBe(1);
      expect(count(before, /simulating a temporary email provider outage$/)).toBe(1);
      expect(count(before, /sending activation email to alice@example\.com$/)).toBe(1);
      expect((await db.one<{ failures: number }>('select failures from ripresa_v1.task($1)', [taskId])).failures).toBe(1);

      // SIGKILL, no cleanup.
      await first.kill();

      // The activation, with no worker running: it resolves the task's waiting receive.
      const sent = await program(procs, dir, 'absurd-activate', activate, ['alice'], db.url);
      const exit = await sent.waitForExit({ timeoutMs: 60_000 });
      expect(exit.code, sent.output()).toBe(0);
      expect(sent.output('out').trim()).toBe('user-activated for alice: delivered');
      await expect.poll(async () => (await db.one<{ state: string }>('select state from ripresa_v1.task($1)', [taskId])).state, { timeout: 30_000 }).toBe('ready');

      // Another worker takes it over: every step replays from its checkpoint.
      const second = await program(procs, dir, 'absurd-worker-2', worker, [], db.url);
      const done = await waiting.waitForExit({ timeoutMs: 120_000 });
      expect(done.code, waiting.output()).toBe(0);
      const final = waiting.output('out').trim().split('\n').at(-1) ?? '';
      // The handler's result as the client prints it (a dict; jsonb keeps its keys in an order of its own).
      expect(final).toMatch(/^final snapshot: \{.*\}$/);
      for (const part of ["'user_id': 'alice'", "'email': 'alice@example.com'", "'status': 'active'", "'sent': True", "'provider': 'demo-mail'", "'to': 'alice@example.com'", "'activated_at': '"]) expect(final).toContain(part);

      const task = await db.one<{ state: string; result: { status: string; activated_at: string; email: string }; failures: number; losses: number }>(
        'select state, result, failures, losses from ripresa_v1.task($1)',
        [taskId],
      );
      expect(task.state).toBe('succeeded');
      expect(task.result.status).toBe('active');
      expect(task.result.email).toBe('alice@example.com');
      expect(Number.isNaN(Date.parse(task.result.activated_at))).toBe(false);
      // The kill cost nothing: the task held no lease while it waited.
      expect(task.losses).toBe(0);

      // Each step's work once, all of it before the kill; the second worker only replayed, and the
      // code outside steps ran again.
      await second.waitForLine(new RegExp(`^\\[${taskId}\\] waiting for user-activated$`), { timeoutMs: 30_000 });
      const after = second.output('out');
      expect(count(after, /creating user record|simulating a temporary|sending activation email/)).toBe(0);

      // Run again for the same user, the client finds the task its key names instead of making another.
      const again = await program(procs, dir, 'absurd-client-again', client, ['alice'], db.url);
      expect((await again.waitForExit({ timeoutMs: 60_000 })).code, again.output()).toBe(0);
      expect(again.output('out').trim().split('\n')).toEqual([`spawned: ${taskId}`, 'current snapshot: succeeded']);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
