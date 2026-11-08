// The Python SDK's README (sdk/python/README.md, mounted at reference/python-sdk.md): each of its
// Python samples runs as the page has it, against the test database, on the SDK's own virtualenv.
// e2e/tests/docs/python_readme.py runs a sample as a module and gives it only what the page leaves to
// its reader (the overview's two services, the schedules' and encryption's `ripresa`, `dsn` and
// `key`); the overview's DSN is the only text the test replaces. Its last block, the SDK's own
// development checks, is illustrative ("own-checks").
//
// The overview's 60-second durable sleep passes on the virtual clock: the first worker charges and
// lets go of the task, it is killed, the database default moves on, and a second worker, started
// with the command the sample's comment gives, sends the receipt. Its main() prints the result.
// The synchronous facade's block runs the same way, after the overview's definitions it uses.
//
// The testing kit's example runs under pytest with the SDK's plugin, against myproject.tasks, the
// reader's module, which the driver supplies; a version of it that charges twice must fail it.

import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { REPO_ROOT } from '../../fixtures/db.ts';
import { expect, test } from '../../fixtures/index.ts';
import type { Processes } from '../../fixtures/index.ts';
import { waitUntil } from '../../support/wait.ts';
import { docPage, withDatabaseUrl } from './support.ts';

const DRIVER = join(REPO_ROOT, 'e2e', 'tests', 'docs', 'python_readme.py');

/** Starts the driver on a sample's code, on the SDK's virtualenv, with nothing of the harness's Python or database settings. */
function runSample(procs: Processes, dir: string, name: string, code: string, args: string[], env: Record<string, string> = {}) {
  const file = join(dir, `${name}.py`);
  writeFileSync(file, code);
  return procs.spawn(name, ['uv', 'run', '--project', join(REPO_ROOT, 'sdk', 'python'), '--frozen', '--quiet', 'python', DRIVER, file, ...args], {
    cwd: dir,
    env: { RIPRESA_DSN: undefined, PGOPTIONS: undefined, VIRTUAL_ENV: undefined, UV_PROJECT_ENVIRONMENT: undefined, PYTHONPATH: undefined, PYTHONDONTWRITEBYTECODE: '1', ...env },
  });
}

function lines(text: string, prefix: string): string[] {
  return text.split('\n').filter((l) => l.startsWith(prefix));
}

test.describe("docs: the Python SDK's README", () => {
  test('the overview runs as written: charged once, slept durably across a SIGKILL, receipt sent once, result printed', { timeout: 240_000 }, async ({ clock, db, procs }) => {
    const sample = docPage('reference/python-sdk.md').sample('overview');
    const code = withDatabaseUrl(sample.code, db.url);
    expect(code, 'the page has a DSN the test replaces').not.toBe(sample.code);
    const workerCommand = /# In a worker process:\s+(.+)$/m.exec(sample.code)?.[1]?.trim();
    expect(workerCommand).toBe('asyncio.run(app.worker(concurrency=16).run())');
    const dir = mkdtempSync(join(tmpdir(), 'ripresa-readme-'));
    try {
      await clock.set('2030-01-01T00:00:00.000Z');
      await clock.followDatabase();
      const started = /ripresa\.worker: worker \S+ started/;
      const first = await runSample(procs, dir, 'readme-worker', code, ['overview-worker', workerCommand as string]);
      await first.waitForLine(started, { timeoutMs: 120_000 });
      const main = await runSample(procs, dir, 'readme-main', code, ['overview-main']);

      const task = await waitUntil(async () => (await db.query<{ id: string }>("select id from ripresa.tasks where task = 'charge'"))[0], 'the charge task', { timeoutMs: 60_000 });
      // The worker charges, then sleeps: the task waits for its time, held by no worker.
      await first.waitForLine(/^call_payment_api /, { timeoutMs: 60_000 });
      await expect.poll(async () => (await db.one<{ state: string }>('select state from ripresa_v1.task($1)', [task.id])).state, { timeout: 30_000 }).toBe('scheduled');
      await first.kill();

      await clock.advance(61_000);
      const second = await runSample(procs, dir, 'readme-worker', code, ['overview-worker', workerCommand as string]);
      await second.waitForLine(/^send_receipt /, { timeoutMs: 60_000 });
      const exit = await main.waitForExit({ timeoutMs: 120_000 });
      expect(exit.code, main.output()).toBe(0);
      expect(main.output('out').trim().split('\n').at(-1), 'main() prints the charge, the handler\'s result').toBe('1250');
      expect((await db.one<{ state: string }>('select state from ripresa_v1.task($1)', [task.id])).state).toBe('succeeded');

      // Each service once: the charge before the kill, the receipt after it, and the key the
      // charge was given names the task and its step.
      const charges = [...lines(first.output('out'), 'call_payment_api '), ...lines(second.output('out'), 'call_payment_api ')];
      expect(charges).toHaveLength(1);
      expect(charges[0]).toMatch(new RegExp(`^call_payment_api o-1 1250 ${task.id}:\\d+:charge$`));
      expect(lines(first.output('out'), 'send_receipt ')).toEqual([]);
      expect(lines(second.output('out'), 'send_receipt ')).toEqual(['send_receipt o-1']);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test('the synchronous facade runs as written after the overview: enqueued, run by a worker, result printed, and the process exits on its own', { timeout: 240_000 }, async ({ clock, db, procs }) => {
    const page = docPage('reference/python-sdk.md');
    const overview = withDatabaseUrl(page.sample('overview').code, db.url);
    const facade = page.sample('sync').code;
    expect(facade, "the block uses the overview's app, charge and Order").toMatch(/with app\.sync:[\s\S]*charge\.sync\.enqueue\(Order\(/);
    const workerCommand = /# In a worker process:\s+(.+)$/m.exec(overview)?.[1]?.trim() as string;
    const dir = mkdtempSync(join(tmpdir(), 'ripresa-readme-'));
    try {
      await clock.set('2030-01-01T00:00:00.000Z');
      await clock.followDatabase();
      const first = await runSample(procs, dir, 'readme-sync-worker', overview, ['overview-worker', workerCommand]);
      await first.waitForLine(/ripresa\.worker: worker \S+ started/, { timeoutMs: 120_000 });
      // The overview's definitions, then the facade's block, in one module, run as a script.
      const script = await runSample(procs, dir, 'readme-sync', `${overview}\n\n${facade}`, ['sync']);

      const task = await waitUntil(async () => (await db.query<{ id: string }>("select id from ripresa.tasks where task = 'charge'"))[0], 'the charge task', { timeoutMs: 60_000 });
      await first.waitForLine(/^call_payment_api /, { timeoutMs: 60_000 });
      await expect.poll(async () => (await db.one<{ state: string }>('select state from ripresa_v1.task($1)', [task.id])).state, { timeout: 30_000 }).toBe('scheduled');
      // A running process keeps the instant its connections started with: a new worker sees the minute pass.
      await first.kill();
      await clock.advance(61_000);
      const second = await runSample(procs, dir, 'readme-sync-worker', overview, ['overview-worker', workerCommand]);
      await second.waitForLine(/^send_receipt /, { timeoutMs: 60_000 });

      // The script exits by itself once the block has printed the result: nothing kills it.
      const exit = await script.waitForExit({ timeoutMs: 120_000 });
      expect(exit.code, script.output()).toBe(0);
      expect(script.output('out').trim().split('\n').at(-1), "the block prints the handler's result").toBe('990');
      expect((await db.one<{ state: string }>('select state from ripresa_v1.task($1)', [task.id])).state).toBe('succeeded');
      const charges = [...lines(first.output('out'), 'call_payment_api '), ...lines(second.output('out'), 'call_payment_api ')];
      expect(charges).toHaveLength(1);
      expect(charges[0]).toMatch(new RegExp(`^call_payment_api o-2 990 ${task.id}:\\d+:charge$`));
      expect(lines(second.output('out'), 'send_receipt ')).toEqual(['send_receipt o-2']);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("the testing kit's example passes under pytest with the plugin, and fails when the reader's handler charges twice", { timeout: 240_000 }, async ({ db, procs }) => {
    const sample = docPage('reference/python-sdk.md').sample('testing');
    const run = async (name: string, args: string[]) => {
      const dir = mkdtempSync(join(tmpdir(), 'ripresa-readme-'));
      try {
        const proc = await runSample(procs, dir, name, sample.code, ['testing', ...args], { RIPRESA_TEST_DSN: db.directUrl });
        const exit = await proc.waitForExit({ timeoutMs: 180_000 });
        const seen = lines(proc.output('out'), '{').map((l) => JSON.parse(l) as Record<string, unknown>);
        return { exit, out: proc.output('out'), all: proc.output(), seen };
      } finally {
        rmSync(dir, { recursive: true, force: true });
      }
    };
    const name = 'test_an_order_ships_a_day_later';
    const [good, twice] = await Promise.all([run('test_readme_testing', []), run('test_readme_testing_twice', ['charges-twice'])]);
    // As written, against myproject.tasks: enqueued, a day slept on the plugin's virtual clock, charged once.
    expect(good.seen, good.all).toEqual([{ test: name, when: 'call', outcome: 'passed' }, { exit: 0 }]);
    expect(good.exit.code).toBe(0);
    // The same sample fails on a handler that charges twice: its assertions run.
    expect(twice.seen, twice.all).toEqual([{ test: name, when: 'call', outcome: 'failed' }, { exit: 1 }]);
    expect(twice.out).toContain("2 records named 'charge', not 1");
  });

  test('the schedules sample declares both schedules, as the reconcile every worker runs creates them', { timeout: 120_000 }, async ({ db, procs }) => {
    const sample = docPage('reference/python-sdk.md').sample('schedules');
    const dir = mkdtempSync(join(tmpdir(), 'ripresa-readme-'));
    try {
      const run = await runSample(procs, dir, 'readme-schedules', sample.code, ['schedules'], { README_DSN: db.url });
      const exit = await run.waitForExit({ timeoutMs: 90_000 });
      expect(exit.code, run.output()).toBe(0);
      const reconciled = lines(run.output('out'), '{').map((l) => JSON.parse(l) as { name: string; status: string });
      expect(reconciled.sort((a, b) => a.name.localeCompare(b.name))).toEqual([
        { name: 'hourly-sync', status: 'created' },
        { name: 'nightly-report', status: 'created' },
      ]);
      const rows = await db.query<Record<string, unknown>>(
        "select name, owner, task, queue, cron is not null as cron, every_ms::int as every_ms, time_zone, payload, missed, overlap from ripresa.schedules where owner = 'billing' order by name",
      );
      expect(rows).toMatchObject([
        { name: 'hourly-sync', owner: 'billing', task: 'report', queue: 'reports', cron: false, every_ms: 3_600_000, missed: 'latest', overlap: 'skip' },
        { name: 'nightly-report', owner: 'billing', task: 'report', queue: 'reports', cron: true, every_ms: null, time_zone: 'Europe/Paris', payload: { kind: 'daily' } },
      ]);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test('the encryption sample stores a payload as the envelope of its current key, never as written', { timeout: 120_000 }, async ({ db, procs }) => {
    const sample = docPage('reference/python-sdk.md').sample('encryption');
    const marker = `README-MARKER-${process.pid}-${Date.now()}`;
    const dir = mkdtempSync(join(tmpdir(), 'ripresa-readme-'));
    try {
      const run = await runSample(procs, dir, 'readme-encryption', sample.code, ['encryption', marker], { README_DSN: db.url });
      const exit = await run.waitForExit({ timeoutMs: 90_000 });
      expect(exit.code, run.output()).toBe(0);
      const { task_id: id } = JSON.parse(lines(run.output('out'), '{').at(-1) ?? '{}') as { task_id: string };
      const row = await db.one<{ payload: unknown; row: string }>('select t.payload, t::text as row from ripresa.tasks t where id = $1', [id]);
      expect(row.payload).toEqual({ encrypted: 'ripresa/1', key: '2026-11', data: expect.stringMatching(/^[A-Za-z0-9+/]+=*$/) });
      expect(row.row).not.toContain(marker);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
