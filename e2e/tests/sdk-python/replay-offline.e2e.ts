// The offline replay, `python -m ripresa replay` (docs/design/versioning.md, section 2.4, "Replay"):
// histories a worker recorded under the old code (e2e/workers/python/versioning.py, deploy "old"),
// exported in format 1 (export_histories.py, the engine's export_page in one REPEATABLE READ READ ONLY
// transaction), replayed by the new code with no engine connection (RIPRESA_DSN points nowhere). Each
// status of the report, the end line's counts checked (a task whose lines don't match is skipped),
// --task, --fail-on, --workers, --json and the text form, and the exit statuses.

import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { expect, test } from '../../fixtures/index.ts';
import type { TestDb } from '../../fixtures/index.ts';
import { enqueue, taskState } from './support.ts';

const Q = 'versioning';
const NOWHERE = 'postgresql://replay@127.0.0.1:9/nowhere';

type Line = Record<string, unknown> & { task_id: string; status: string };

async function settled(db: TestDb, id: string, state: string): Promise<void> {
  await expect.poll(() => taskState(db, id), { timeout: 20_000 }).toBe(state);
}

test.describe('python sdk: the offline replay (E11)', () => {
  test('each status of the report against exported histories, with no engine connection', { timeout: 180_000 }, async ({ db, python }) => {
    const dir = mkdtempSync(join(tmpdir(), 'ripresa-replay-'));
    try {
      const worker = await python.spawn('versioning.py', ['worker', 'old'], { name: 'deploy-old', ready: /ripresa\.worker: worker \S+ started/ });
      const checkout = await enqueue(db, Q, 'checkout', {});
      const reorder = await enqueue(db, Q, 'reorder', {});
      const boom = await enqueue(db, Q, 'boom', {});
      const undecodable = await enqueue(db, Q, 'echo', { $codec: 'zz/9', data: 's3cr3t' });
      const finished = await enqueue(db, Q, 'job', {}, { handler_version: 1 });
      const unserved = await enqueue(db, Q, 'job', {}, { handler_version: 3 });
      for (const id of [checkout, reorder, boom]) await settled(db, id, 'waiting');
      await settled(db, undecodable, 'quarantined');
      await settled(db, finished, 'succeeded');
      expect((await worker.terminate({ timeoutMs: 30_000 })).forced).toBe(false);

      const file = join(dir, 'histories.jsonl');
      const exported = await python.run('export_histories.py', [file, JSON.stringify({ queue: Q, which: 'all' })], { name: 'export' });
      expect(exported.code, exported.process.output()).toBe(0);

      const replay = async (args: string[], name: string): Promise<{ code: number | null; lines: Line[]; out: string }> => {
        const done = await python.run('replay_cli.py', ['--app', 'versioning:app', ...args], {
          name, env: { RIPRESA_DSN: NOWHERE, FX_URL: NOWHERE, RIPRESA_E2E_DEPLOY: 'new' },
        });
        const out = done.stdout.trim();
        const lines = args.includes('--json') ? out.split('\n').map((l) => JSON.parse(l) as Line) : [];
        return { code: done.code, lines, out };
      };

      const all = await replay(['--histories', file, '--json'], 'replay');
      expect(all.code, all.out).toBe(1); // something diverged
      const of = (id: string): Line | undefined => all.lines.find((l) => l.task_id === id);
      expect(of(checkout)).toMatchObject({ task: 'checkout', version: 1, state: 'waiting', status: 'compatible', ended: 'history_end', seq: 2 });
      expect(of(reorder)).toMatchObject({
        status: 'diverged', seq: 0, replayed: { kind: 'step', name: 'b' }, recorded: { kind: 'step', name: 'a' },
        message: "replay diverged at seq 0: the code ran step 'b', the history has step 'a' there",
      });
      expect(of(boom)).toMatchObject({ status: 'raised', error_type: 'builtins.ValueError', history_left: 1 });
      expect(of(undecodable)).toMatchObject({ status: 'undecodable', message: "can't decode the payload: payload: written by codec 'zz/9', which this SDK doesn't have" });
      expect(of(finished)).toMatchObject({ state: 'succeeded', status: 'compatible', ended: 'returned' });
      expect(of(unserved)).toMatchObject({ version: 3, status: 'unserved' });
      expect(all.out).not.toContain('s3cr3t');
      const summary = all.lines.at(-1);
      expect(summary).toMatchObject({
        type: 'summary', tasks: 6, snapshot: 'whole',
        statuses: { compatible: 2, diverged: 1, undecodable: 1, raised: 1, unserved: 1, skipped: 0 },
      });

      // The text form names the difference; the exit status is the same.
      const text = await replay(['--histories', file], 'replay-text');
      expect(text.code).toBe(1);
      expect(text.out).toContain(`${reorder}  reorder v1  diverged: at seq 0 the code ran step 'b'; the history has step 'a'`);
      expect(text.out).toContain('6 tasks: compatible 2, diverged 1, undecodable 1, raised 1, unserved 1, skipped 0');

      // Several processes, tasks dealt in turn: the same report.
      const parallel = await replay(['--histories', file, '--json', '--workers', '2'], 'replay-workers');
      expect(parallel.code).toBe(1);
      expect(parallel.lines).toEqual(all.lines);

      // --task: only those tasks; nothing diverged, so 0, unless --fail-on names a status that came.
      expect((await replay(['--histories', file, '--task', 'checkout', '--task', 'job'], 'replay-task')).code).toBe(0);
      expect((await replay(['--histories', file, '--task', 'checkout', '--task', 'job', '--fail-on', 'unserved'], 'replay-fail-on')).code).toBe(1);
      expect((await replay(['--histories', file, '--task', 'boom', '--fail-on', 'raised'], 'replay-raised')).code).toBe(1);
      expect((await replay(['--histories', file, '--task', 'boom'], 'replay-raised-ok')).code).toBe(0);

      // A task whose lines don't match its end line's counts (a line lost) is skipped, not replayed.
      const cut = join(dir, 'cut.jsonl');
      const kept = readFileSync(file, 'utf8').split('\n').filter((l) => {
        if (l === '') return false;
        const line = JSON.parse(l) as { type: string; task_id?: string; seq?: number };
        return !(line.type === 'checkpoint' && line.task_id === checkout && line.seq === 1);
      });
      writeFileSync(cut, `${kept.join('\n')}\n`);
      const skipped = await replay(['--histories', cut, '--json', '--task', 'checkout'], 'replay-cut');
      expect(skipped.code).toBe(0);
      expect(skipped.lines.find((l) => l.task_id === checkout)).toMatchObject({
        status: 'skipped', why: 'its end line counts 1 attempts, 2 checkpoints and 0 children\'s rows, the file has 1, 1 and 0',
      });
      // A file cut short: the last task has no end line.
      const short = join(dir, 'short.jsonl');
      const whole = readFileSync(file, 'utf8').split('\n').filter((l) => l !== '');
      const withoutEnd = whole.filter((l) => {
        const line = JSON.parse(l) as { type: string; task_id?: string };
        return !(line.type === 'end' && line.task_id === checkout);
      });
      writeFileSync(short, `${withoutEnd.join('\n')}\n`);
      const shortened = await replay(['--histories', short, '--json', '--task', 'checkout'], 'replay-short');
      expect(shortened.lines.find((l) => l.task_id === checkout)).toMatchObject({ status: 'skipped', why: 'its lines end without its end line' });

      // A format it doesn't know, and a file it can't read: 2.
      const future = join(dir, 'future.jsonl');
      writeFileSync(future, `${JSON.stringify({ type: 'export', format: 2 })}\n`);
      expect((await replay(['--histories', future], 'replay-format')).code).toBe(2);
      expect((await replay(['--histories', join(dir, 'missing.jsonl')], 'replay-missing')).code).toBe(2);
      expect((await replay(['--histories', file, '--workers', '0'], 'replay-usage')).code).toBe(2);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
