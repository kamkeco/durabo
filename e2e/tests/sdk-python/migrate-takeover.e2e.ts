// Re-review D2b-1 (FD2d) in the Python SDK: migrate(takeover=True) follows call 2's takeover answer,
// which audits the takeover (migrate_takeover) before any signal, and calls again; a dry run with
// takeover is refused before connecting, as a bad lock_wait is (ValueProfileError), and
// python -m ripresa migrate --dry-run --takeover exits 2 (usage).

import pg from 'pg';

import { expect, test } from '../../fixtures/index.ts';
import type { PythonScripts } from '../../fixtures/python.ts';
import { FINISH, bundleFile, bundleWith } from '../migrations/helpers.ts';

type Out = Record<string, unknown>;

async function migrator(python: PythonScripts, url: string, args: string[]): Promise<{ code: number | null; out: Out; log: string }> {
  const run = await python.run('migrator.py', args, { env: { RIPRESA_DSN: url }, timeoutMs: 150_000 });
  return { code: run.code, out: JSON.parse(run.stdout.trim().split('\n').at(-1) || '{}') as Out, log: run.process.output() };
}

test.describe('python sdk: migrate takeover audit (FD2d)', () => {
  test('D2b-1: takeover writes migrate_takeover, naming the holder, before it ends it; a dry run with takeover is refused before connecting', { timeout: 180_000 }, async ({ db, python }) => {
    const login = decodeURIComponent(new URL(db.directUrl).username);
    const file = bundleFile(await bundleWith(db, [{ name: 'noop', steps: [FINISH] }]));
    const stuck = new pg.Client({ connectionString: db.directUrl, application_name: 'fd2d-py-stuck' });
    stuck.on('error', () => {});
    await stuck.connect();
    try {
      const { pid } = (await stuck.query<{ pid: number }>('select pg_backend_pid() as pid')).rows[0]!;
      expect((await stuck.query('select status from ripresa.migrate_lock()')).rows).toEqual([{ status: 'acquired' }]);
      const before = (await db.query<{ seq: string }>('select coalesce(max(seq), 0)::text as seq from ripresa.audit'))[0]!.seq;
      // Refused before connecting: the same with a server that isn't there.
      for (const url of [db.directUrl, 'postgresql://nobody@127.0.0.1:1/nothing']) {
        const dry = await migrator(python, url, ['--options', JSON.stringify({ bundle: file.path, takeover: true, dry_run: true })]);
        expect({ code: dry.code, error: dry.out.error, message: dry.out.message }).toEqual({
          code: 1,
          error: 'ValueProfileError',
          message: expect.stringContaining('a dry run changes nothing and ends no session'),
        });
      }
      const cli = await python.run('migrator.py', ['--cli', 'migrate', '--dry-run', '--takeover', '--bundle', file.path], { env: { RIPRESA_DSN: db.directUrl }, timeoutMs: 60_000 });
      expect({ code: cli.code, said: cli.process.output().includes('--dry-run with --takeover: a dry run changes nothing and ends no session') }).toEqual({ code: 2, said: true });
      expect(await db.query('select 1 as there from pg_stat_activity where pid = $1', [pid])).toEqual([{ there: 1 }]);
      expect(await db.query('select action from ripresa.audit where seq > $1', [before])).toEqual([]);

      const taken = await migrator(python, db.directUrl, ['--options', JSON.stringify({ bundle: file.path, takeover: true })]);
      expect(taken.out).toMatchObject({ schema_version: 2 });
      expect(taken.log).toContain(`taking the migration lock over from session ${pid}: audited (migrate_takeover) before it is ended`);
      expect(taken.log).toContain(`took the migration lock over from session ${pid}`);
      expect(await db.query('select 1 from pg_stat_activity where pid = $1', [pid])).toEqual([]);
      expect(await db.query("select action, actor, details ->> 'pid' as pid, details ->> 'application' as application, details ->> 'lock' as lock from ripresa.audit where seq > $1 and action = 'migrate_takeover'", [before])).toEqual([
        { action: 'migrate_takeover', actor: login, pid: String(pid), application: 'fd2d-py-stuck', lock: 'migration' },
      ]);
    } finally {
      await stuck.end().catch(() => {});
      file.cleanup();
    }
  });
});

for (const api of ['sync', 'async']) {
  test(`FD2e: ${api} dry run refuses takeover before a virtual clock can connect`, async ({ python }) => {
    const run = await migrator(python, 'postgresql://nobody@127.0.0.1:1/nothing', [
      '--virtual-clock', ...(api === 'async' ? ['--async'] : []), '--options', JSON.stringify({ dry_run: true, takeover: true }),
    ]);
    expect({ code: run.code, error: run.out.error, message: run.out.message }, run.log).toEqual({
      code: 1, error: 'ValueProfileError', message: expect.stringContaining('a dry run changes nothing and ends no session'),
    });
  });
}

test('FD2e: lock_wait=0 permits one takeover request and leaves the live holder alone', async ({ db, python }) => {
  const holder = new pg.Client({ connectionString: db.directUrl });
  holder.on('error', () => {});
  await holder.connect();
  try {
    const { pid } = (await holder.query<{ pid: number }>('select pg_backend_pid() as pid from ripresa.migrate_lock()')).rows[0]!;
    const run = await migrator(python, db.directUrl, ['--options', JSON.stringify({ takeover: true, lock_wait: 0 })]);
    const alive = await db.query('select pid from pg_stat_activity where pid = $1', [pid]);
    expect({ code: run.code, error: run.out.error, sqlstate: run.out.sqlstate, pid: run.out.pid, alive }).toEqual({
      code: 1, error: 'MigrationLockHeld', sqlstate: '55P03', pid, alive: [{ pid }],
    });
    expect(await db.query("select action from ripresa.audit where action = 'migrate_takeover'")).toHaveLength(1);
  } finally {
    await holder.end().catch(() => {});
  }
});
