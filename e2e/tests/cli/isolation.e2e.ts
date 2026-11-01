// Every session the CLI opens runs at READ COMMITTED, whatever the database's default or the URL's
// own `options` say (STATUS, "SDKs run their own engine connections at READ COMMITTED"; CLI slice
// 4, item 10): its reads, its administrative calls and migrate's session, on a database whose
// default is SERIALIZABLE, where every command still works. Each CLI transaction records the level
// it runs at: hello, which every command but migrate calls first, through a wrapper, and a step of
// migrate's. At 1887f27 each ran at the database's default.

import { expect, test } from '../../fixtures/index.ts';
import { FINISH, bundleFile, bundleWith } from '../migrations/helpers.ts';
import type { Step } from '../migrations/helpers.ts';
import { quoteIdent } from '../security/helpers.ts';
import { claim, cli, enqueue, WORKER_ID } from './helpers.ts';

const RECORD = "insert into public.seen select current_setting('application_name'), current_setting('transaction_isolation'), current_setting('default_transaction_isolation')";

test('every session of the CLI runs at READ COMMITTED on a database whose default is SERIALIZABLE, over the URL\'s options and PGOPTIONS, and every command works there', { timeout: 180_000 }, async ({ db, procs }) => {
  await db.query('create table public.seen (app text, level text, dflt text)');
  await db.query('alter function ripresa_v1.hello(int, jsonb) rename to hello_seen');
  await db.query('alter function ripresa_v1.hello_seen(int, jsonb) set schema public');
  await db.query(`create function ripresa_v1.hello(p_protocol int, p_client jsonb default '{}')
    returns table (min int, max int, source_hash text, test_install boolean) language sql volatile
    as $$ ${RECORD}; select * from public.hello_seen(p_protocol, p_client) $$`);
  await db.query(`select ripresa_v1.register_worker($1, $2)`, [
    WORKER_ID, JSON.stringify({ queues: ['qa'], capabilities: [{ task: 'job', version: 1 }], sdk: 'e2e', host: 'test-host', pid: 4242 }),
  ]);
  const ready = await enqueue(db, 'qa', 'job', 3);
  const [running] = (await claim(db, 'qa', 'job', 1)).map((l) => l.task_id);
  await db.query(`select * from ripresa_v1.put_schedule('nightly', '{"cron": "0 3 * * *", "time_zone": "UTC", "queue": "qa", "task": "report"}')`);
  await db.query(`alter database ${quoteIdent(db.name)} set default_transaction_isolation = 'serializable'`);
  const step: Step = { kind: 'tx', statement: RECORD, locks: 'RowExclusiveLock', lock_budget_ms: 0, timeout_ms: 60_000 };
  const file = bundleFile(await bundleWith(db, [{ name: 'records its level', steps: [step, FINISH] }]));
  const cancelled = ready.find((id) => id !== running) as string;
  const withOptions = `${db.directUrl}${db.directUrl.includes('?') ? '&' : '?'}options=${encodeURIComponent('-c default_transaction_isolation=repeatable\\ read')}`;
  try {
    const runs: Array<{ args: string[]; code: number; url?: string; env?: Record<string, string> }> = [
      { args: ['doctor', '--json'], code: 0 },
      { args: ['status'], code: 0 },
      { args: ['status', '--json'], code: 0, url: withOptions },
      { args: ['queues'], code: 0, env: { PGOPTIONS: '-c default_transaction_isolation=serializable' } },
      { args: ['workers'], code: 0 },
      { args: ['tasks', 'list'], code: 0 },
      { args: ['tasks', 'show', running as string], code: 0 },
      { args: ['tasks', 'cancel', cancelled, '--reason', 'isolation'], code: 0 },
      { args: ['tasks', 'resume', cancelled], code: 0 },
      { args: ['schedules'], code: 0 },
      { args: ['schedules', 'show', 'nightly'], code: 0 },
      { args: ['schedules', 'pause', 'nightly'], code: 0 },
      { args: ['schedules', 'resume', 'nightly'], code: 0 },
      { args: ['schedules', 'preview', 'nightly', '--count', '2'], code: 0 },
      { args: ['version'], code: 0 },
      { args: ['migrate', '--dry-run'], code: 0, env: { RIPRESA_BUNDLE: file.path } },
      { args: ['migrate'], code: 0, env: { RIPRESA_BUNDLE: file.path } },
    ];
    for (const run of runs) {
      const done = await cli(procs, db, run.args, { ...(run.url === undefined ? {} : { url: run.url }), env: { ...run.env } });
      expect({ args: run.args, code: done.code, stderr: done.stderr }).toEqual({ args: run.args, code: run.code, stderr: '' });
    }
  } finally {
    file.cleanup();
  }
  const seen = await db.query<{ app: string; level: string; dflt: string; n: number }>('select app, level, dflt, count(*)::int as n from public.seen group by 1, 2, 3 order by 1, 2, 3');
  expect(seen.map(({ n: _, ...row }) => row)).toEqual([
    { app: 'ripresa-cli', level: 'read committed', dflt: 'read committed' },
    { app: 'ripresa-migrate', level: 'read committed', dflt: 'read committed' },
  ]);
  // hello ran on the main session of every command but migrate (the two status runs included).
  expect(seen[0]?.n).toBeGreaterThanOrEqual(14);
  expect(await db.query('select max(version)::int as v from ripresa.migrations')).toEqual([{ v: 2 }]);
});
