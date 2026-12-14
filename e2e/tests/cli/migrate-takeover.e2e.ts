// Re-review D2b-1 (FD2d): ending the session that holds the migration lock is an administrative
// action, audited before the signal in a transaction of its own. migrate_lock(true) first writes a
// migrate_takeover row naming the holder without signalling it. Only the next
// call ends a holder that a committed row of this session names by pid and backend_start (contract,
// "Upgrades and history (E17)", "The loop", call 2, and "The audit"). A dry run refuses --takeover
// before connecting, since it changes nothing and ends no session.

import pg from 'pg';

import { expect, test } from '../../fixtures/index.ts';
import type { TestDb } from '../../fixtures/index.ts';
import { migrate } from '../../support/migrate.ts';
import { waitUntil } from '../../support/wait.ts';
import { FINISH, bundleFile, releaseBundle, withLoginRoles as migratorLogins } from '../migrations/helpers.ts';
import { withScratch } from '../security/helpers.ts';
import { cli, json } from './helpers.ts';

interface Held {
  readonly client: pg.Client;
  readonly pid: number;
  readonly start: string;
}

/** A session of `url` named `application` that holds the migration lock (both keys). */
async function holder(url: string, application: string, role?: string): Promise<Held> {
  const client = new pg.Client({ connectionString: url, application_name: application });
  client.on('error', () => {});
  await client.connect();
  if (role !== undefined) await client.query("select set_config('role', $1, false)", [role]);
  const row = (await client.query<{ pid: number; start: string }>('select pid, backend_start::text as start from pg_stat_activity where pid = pg_backend_pid()')).rows[0]!;
  expect((await client.query('select status from ripresa.migrate_lock()')).rows).toEqual([{ status: 'acquired' }]);
  return { client, ...row };
}

const seq = async (db: TestDb): Promise<string> => (await db.query<{ seq: string }>('select coalesce(max(seq), 0)::text as seq from ripresa.audit'))[0]!.seq;

/** The audit rows after `after`, each holder's backend_start compared with `start` in SQL. */
async function rowsAfter(query: (text: string, values: unknown[]) => Promise<unknown[]>, after: string, start: string): Promise<unknown[]> {
  return query(
    `select action, actor, details - 'backend_start' - 'caller_pid' - 'caller_backend_start' - 'xact' as details,
            (details ->> 'backend_start')::timestamptz = $2::timestamptz as same_start,
            (details ->> 'caller_pid')::int <> (details ->> 'pid')::int as other_caller, details ? 'xact' as xact
       from ripresa.audit where seq > $1 order by seq`,
    [after, start],
  );
}

test('D2b-1: --takeover with nothing pending audits the takeover (migrate_takeover, naming the holder) before it ends that session', async ({ db, procs }) => {
  const login = decodeURIComponent(new URL(db.directUrl).username);
  const held = await holder(db.directUrl, 'fd2d-held-migrator');
  try {
    const before = await seq(db);
    const run = await cli(procs, db, ['migrate', '--takeover', '--json']);
    expect({ code: run.code, stderr: run.stderr }).toEqual({ code: 0, stderr: '' });
    expect(json<{ result: { lock: unknown } }>(run).result.lock).toEqual({ status: 'taken over', from: held.pid });
    expect(await db.query('select 1 from pg_stat_activity where pid = $1', [held.pid])).toEqual([]);
    expect(await rowsAfter((t, v) => db.query(t, v), before, held.start)).toEqual([
      {
        action: 'migrate_takeover',
        actor: login,
        details: { pid: held.pid, login, application: 'fd2d-held-migrator', state: 'idle', lock: 'migration' },
        same_start: true,
        other_caller: true,
        xact: true,
      },
    ]);
  } finally {
    await held.client.end().catch(() => {});
  }
});

test('D2b-1: a dry run refuses --takeover before connecting (exit 2): the holder lives and the audit has no row', async ({ db, procs }) => {
  const held = await holder(db.directUrl, 'fd2d-held-dry');
  try {
    const before = await seq(db);
    for (const args of [['migrate', '--dry-run', '--takeover'], ['migrate', '--dry-run', '--takeover', '--json']]) {
      const run = await cli(procs, db, args);
      expect({ code: run.code, said: run.stderr.includes('--dry-run with --takeover: a dry run changes nothing and ends no session') }).toEqual({ code: 2, said: true });
    }
    // Refused before connecting: a server that isn't there makes no difference.
    const nowhere = await cli(procs, null, ['migrate', '--dry-run', '--takeover'], { url: 'postgresql://nobody@127.0.0.1:1/nothing' });
    expect(nowhere.code).toBe(2);
    expect(await db.query('select 1 as there from pg_stat_activity where pid = $1', [held.pid])).toEqual([{ there: 1 }]);
    expect(await db.query('select action from ripresa.audit where seq > $1', [before])).toEqual([]);
  } finally {
    await held.client.end().catch(() => {});
  }
});

test('D2b-1: a takeover through --role names the member login, and the stuck session of that login it ends', async ({ procs }) => {
  await withScratch(async (scratch) => {
    await scratch.install();
    const admin = await scratch.session();
    const migration = { version: 2, name: 'noop', steps: [FINISH] };
    const sum = (await admin.query<{ sum: string }>('select ripresa.migration_checksum($1::jsonb) as sum', [JSON.stringify(migration)])).rows[0]!.sum;
    const bundle = releaseBundle();
    bundle.migrations.push({ ...migration, checksum: sum });
    const file = bundleFile(bundle);
    try {
      await migratorLogins(scratch, ['member'], async ({ member }) => {
        await admin.query(`grant "${scratch.owner}" to "${member!.name}"`);
        const held = await holder(member!.url, 'fd2d-member-stuck', scratch.owner);
        try {
          const before = (await admin.query<{ seq: string }>('select coalesce(max(seq), 0)::text as seq from ripresa.audit')).rows[0]!.seq;
          const run = await cli(procs, null, ['migrate', '--role', scratch.owner, '--takeover'], { url: member!.url, env: { RIPRESA_BUNDLE: file.path } });
          expect({ code: run.code, stderr: run.stderr }).toEqual({ code: 0, stderr: '' });
          expect(run.stdout).toContain(`\ntaking the migration lock over from session ${held.pid}: audited (migrate_takeover) before it is ended\n`);
          expect(run.stdout).toContain(`\nending session ${held.pid} of this login role, which holds the migration lock with its role set to the owner\n`);
          expect((await admin.query('select 1 from pg_stat_activity where pid = $1', [held.pid])).rows).toEqual([]);
          const rows = await rowsAfter(async (t, v) => (await admin.query(t, v)).rows, before, held.start);
          expect(rows[0]).toEqual({
            action: 'migrate_takeover',
            actor: member!.name,
            // pg_stat_activity shows the owner no start or state of another login's session: the
            // row names its pid and login, and the client ends it only if it started before its
            // takeover answer.
            details: { pid: held.pid, login: member!.name, application: 'fd2d-member-stuck', state: null, lock: 'migration' },
            same_start: null,
            other_caller: true,
            xact: true,
          });
          // Then the migration's own rows, every one the member's.
          expect((await admin.query<{ actor: string }>('select distinct actor from ripresa.audit where seq > $1', [before])).rows).toEqual([{ actor: member!.name }]);
        } finally {
          await held.client.end().catch(() => {});
        }
      });
    } finally {
      file.cleanup();
    }
  });
});

/** migrate_lock(true) on `s`: status and pid. */
async function lock(s: pg.Client): Promise<{ status: string; pid: number | null }> {
  return (await s.query<{ status: string; pid: number | null }>('select status, pid from ripresa.migrate_lock(true)')).rows[0]!;
}

async function alive(db: TestDb, pid: number): Promise<boolean> {
  return (await db.query('select 1 from pg_stat_activity where pid = $1', [pid])).length > 0;
}

test('D2b-1: migrate_lock(true) signals only a holder a committed takeover row of this session names by pid and backend_start: not in the call that writes it, not in that call\'s transaction, not one whose start differs', async ({ db }) => {
  const held = await holder(db.directUrl, 'fd2d-engine-held');
  const s = await db.session();
  try {
    const count = async (): Promise<number> => (await db.query<{ n: number }>("select count(*)::int as n from ripresa.audit where action = 'migrate_takeover'"))[0]!.n;
    // A row naming the holder's pid with another backend_start (a pid another session reused) counts for nothing.
    expect(await lock(s)).toEqual({ status: 'takeover', pid: held.pid });
    await db.query(`update ripresa.audit set details = details || '{"backend_start":"2000-01-01T00:00:00Z"}'
                     where action = 'migrate_takeover'`);
    expect(await count()).toBe(1);
    // In one transaction: the first call writes the row and signals nothing; a second sees it in progress and signals nothing either.
    await s.query('begin');
    expect(await lock(s)).toEqual({ status: 'takeover', pid: held.pid });
    expect(await lock(s)).toEqual({ status: 'takeover', pid: held.pid });
    await s.query('rollback');
    expect({ alive: await alive(db, held.pid), rows: await count() }).toEqual({ alive: true, rows: 1 });
    // In autocommit: the first call commits the row and signals nothing, the next one ends the holder.
    expect(await lock(s)).toEqual({ status: 'takeover', pid: held.pid });
    expect({ alive: await alive(db, held.pid), rows: await count() }).toEqual({ alive: true, rows: 2 });
    expect(await lock(s)).toEqual({ status: 'taken over', pid: held.pid });
    expect({ alive: await alive(db, held.pid), rows: await count() }).toEqual({ alive: false, rows: 2 });
    expect((await s.query('select ripresa.migrate_unlock() as u')).rows).toEqual([{ u: 'released' }]);
  } finally {
    await held.client.end().catch(() => {});
  }
});

// Force the second call to stop between identifying a holder and acting on the committed intent.
async function duringLookup(db: TestDb, caller: pg.Client, change: (blocker: pg.Client) => Promise<void>) {
  const blocker = await db.session();
  const { pid } = (await caller.query<{ pid: number }>('select pg_backend_pid() as pid')).rows[0]!;
  await blocker.query('begin; lock table ripresa.audit in access exclusive mode');
  const pending = lock(caller);
  try {
    await waitUntil(async () => (await db.query(
      "select 1 from pg_locks where pid = $1 and relation = 'ripresa.audit'::regclass and not granted", [pid],
    )).length > 0 || undefined, 'migrate_lock never waited on the audit table');
    await change(blocker);
  } finally {
    await blocker.query('rollback');
  }
  return pending;
}

for (const changedHands of [false, true]) {
  test(`FD2e: a pooled session unlocks during the audit lookup and the key ${changedHands ? 'changes hands' : 'is free'}`, async ({ db }) => {
    const held = await holder(db.directUrl, 'pooled-owner');
    const caller = await db.session();
    try {
      expect(await lock(caller)).toEqual({ status: 'takeover', pid: held.pid });
      const replacement = await db.session();
      const { pid } = (await replacement.query<{ pid: number }>('select pg_backend_pid() as pid')).rows[0]!;
      const answer = await duringLookup(db, caller, async () => {
        await held.client.query('select ripresa.migrate_unlock()');
        if (changedHands) {
          // Still the same session, still holding an advisory key, but the wrong one.
          await held.client.query('select pg_advisory_lock(ripresa.lock_space(), 71)');
          await replacement.query('select pg_advisory_lock(ripresa.lock_space(), 70)');
        }
      });
      expect({ answer, alive: await alive(db, held.pid) }).toEqual({
        answer: changedHands ? { status: 'takeover', pid } : { status: 'acquired', pid: null }, alive: true,
      });
      if (!changedHands) {
        await caller.query('select ripresa.migrate_unlock()');
        expect((await held.client.query('select status from ripresa.migrate_lock()')).rows).toEqual([{ status: 'acquired' }]);
      }
    } finally {
      await held.client.end().catch(() => {});
    }
  });
}

test('FD2e: a takeover intent ages past 60 seconds while the second call waits for the audit table', async ({ db }) => {
  const held = await holder(db.directUrl, 'still-busy');
  const caller = await db.session();
  try {
    // Age the first intent on the test clock, then let database time cross the boundary under lock.
    await caller.query("select set_config('ripresa.fake_now', (clock_timestamp() - interval '58 seconds')::text, false)");
    expect(await lock(caller)).toEqual({ status: 'takeover', pid: held.pid });
    await caller.query('reset ripresa.fake_now');
    const answer = await duringLookup(db, caller, async (blocker) => {
      const { rows } = await blocker.query(`
        select a.at + interval '60 seconds' > s.query_start as fresh_at_start,
               pg_sleep_until(a.at + interval '60 seconds') from ripresa.audit a, pg_stat_activity s
         where a.action = 'migrate_takeover' and s.pid = (a.details ->> 'caller_pid')::int`);
      expect(rows[0].fresh_at_start).toBe(true);
    });
    expect({ answer, alive: await alive(db, held.pid) }).toEqual({ answer: { status: 'takeover', pid: held.pid }, alive: true });
    expect(await db.query("select seq from ripresa.audit where action = 'migrate_takeover'")).toHaveLength(2);
    expect(await lock(caller)).toEqual({ status: 'taken over', pid: held.pid });
  } finally {
    await held.client.end().catch(() => {});
  }
});

test('FD2e: a matching login and reused caller PID cannot authorize another backend to take over', async ({ db }) => {
  const held = await holder(db.directUrl, 'caller-reuse');
  const caller = await db.session();
  try {
    expect(await lock(caller)).toEqual({ status: 'takeover', pid: held.pid });
    await db.query(`update ripresa.audit set details = details || '{"caller_backend_start":"2000-01-01T00:00:00Z"}'
                     where action = 'migrate_takeover'`);
    expect(await lock(caller)).toEqual({ status: 'takeover', pid: held.pid });
    expect(await db.query(`select (details ->> 'caller_backend_start')::timestamptz = s.backend_start as matches
      from ripresa.audit a join pg_stat_activity s on s.pid = (a.details ->> 'caller_pid')::int
      where action = 'migrate_takeover' order by seq`)).toEqual([{ matches: false }, { matches: true }]);
    expect(await alive(db, held.pid)).toBe(true);
  } finally {
    await held.client.end().catch(() => {});
  }
});

for (const client of ['CLI', 'Python', 'reference']) {
  test(`FD2e: ${client} rechecks the exact key after an own-login handoff`, { timeout: 90_000 }, async ({ procs, python }) => {
    await withScratch(async (scratch) => {
      await scratch.install();
      const admin = await scratch.session();
      // Delay only the reply to the client, after the real migrate_lock has decided to hand off.
      const owner = await scratch.session(true);
      await owner.query(`
        alter function ripresa.migrate_lock(boolean) rename to real_migrate_lock;
        create function ripresa.migrate_lock(p_takeover boolean default false)
        returns table (status text, pid int, holder name, application text, since timestamptz, state text, query text, advice text)
        language plpgsql as $$
        begin
          select * into status, pid, holder, application, since, state, query, advice from ripresa.real_migrate_lock(p_takeover);
          if status = 'held by your login role' then perform pg_advisory_xact_lock(818946); end if;
          return next;
        end $$`);
      await migratorLogins(scratch, ['member'], async ({ member }) => {
        await admin.query(`grant "${scratch.owner}" to "${member!.name}"`);
        const url = member!.url;
        const held = await holder(url, 'pooled-member', scratch.owner);
        await admin.query('select pg_advisory_lock(818946)');
        try {
          const run = client === 'CLI'
            ? cli(procs, null, ['migrate', '--role', scratch.owner, '--takeover', '--json'], { url })
            : client === 'Python'
              ? python.run('migrator.py', ['--options', JSON.stringify({ role: scratch.owner, takeover: true })], { env: { RIPRESA_DSN: url } })
              : migrate({ url, role: scratch.owner, bundle: JSON.stringify(releaseBundle()), takeover: true }).then(() => ({ code: 0, stdout: '' }));
          await waitUntil(async () => (await admin.query(`
            select 1 from pg_locks where locktype = 'advisory' and objid = 818946 and not granted
              and database = (select oid from pg_database where datname = current_database())`)).rowCount || undefined,
          'the client never reached the own-login handoff', { timeoutMs: 20_000 });
          await held.client.query('select ripresa.migrate_unlock(); select pg_advisory_lock(ripresa.lock_space(), 72)');
          await admin.query('select pg_advisory_unlock(818946)');
          const result = await run;
          expect(result.code, result.stdout).toBe(0);
          expect((await admin.query('select pid from pg_stat_activity where pid = $1', [held.pid])).rows).toEqual([{ pid: held.pid }]);
          if (client === 'CLI') expect(JSON.parse(result.stdout).result.lock).toEqual({ status: 'acquired', from: null });
          expect((await admin.query(`select details ->> 'caller_backend_start' is not null as recorded
            from ripresa.audit where action = 'migrate_takeover'`)).rows).toEqual([{ recorded: true }]);
        } finally {
          await admin.query('select pg_advisory_unlock_all()');
          await held.client.end().catch(() => {});
        }
      });
    });
  });
}

test('FD2e: each key needs its own committed intent, using the test clock when set', async ({ db }) => {
  const first = await holder(db.directUrl, 'first-key');
  const second = await db.session();
  const caller = await db.session();
  try {
    await first.client.query('select pg_advisory_unlock(ripresa.lock_space(), 71)');
    const { pid } = (await second.query<{ pid: number }>('select pg_backend_pid() as pid, pg_advisory_lock(ripresa.lock_space(), 71)')).rows[0]!;
    await caller.query("set ripresa.fake_now = '2001-02-03T04:05:06Z'");
    expect(await lock(caller)).toEqual({ status: 'takeover', pid: first.pid });
    expect(await lock(caller)).toEqual({ status: 'takeover', pid });
    expect([await alive(db, first.pid), await alive(db, pid)]).toEqual([false, true]);
    // Even a sparse takeover history uses the three-key C-collation index without sorting.
    await caller.query('begin; set local enable_seqscan = off');
    const plan = await caller.query(`explain (costs off) select seq from ripresa.audit
      where action = 'migrate_takeover' and actor collate "C" = session_user::text and details ->> 'caller_pid' = pg_backend_pid()::text
        and details ->> 'pid' = $1 order by seq desc limit 1`, [String(pid)]);
    await caller.query('commit');
    const planText = plan.rows.map((r: { 'QUERY PLAN': string }) => r['QUERY PLAN']).join('\n');
    const condLine = planText.split('\n').find((l) => l.includes('Index Cond:')) ?? '';
    expect(planText).toContain('audit_migrate_takeover');
    expect(planText).not.toContain('Sort');
    expect(condLine).toContain('actor');
    expect(condLine).toContain("'caller_pid'");
    expect(condLine).toContain("'pid'");
    await caller.query("set ripresa.fake_now = '2001-02-03T04:06:07Z'");
    expect(await lock(caller)).toEqual({ status: 'takeover', pid });
    expect(await alive(db, pid)).toBe(true);
    expect(await lock(caller)).toEqual({ status: 'taken over', pid });
    expect((await db.query("select details ->> 'lock' as key from ripresa.audit where action = 'migrate_takeover' order by seq"))
      .map((r) => r.key)).toEqual(['migration', 'maintenance', 'maintenance']);
  } finally {
    await first.client.end().catch(() => {});
  }
});
