// The checkpoint writers' rule of scripts/check-sql.sh (E11, design docs/design/versioning.md
// section 2.1; contract section "Changing workflow code (E11)", "Patches"): only the functions on
// the writers' list in scripts/check-sql.allow insert into durabo.checkpoints, since patched's
// conflict guard rests on every writer taking the task row lock before it inserts. The engine's
// own writers are listed (security/check-sql.e2e.ts's positive control passes); the unlisted ones
// are planted in the test's database and in a temporary directory, never in the repository.

import { execFile } from 'node:child_process';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { promisify } from 'node:util';

import { REPO_ROOT } from '../../fixtures/db.ts';
import { expect, test } from '../../fixtures/index.ts';

const run = promisify(execFile);

async function checkSql(args: string[]): Promise<{ code: number; out: string }> {
  try {
    const { stdout, stderr } = await run('bash', [join(REPO_ROOT, 'scripts', 'check-sql.sh'), ...args], { timeout: 120_000 });
    return { code: 0, out: `${stdout}${stderr}` };
  } catch (error) {
    const e = error as { code?: number | string; stdout?: string; stderr?: string };
    return { code: typeof e.code === 'number' ? e.code : -1, out: `${e.stdout ?? ''}${e.stderr ?? ''}` };
  }
}

const COLUMNS = '(task_id, seq, kind, name, value, epoch, created_at)';
const ROW = "(p, 0, 'step', 'x', '{}', 1, durabo.now())";

test('check-sql refuses an insert into durabo.checkpoints outside the listed writers, in any form', { timeout: 180_000 }, async ({ db }) => {
  const plant = [
    `create function durabo.evil_writer(p uuid) returns void language plpgsql as $$
       begin insert into durabo.checkpoints ${COLUMNS} values ${ROW}; end $$`,
    `create function durabo_v1.evil_cte(p uuid) returns int language sql security definer
       set search_path = pg_catalog, durabo, pg_temp as $$
       with w as (insert into durabo.checkpoints ${COLUMNS} values ${ROW} returning 1) select count(*)::int from w $$`,
    `create function durabo.evil_unqualified(p uuid) returns void language plpgsql set search_path = durabo, pg_catalog as $$
       begin insert into checkpoints ${COLUMNS} values ${ROW}; end $$`,
    `create function durabo.evil_merge(p uuid) returns void language plpgsql as $$
       begin
         merge into durabo.checkpoints as c using (select p as id) as s on c.task_id = s.id and c.seq = 0
         when not matched then insert ${COLUMNS} values (s.id, 0, 'step', 'x', '{}', 1, durabo.now());
       end $$`,
    // Reading checkpoints, deleting them and writing other tables are no writer's business.
    `create function durabo.safe_reader(p uuid) returns bigint language plpgsql as $$
       declare v bigint;
       begin
         select count(*) into v from durabo.checkpoints as c where c.task_id = p;
         delete from durabo.checkpoints as c where c.task_id = p and c.seq > 1000000;
         insert into durabo.audit (id, at, actor, action, details) values (durabo.uuidv7(), durabo.now(), session_user, 'x', '{}');
         return v;
       end $$`,
  ];
  for (const [i, sql] of plant.entries()) {
    await db.query(sql).catch((error: Error) => {
      throw new Error(`planting statement ${i}: ${error.message}`);
    });
  }
  const dir = await mkdtemp(join(tmpdir(), 'durabo-check-writers-'));
  try {
    // An install statement writes no checkpoint either.
    await writeFile(
      join(dir, '999_planted.sql'),
      `do $$ begin insert into durabo.checkpoints ${COLUMNS} select t.id, 0, 'step', 'x', '{}', 1, durabo.now() from durabo.tasks as t; end $$;\n`,
    );
    const result = await checkSql(['--url', db.directUrl, '--sql-dir', dir]);
    const writers = result.out
      .split('\n')
      .map((line) => /^check-sql: writer (.+?): /.exec(line)?.[1])
      .filter((w): w is string => w !== undefined);
    expect(writers.sort()).toEqual(
      [
        '999_planted.sql line 1',
        'durabo.evil_merge(uuid)',
        'durabo.evil_unqualified(uuid)',
        'durabo.evil_writer(uuid)',
        'durabo_v1.evil_cte(uuid)',
      ].sort(),
    );
    expect(result.out).toContain("isn't on the checkpoint writers' list (scripts/check-sql.allow)");
    expect(result.code).toBe(1);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});
