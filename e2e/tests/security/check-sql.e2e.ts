// scripts/check-sql.sh (E20): passes on the engine, and catches dynamic SQL built from inputs, a
// public function that doesn't run as the owner with a fixed search_path, and grants to PUBLIC.
// The bad functions are planted in the test's own database, never in the repository.

import { execFile } from 'node:child_process';
import { join } from 'node:path';
import { promisify } from 'node:util';

import { REPO_ROOT } from '../../fixtures/db.ts';
import { expect, test } from '../../fixtures/index.ts';

const run = promisify(execFile);
const SCRIPT = join(REPO_ROOT, 'scripts', 'check-sql.sh');

async function checkSql(args: string[]): Promise<{ code: number; out: string }> {
  try {
    const { stdout, stderr } = await run('bash', [SCRIPT, ...args], { timeout: 120_000 });
    return { code: 0, out: `${stdout}${stderr}` };
  } catch (error) {
    const e = error as { code?: number | string; stdout?: string; stderr?: string };
    return { code: typeof e.code === 'number' ? e.code : -1, out: `${e.stdout ?? ''}${e.stderr ?? ''}` };
  }
}

/** The violations reported, as "<rule> <object>". */
function violations(out: string): string[] {
  return out
    .split('\n')
    .map((line) => /^check-sql: (dynamic-sql|definer|public) (.+?): /.exec(line))
    .filter((m): m is RegExpExecArray => m !== null)
    .map((m) => `${m[1]} ${m[2]}`);
}

test('check-sql passes on the engine, as installed and from a scratch install', { timeout: 180_000 }, async ({ db }) => {
  const installed = await checkSql(['--url', db.directUrl]);
  expect(installed.out).toMatch(new RegExp(`check-sql: \\d+ functions in ${db.name}: ok`));
  expect(installed.code).toBe(0);
  const scratch = await checkSql([]);
  expect(scratch.out).toMatch(/check-sql: \d+ functions in a scratch install of sql\/ripresa: ok/);
  expect(scratch.code).toBe(0);
  expect(await checkSql(['--bogus'])).toMatchObject({ code: 2 });
});

test('check-sql catches planted functions that build SQL from their inputs, and nothing safe', { timeout: 120_000 }, async ({ db }) => {
  const plant = [
    `create function ripresa_v1.evil_concat(p_table text) returns void language plpgsql security definer
       set search_path = pg_catalog, ripresa, pg_temp as $$ begin execute 'delete from ' || p_table; end $$`,
    `create function ripresa.evil_format(p_name text) returns bigint language plpgsql as $$
       declare v bigint; begin execute format('select count(*) from %s', p_name) into v; return v; end $$`,
    `create function ripresa.evil_quoted(p text) returns void language plpgsql as $$
       begin EXECUTE 'select ' || quote_literal(p); end $$`,
    `create function ripresa.evil_cursor(p text) returns void language plpgsql as $$
       declare c refcursor; begin open c for execute p; close c; end $$`,
    `create function ripresa.evil_return_query(p text) returns setof int language plpgsql as $body$
       begin return query execute $q$select 1 where $q$ || p; end $body$`,
    `create function ripresa.evil_xml(p text) returns xml language sql as $$ select pg_catalog.query_to_xml(p, true, true, '') $$`,
    `create function ripresa_v1.not_definer() returns int language sql as $$ select 1 $$`,
    `create function ripresa_v1.loose_path() returns int language sql security definer as $$ select 1 $$`,
    `create function ripresa.internal_definer() returns int language sql security definer set search_path = pg_catalog as $$ select 1 $$`,
    // Planted with PostgreSQL's default privileges, which the install leaves alone: closed again
    // here, as an upgrade would, but for one grant to PUBLIC.
    'revoke execute on all functions in schema ripresa, ripresa_v1 from public',
    'grant execute on function ripresa_v1.task(uuid) to public',
    // Safe: static text with USING, EXECUTE in comments and strings, a privilege named execute.
    `create function ripresa.safe_dynamic(p uuid) returns bigint language plpgsql as $body$
       declare v bigint;
       begin
         -- execute 'select ' || p would be dynamic SQL; a comment isn't
         /* execute format('%s', p) /* nested */ still a comment */
         execute 'select count(*) from ripresa.tasks where id = $1' into v using p;
         execute $q$select 1$q$;
         execute E'select \\'it\\'\\'s\\'';
         raise notice 'not executed: execute ''%'' || %', p, p;
         if v < 0 then
           grant execute on function ripresa_v1.hello(int, jsonb) to ripresa;
         end if;
         return v;
       end $body$`,
    'revoke execute on function ripresa.safe_dynamic(uuid) from public',
  ];
  for (const [i, sql] of plant.entries()) {
    await db.query(sql).catch((error: Error) => {
      throw new Error(`planting statement ${i}: ${error.message}`);
    });
  }

  const result = await checkSql(['--url', db.directUrl]);
  expect(violations(result.out).sort()).toEqual(
    [
      'dynamic-sql ripresa_v1.evil_concat(text)',
      'dynamic-sql ripresa.evil_format(text)',
      'dynamic-sql ripresa.evil_quoted(text)',
      'dynamic-sql ripresa.evil_cursor(text)',
      'dynamic-sql ripresa.evil_return_query(text)',
      'dynamic-sql ripresa.evil_xml(text)',
      'definer ripresa_v1.not_definer()',
      'definer ripresa_v1.loose_path()',
      'definer ripresa.internal_definer()',
      'public function ripresa_v1.task(uuid)',
    ].sort(),
  );
  expect(result.out).toMatch(/: 10 violations/);
  expect(result.code).toBe(1);
  // The planted function did run, so it's real code the check read, not a parse failure.
  expect(await db.one('select ripresa.safe_dynamic(gen_random_uuid()) as n')).toEqual({ n: '0' });
});
