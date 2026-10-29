// scripts/check-sql.sh (E20): passes on the engine, and catches dynamic SQL built from inputs, a
// public function that doesn't run as the owner with a fixed search_path, and grants to PUBLIC.
// It reads bodies with PostgreSQL's own parser and fails closed on what it can't read (review
// finding 5). The bad functions are planted in the test's own database, and the bad DO blocks in
// a temporary directory, never in the repository.

import { execFile } from 'node:child_process';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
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
    .map((line) => /^check-sql: (dynamic-sql|definer|public|uninspected) (.+?): /.exec(line))
    .filter((m): m is RegExpExecArray => m !== null)
    .map((m) => `${m[1]} ${m[2]}`);
}

// No false positives on the engine itself; the tests below plant what it must catch.
test('positive control: check-sql passes on the engine, as installed and from a scratch install', { timeout: 180_000 }, async ({ db }) => {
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
    // What the review found a tokenizer missed: a quoted name, a SQL-standard body, the SQL inside
    // an EXECUTE literal, and the evaluators that read what a value names.
    `create function ripresa.evil_quoted_name(p text) returns xml language sql as $$ select pg_catalog."query_to_xml"(p, true, true, '') $$`,
    `create function ripresa.evil_atomic(p text) returns xml language sql
       begin atomic select pg_catalog.query_to_xml(p, true, true, ''); end`,
    `create function ripresa.evil_literal(p text) returns xml language plpgsql as $$
       declare x xml; begin execute $q$select pg_catalog.query_to_xml($1, true, true, '')$q$ into x using p; return x; end $$`,
    `create function ripresa.evil_table_xml(p text) returns xml language sql as $$ select table_to_xml(p::regclass, true, true, '') $$`,
    `create function ripresa.evil_database_xml() returns xml language sql as $$ select database_to_xml(true, true, '') $$`,
    `create function ripresa.evil_cursor_xml() returns xml language plpgsql as $$
       declare c refcursor := 'c'; begin open c for select 1; return cursor_to_xml(c, 10, true, true, ''); end $$`,
    `create function ripresa.evil_ts_stat(p text) returns bigint language sql as $$ select count(*) from ts_stat(p) $$`,
    `create function ripresa.evil_search_path(p text) returns void language plpgsql as $$
       begin perform set_config('search_path', p, true); end $$`,
    `create function ripresa.evil_elsewhere() returns int language sql as $$ select information_schema._pg_char_max_length(25, 10) $$`,
    `create function ripresa.evil_nested_do() returns void language plpgsql as $body$
       begin execute 'do $d$ begin execute current_setting(''app.sql''); end $d$'; end $body$`,
    // A language the checker can't read fails closed.
    `create function ripresa.evil_internal(text) returns int language internal immutable strict as 'textlen'`,
    `create function ripresa_v1.not_definer() returns int language sql as $$ select 1 $$`,
    `create function ripresa_v1.loose_path() returns int language sql security definer as $$ select 1 $$`,
    `create function ripresa.internal_definer() returns int language sql security definer set search_path = pg_catalog as $$ select 1 $$`,
    // Planted with PostgreSQL's default privileges, which the install leaves alone: closed again
    // here, as an upgrade would, but for one grant to PUBLIC.
    'revoke execute on all functions in schema ripresa, ripresa_v1 from public',
    'grant execute on function ripresa_v1.task(uuid) to public',
    // Safe: static text with USING, EXECUTE in comments and strings, a privilege named execute.
    `create function ripresa.safe_dynamic(p uuid) returns bigint language plpgsql as $body$
       declare v bigint; r record;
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
         -- A loop over one literal query, which the old tokenizer rejected.
         for r in execute 'select 1 as n' loop
           v := v + r.n - 1;
         end loop;
         return v;
       end $body$`,
    'revoke execute on function ripresa.safe_dynamic(uuid) from public',
  ];
  for (const [i, sql] of plant.entries()) {
    await db.query(sql).catch((error: Error) => {
      throw new Error(`planting statement ${i}: ${error.message}`);
    });
  }

  // DO blocks in install files, which pg_proc never sees.
  const dir = await mkdtemp(join(tmpdir(), 'ripresa-check-sql-'));
  try {
    await writeFile(
      join(dir, '999_planted.sql'),
      [
        "do $$ begin execute 'select 1'; end $$;",
        '',
        "do $$ declare v text := current_setting('app.queue', true);",
        "begin execute 'update ripresa.queues set paused = true where name = ' || quote_literal(v); end $$;",
        '',
        'do language plperl $$ return 1; $$;',
        '',
      ].join('\n'),
    );
    const result = await checkSql(['--url', db.directUrl, '--sql-dir', dir]);
    expect(violations(result.out).sort()).toEqual(
      [
        'dynamic-sql ripresa_v1.evil_concat(text)',
        'dynamic-sql ripresa.evil_format(text)',
        'dynamic-sql ripresa.evil_quoted(text)',
        'dynamic-sql ripresa.evil_cursor(text)',
        'dynamic-sql ripresa.evil_return_query(text)',
        'dynamic-sql ripresa.evil_xml(text)',
        'dynamic-sql ripresa.evil_quoted_name(text)',
        'dynamic-sql ripresa.evil_atomic(text)',
        'dynamic-sql ripresa.evil_literal(text)',
        'dynamic-sql ripresa.evil_table_xml(text)',
        'dynamic-sql ripresa.evil_database_xml()',
        'dynamic-sql ripresa.evil_cursor_xml()',
        'dynamic-sql ripresa.evil_ts_stat(text)',
        'dynamic-sql ripresa.evil_search_path(text)',
        'dynamic-sql ripresa.evil_elsewhere()',
        'dynamic-sql ripresa.evil_nested_do()',
        'uninspected ripresa.evil_internal(text)',
        'dynamic-sql 999_planted.sql line 3',
        'uninspected 999_planted.sql line 6',
        'definer ripresa_v1.not_definer()',
        'definer ripresa_v1.loose_path()',
        'definer ripresa.internal_definer()',
        'public function ripresa_v1.task(uuid)',
      ].sort(),
    );
    expect(result.out).toMatch(/: 23 violations/);
    expect(result.code).toBe(1);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
  // The planted function did run, so it's real code the check read, not a parse failure.
  expect(await db.one('select ripresa.safe_dynamic(gen_random_uuid()) as n')).toEqual({ n: '0' });
});

// Review R1: a function created inside executable code has a body nobody reads. A DO block that
// created an evaluator, called it with a setting and dropped it passed, and so did the same three
// statements at the top level of an install file, which the checker didn't read at all.
test('check-sql refuses functions created inside executable code, and install statements it can\'t follow', { timeout: 120_000 }, async ({ db }) => {
  const plant = [
    `create function ripresa.evil_creates() returns void language plpgsql as $b$
       begin create function ripresa.ghost(p text) returns xml language sql as $f$ select pg_catalog.query_to_xml(p, true, true, '') $f$; end $b$`,
    `create function ripresa.evil_creates_in_literal() returns void language plpgsql as $b$
       begin execute 'create procedure ripresa.ghost(p text) language plpgsql as $p$ begin execute p; end $p$'; end $b$`,
    `create function ripresa.evil_sql_creates() returns void language sql as $b$
       create function ripresa.ghost(p text) returns xml language sql as 'select pg_catalog.query_to_xml(p, true, true, '''')' $b$`,
    // A parameter default runs in every call that omits the argument.
    `create function ripresa.evil_default(p xml default pg_catalog.query_to_xml(current_setting('app.sql'), true, true, ''))
       returns xml language sql as $b$ select p $b$`,
    'revoke execute on all functions in schema ripresa, ripresa_v1 from public',
  ];
  for (const [i, sql] of plant.entries()) {
    await db.query(sql).catch((error: Error) => {
      throw new Error(`planting statement ${i}: ${error.message}`);
    });
  }

  const dir = await mkdtemp(join(tmpdir(), 'ripresa-check-sql-'));
  try {
    await writeFile(
      join(dir, '999_planted.sql'),
      [
        // Line 1: the review's DO block, which created, called and dropped an evaluator.
        'do $do$ begin',
        " create function ripresa.rv_ghost(p text) returns xml language sql as $fn$ select pg_catalog.query_to_xml(p, true, true, '') $fn$;",
        " insert into ripresa.rv_proof select ripresa.rv_ghost(current_setting('rv.sql'))::text;",
        ' drop function ripresa.rv_ghost(text);',
        'end $do$;',
        // Line 6: a procedure.
        'do $do$ begin create procedure ripresa.rv_run(p text) language plpgsql as $p$ begin execute p; end $p$; end $do$;',
        // Lines 7 to 9: the same at the top level, which pg_proc wouldn't show after the install.
        "create function ripresa.rv_ghost(p text) returns xml language sql as $fn$ select pg_catalog.query_to_xml(p, true, true, '') $fn$;",
        "insert into ripresa.rv_proof select ripresa.rv_ghost(current_setting('rv.sql'))::text;",
        'drop function ripresa.rv_ghost(text);',
        // Lines 10 to 12: called, then replaced by a harmless body, the only one pg_proc keeps.
        "create function ripresa.rv_twice(p text) returns xml language sql as $fn$ select pg_catalog.query_to_xml(p, true, true, '') $fn$;",
        "insert into ripresa.rv_proof select ripresa.rv_twice(current_setting('rv.sql'))::text;",
        'create or replace function ripresa.rv_twice(p text) returns xml language sql as $fn$ select null::xml $fn$;',
        // Line 13: outside Ripresa's schemas; line 14: an operator that runs an evaluator unseen.
        "create function public.rv_elsewhere(p text) returns xml language sql as $$ select pg_catalog.query_to_xml(p, true, true, '') $$;",
        'create operator ripresa.@@ (function = pg_catalog.ts_rewrite, leftarg = tsquery, rightarg = text);',
        // Lines 15 to 17: a view, a default and a trigger that call what they mustn't.
        "create view ripresa.rv_view as select pg_catalog.query_to_xml(current_setting('rv.sql'), true, true, '') as x;",
        "create table ripresa.rv_table (x xml default pg_catalog.query_to_xml(current_setting('rv.sql'), true, true, ''));",
        'create trigger rv_trigger after insert on ripresa.rv_table for each row execute function public.rv_trigger();',
        // Line 18: a PL/pgSQL body, read as written with Ripresa's types.
        "create function ripresa.rv_plpgsql(p ripresa.capability[], q text) returns ripresa.capability[] language plpgsql as $$ begin perform pg_catalog.query_to_xml(q, true, true, ''); return p; end $$;",
        // Safe: what the install itself does.
        'create table ripresa.rv_safe (id uuid primary key default ripresa.uuidv7(), n int check (n > 0));',
        'create index rv_safe_n on ripresa.rv_safe (abs(n));',
        `create function ripresa.rv_safe_table(p ripresa.capability[], q int default 0) returns table (task text, version int)
           language plpgsql as $$ begin return query select c.task, c.version from unnest(p) as c; end $$;`,
        'create function ripresa.rv_safe_trigger() returns trigger language plpgsql as $$ begin return new; end $$;',
        'create trigger rv_safe before insert on ripresa.rv_safe for each row execute function ripresa.rv_safe_trigger();',
        "comment on table ripresa.rv_safe is 'safe';",
        'revoke all on ripresa.rv_safe from public;',
        "insert into ripresa.rv_safe (n) select 1 where pg_catalog.current_setting('server_version_num')::int >= 150000;",
        '',
      ].join('\n'),
    );
    const result = await checkSql(['--url', db.directUrl, '--sql-dir', dir]);
    expect(violations(result.out).sort()).toEqual(
      [
        'uninspected ripresa.evil_creates()',
        'uninspected ripresa.evil_creates_in_literal()',
        'uninspected ripresa.evil_sql_creates()',
        'dynamic-sql ripresa.evil_default(xml)',
        'uninspected 999_planted.sql line 1',
        'uninspected 999_planted.sql line 1',
        'uninspected 999_planted.sql line 6',
        'dynamic-sql 999_planted.sql line 7',
        'uninspected 999_planted.sql line 9',
        'dynamic-sql 999_planted.sql line 10',
        'uninspected 999_planted.sql line 13',
        'dynamic-sql 999_planted.sql line 13',
        'uninspected 999_planted.sql line 14',
        'dynamic-sql 999_planted.sql line 15',
        'dynamic-sql 999_planted.sql line 16',
        'dynamic-sql 999_planted.sql line 17',
        'dynamic-sql 999_planted.sql line 18',
      ].sort(),
    );
    expect(result.out).toMatch(/: 17 violations/);
    expect(result.code).toBe(1);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

// Review R2 and R3: an assignment's target was cut off with a regular expression, so an evaluator in
// an array subscript passed, and a quoted variable was refused. The target is now split off with
// PostgreSQL's lexer and parsed like any other expression.
test('check-sql parses assignment targets: an evaluator in a subscript is caught, and quoted names pass', { timeout: 120_000 }, async ({ db }) => {
  const plant = [
    // The review's function: a definer whose subscript runs the caller's query.
    `create function ripresa_v1.evil_subscript(p text) returns int language plpgsql security definer
       set search_path = pg_catalog, ripresa, pg_temp as $b$
       declare a int[]; begin a[length(pg_catalog.query_to_xml(p, true, true, '')::text)] := 1; return 1; end $b$`,
    `create function ripresa.evil_slice(p text) returns int language plpgsql as $b$
       declare a int[]; begin a[1:length(pg_catalog.query_to_xml(p, true, true, '')::text)] := array[1]; return 1; end $b$`,
    `create function ripresa.evil_equals(p text) returns int language plpgsql as $b$
       declare a int[]; begin a[(select count(*)::int from pg_catalog.ts_stat(p))] = 1; return 1; end $b$`,
    `create function ripresa.evil_quoted_target(p text) returns int language plpgsql as $b$
       declare "a b" int[]; begin "a b"[length(pg_catalog.query_to_xml(p, true, true, '')::text)] := 1; return 1; end $b$`,
    // Positive control (R3): quoted names, names holding := and =, a record field, a slice and
    // nested subscripts, all valid PL/pgSQL.
    `create function ripresa.safe_targets() returns int language plpgsql as $b$
       declare "safe x" int; "a:=b" int; "c = d" int[]; "e""f" int[]; m int[]; r record;
       begin
         "safe x" := 1;
         "a:=b" := "safe x" + 1;
         "c = d"[1] = "a:=b";
         "c = d"[2:3] := array[3, 4];
         "e""f"["c = d"[1]] := 5;
         m := array[[1, 2], [3, 4]];
         m[2][1] := 6;
         select 7 as f into r;
         r.f := r.f + 1;
         return "safe x" + "a:=b" + "c = d"[3] + "e""f"[2] + m[2][1] + r.f;
       end $b$`,
    'revoke execute on all functions in schema ripresa, ripresa_v1 from public',
  ];
  for (const [i, sql] of plant.entries()) {
    await db.query(sql).catch((error: Error) => {
      throw new Error(`planting statement ${i}: ${error.message}`);
    });
  }
  const dir = await mkdtemp(join(tmpdir(), 'ripresa-check-sql-'));
  try {
    const result = await checkSql(['--url', db.directUrl, '--sql-dir', dir]);
    expect(violations(result.out).sort()).toEqual(
      [
        'dynamic-sql ripresa_v1.evil_subscript(text)',
        'dynamic-sql ripresa.evil_slice(text)',
        'dynamic-sql ripresa.evil_equals(text)',
        'dynamic-sql ripresa.evil_quoted_target(text)',
      ].sort(),
    );
    expect(result.out).toMatch(/: 4 violations/);
    expect(result.code).toBe(1);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
  // The positive control is real code the server runs: 1 + 2 + 4 + 5 + 6 + 8.
  expect(await db.one('select ripresa.safe_targets() as n')).toEqual({ n: 26 });
});
