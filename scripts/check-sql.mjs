// Static checks on the engine's SQL (E20), run by scripts/check-sql.sh; docs/security/threat-model.md
// explains why each rule exists.
//
// Every function in ripresa and ripresa_v1, and every statement of the install files, is read with
// PostgreSQL's own parser: libpg-query, the server's grammar, lexer and PL/pgSQL compiler built to
// WASM (a dev dependency of e2e/). Nothing is tokenized by hand, so quoting, comments, dollar quotes
// and SQL-standard bodies read exactly as the server reads them. A body or statement the checker
// can't read completely is a violation, never a pass.
//
//   dynamic-sql  Nothing runs SQL text built at run time, or calls what could: an allow-list,
//                not a deny-list. Every function, procedure and operator, in any statement,
//                clause, default, check, view, index or trigger and at any depth, is Ripresa's
//                own (written with its schema, ripresa or ripresa_v1) or a pg_catalog function or
//                operator on the list in scripts/check-sql.allow, each with its reason. Anything
//                else fails, and the list can't hold an evaluator (NEVER: query_to_xml and its
//                kin, ts_stat, xpath, the cursor and dblink families). set_config and
//                current_setting take only a literal setting name, set_config never search_path;
//                a type or relation named with its schema is pg_catalog's or Ripresa's. Every dynamic command (EXECUTE, FOR ... IN
//                EXECUTE, RETURN QUERY EXECUTE, OPEN ... FOR EXECUTE) is one bare string literal,
//                with no FROM, WHERE or other clause around it, values passed with USING, and the
//                SQL inside the literal is checked like any other. The functions in ALLOW are the
//                exceptions: each with its reason, and only for the exact format() templates
//                listed, filled with exactly the variables listed, of the types listed. Nothing
//                prepares or executes a prepared statement, or changes the search_path at run time.
//   uninspected  A function in another language than SQL and PL/pgSQL, a body or expression the
//                parser rejects, any node of a parse tree this checker doesn't know (KNOWN,
//                PL_NODES: it fails closed), or a SQL statement of a kind it doesn't read where it
//                stands (EXECUTABLE, TOP_LEVEL):
//                above all a function or procedure created inside executable code, whose body
//                nothing would read. Functions are created only at the top level of an install
//                file, in ripresa or ripresa_v1, where the checker reads each body as written (so
//                one a later file replaces is read too) and again as installed; nothing drops,
//                renames or moves one.
//   definer      Every ripresa_v1 function is SECURITY DEFINER with
//                search_path = pg_catalog, ripresa, pg_temp; no ripresa function is.
//   public       PUBLIC holds no privilege on the schemas or anything in them, types included.
//                (The owner's default privileges are the deployment's: the install doesn't
//                change them unless asked to, so they aren't checked.)
//   provenance   An UPDATE of ripresa.tasks that sets state, at any depth (a CTE's included, and the
//                update arm of a MERGE or of an INSERT ... ON CONFLICT DO UPDATE), also
//                sets entered_by and entered_at, so the metric trigger reads the whole transition
//                from OLD and NEW (E18, contract "Observability (E18)"); and only ENDERS end an
//                attempt (an UPDATE of ripresa.attempts that sets outcome): end_running, and tick's
//                running job, which takes the outcome and entered_by from one column of its CTE.
//   writer       Only the functions on the checkpoint writers' list in scripts/check-sql.allow
//                ("writer <schema.function> <why>") insert into ripresa.checkpoints, by INSERT or
//                MERGE at any depth; no install statement does. patched's guard (E11, .ael/versioning.k,
//                invariant.patch_guard) rests on every writer of a checkpoint at a seq of 0 or more taking the
//                task row lock before it inserts and keeping it to its transaction's end, so a new
//                writer is reviewed against that rule before it's listed.
//   truncate     Only ripresa.metric_truncated, the reset of the counts after TRUNCATE
//                ripresa.tasks in a test install, truncates, and only the metric tables (E18):
//                TRUNCATE isn't MVCC-safe, so the reset truncates them all, never deletes.
//
// Usage: node scripts/check-sql.mjs [--url <database url>] [--sql-dir <dir>]
//   --url      check that database's engine; without it, install the --sql-dir files into a
//              scratch database, check it and drop it
//   --sql-dir  the install files whose statements are checked (default sql/ripresa)
// Exit status: 0 clean, 1 violations (one line each), 2 the check couldn't run.

import { randomBytes } from 'node:crypto';
import { readdirSync, readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');
// The e2e package has the PostgreSQL driver and the parser.
const requireE2e = createRequire(join(root, 'e2e', 'package.json'));
const pg = requireE2e('pg');
const parser = requireE2e('libpg-query');

const SCHEMAS = ['ripresa', 'ripresa_v1'];
const SEARCH_PATH = 'search_path=pg_catalog, ripresa, pg_temp';
/** Schemas whose types and relations engine code may name. */
const TRUSTED = new Set(['pg_catalog', 'ripresa', 'ripresa_v1']);
/**
 * The only functions that end an attempt (the provenance rule): end_running, and tick's running job
 * (running_rows), which ends attempts set-based with the outcome and entered_by from one CTE column.
 */
const ENDERS = new Set(['ripresa.end_running', 'ripresa.running_rows']);

/**
 * The truncate rule (E18): the one function that truncates, the reset after TRUNCATE ripresa.tasks
 * in a test install (900_metrics_counts.sql), and the tables it may truncate.
 */
const TRUNCATE_RESET = 'ripresa.metric_truncated';
const TRUNCATED = new Set(['metric_deltas', 'metric_pending', 'metric_queue_cut', 'metric_key_cut', 'metric_key_dir', 'metric_published']);

/**
 * The pg_catalog functions and operators engine code may use, each with its reason, read from
 * scripts/check-sql.allow by main(): one "function <name> <why>" or "operator <name> <why>" a line.
 */
const ALLOW_FILE = join(root, 'scripts', 'check-sql.allow');
const LIST = { functions: new Map(), operators: new Map(), writers: new Map() };

/**
 * Functions allowed to run dynamic SQL, by signature: why it's safe, and the only commands they
 * may run: format() templates, each with the variables that fill it, in order, and the type each
 * is declared with.
 */
const ALLOW = {
  'ripresa.set_privilege(text,text,oid,text,oid)': {
    why:
      'GRANT and REVOKE take no parameters, and nothing in the command comes from a client: the object ' +
      'is written by PostgreSQL from an OID (regnamespace, regprocedure, regclass, regtype), the privilege ' +
      'is checked against the fixed list of its object kind, the role is an existing role name quoted ' +
      "with %I or PUBLIC, and its one caller, apply_grants, passes what it read from the catalogs " +
      '(sql/ripresa/960_roles.sql). Only these templates pass: grant, revoke and revoke grant option.',
    templates: [
      ['grant %s on %s to %s', 'p_privilege text', 'v_target text', 'v_role text'],
      ['revoke %s on %s from %s cascade', 'p_privilege text', 'v_target text', 'v_role text'],
      ['revoke grant option for %s on %s from %s cascade', 'p_privilege text', 'v_target text', 'v_role text'],
    ],
  },
  // The history layout's DDL (E17, 070_history.sql): no role may call these (the lock-down revokes
  // PUBLIC's EXECUTE and the role map grants them to none), and their callers are the install, an
  // upgrade's steps and the owner's own functions, passing constants or what they read from the
  // catalogs and ripresa.history_tables.
  'ripresa.history_create_twin(text,boolean)': {
    why:
      "a finished twin's empty table, named by its caller's constant with %I (sql/ripresa/070_history.sql)",
    templates: [
      ['create table ripresa.%I (bucket_at timestamptz not null) partition by range (bucket_at)', 'p_twin text'],
      ['create table ripresa.%I (bucket_at timestamptz not null)', 'p_twin text'],
    ],
  },
  'ripresa.history_create_partition(regclass,bigint,timestamp with time zone,timestamp with time zone)': {
    why:
      "a bucket's partition of a finished table: the name from the table's relname and the bucket's id with " +
      '%I, the table written by PostgreSQL from its OID, the bounds two timestamps as literals (%L)',
    templates: [['create table ripresa.%I partition of %s for values from (%L) to (%L)', 'v_name text', 'p_twin regclass', 'v_lo text', 'v_hi text']],
  },
  'ripresa.history_add_member(regclass,text,text[],text,text,integer)': {
    why:
      "a member's twin index: its name and the twin's with %I, its columns the member's ordering key, each quoted with %I",
    templates: [['create index %I on ripresa.%I (task_id, %s)', 'v_index text', 'p_twin text', 'v_keys text']],
  },
  'ripresa.history_mirror()': {
    why:
      "a twin's column copied from its live table's catalog row: the twin written from its OID, the name with %I, " +
      'the type by format_type and the default by pg_get_expr from the live column, both PostgreSQL deparsing its own catalog',
    templates: [['alter table %s add column %I %s%s', 'v_twin regclass', 'v_name text', 'v_type text', 'v_default text']],
  },
  // The move's statements (E17, P1; B2, item 1), built once: history_compile replaces five functions
  // whose signatures the install file declares, each body a static PL/pgSQL text that names the
  // members' tables with their schemas and their columns (from ripresa.history_tables and the
  // catalog, each quoted with %I), passed whole as one literal (%L). Nothing in a body comes from a
  // client, and this checker reads each installed body from pg_proc like any other function's, so
  // what it writes is held to every rule here (history_members_back is on the writers' list). No role
  // may call them; their callers are the install, an upgrade's steps and history_add_member.
  'ripresa.history_compile()': {
    why: "the move's seven static functions rewritten for the members and columns there are (sql/ripresa/070_history.sql)",
    templates: [
      ['create or replace function ripresa.history_members_out(p_id uuid, p_bucket_at timestamptz, p_rows int, p_bytes bigint, out o_moved int, out o_pending boolean, out o_over text) language plpgsql set enable_seqscan = off set enable_bitmapscan = off set enable_sort = off as %L', 'v_body text'],
      ['create or replace function ripresa.history_members_count(p_id uuid, p_limit int) returns int language plpgsql as %L', 'v_body text'],
      // E22's heads (a tick job's admission of a held unit: history_move_writes), one probe each.
      ['create or replace function ripresa.history_heads_count(p_id uuid) returns int language plpgsql as %L', 'v_body text'],
      ['create or replace function ripresa.history_members_back(p_id uuid) returns void language plpgsql as %L', 'v_body text'],
      ['create or replace function ripresa.history_task_out(p_task ripresa.tasks, p_bucket_at timestamptz, p_bucket bigint, p_row_delete boolean) returns void language plpgsql as %L', 'v_body text'],
      ['create or replace function ripresa.history_task_back(p_id uuid, p_overflow boolean) returns void language plpgsql as %L', 'v_body text'],
      ['create or replace function ripresa.history_locate(p_id uuid, p_share boolean, out o_task ripresa.tasks, out o_bucket bigint, out o_bucket_at timestamptz) language plpgsql as %L', 'v_body text'],
      // The operator reads' lookup of a finished task (L2-B2r, item 2): a read, no lock.
      ['create or replace function ripresa.history_read(p_id uuid, out o_task ripresa.tasks, out o_bucket bigint, out o_from bigint) language plpgsql stable as %L', 'v_body text'],
    ],
  },
  'ripresa.history_reset_entries()': {
    why: "SET ripresa.moving TO '' on a ripresa_v1 function, written by PostgreSQL from its OID (P1, S2)",
    templates: [["alter function %s set ripresa.moving to ''", 'v_fn regprocedure']],
  },
  // History reads naming their partitions (E17, B "Partitions and reads", round 4; L2-B2r, item 1):
  // a finished task's history rows are read from the partitions its bucket and history_from name,
  // so the read locks those partitions and their index, never the twin's parent or its other
  // partitions. The only things composed are two partition names, each a fixed twin name, '_' and
  // a bigint bucket id read from the task's finished row (history_create_partition's naming), quoted
  // with %I; every value is passed with USING.
  'ripresa.recorded_response(uuid,bigint,uuid,text,bytea,jsonb,jsonb)': {
    why: "OI-15's recorded response of a finished task, from finished_attempts' partitions of its bucket and history_from (sql/ripresa/070_history.sql)",
    templates: [
      [
        'select x.response_status, x.response_at from (' +
          'select a.response_status, a.response_at from ripresa.attempts as a where a.task_id = $1 and a.epoch = $2 and a.lease_token = $3 and a.operation = $4 and a.request_hash = $5 and ($6::jsonb is null or a.error = $6) and $7' +
          ' union all select a.response_status, a.response_at from ripresa.%I as a where a.task_id = $1 and a.epoch = $2 and a.lease_token = $3 and a.operation = $4 and a.request_hash = $5 and ($6::jsonb is null or a.error = $6) and $7' +
          ' union all select a.response_status, a.response_at from ripresa.%I as a where $8 and a.task_id = $1 and a.epoch = $2 and a.lease_token = $3 and a.operation = $4 and a.request_hash = $5 and ($6::jsonb is null or a.error = $6) and $7' +
          ') as x limit 1',
        'v_part text',
        'v_from_part text',
      ],
    ],
  },
  // task_detail's and explain's reads of a finished task's history (E18 round 2's helpers, merged
  // with the layout in B3): its newest attempts with their operation, and its checkpoints' count.
  'ripresa.cli_detail_attempt_rows(uuid,bigint,bigint,integer)': {
    why: "a finished task's newest attempts, from the partitions of finished_attempts its bucket and history_from name (sql/ripresa/932_reads_task_detail.sql)",
    templates: [
      [
        'select a.epoch, a.worker_id, a.started_at, a.ended_at, a.outcome, a.error, a.operation' +
          ' from (select a.task_id, a.epoch, a.worker_id, a.started_at, a.ended_at, a.outcome, a.error, a.operation from ripresa.attempts as a' +
          ' union all select a.task_id, a.epoch, a.worker_id, a.started_at, a.ended_at, a.outcome, a.error, a.operation from ripresa.%I as a' +
          ' union all select a.task_id, a.epoch, a.worker_id, a.started_at, a.ended_at, a.outcome, a.error, a.operation from ripresa.%I as a where $2)' +
          ' as a where a.task_id = $1 order by a.task_id desc, a.epoch desc limit $3',
        'v_part text',
        'v_from_part text',
      ],
    ],
  },
  'ripresa.cli_detail_checkpoints(uuid,bigint,bigint)': {
    why: "a finished task's checkpoints' count, from the partitions of finished_checkpoints its bucket and history_from name (sql/ripresa/932_reads_task_detail.sql)",
  templates: [
      [
      'select count(*) from (select 1 from (select c.task_id from ripresa.checkpoints as c' +
        ' union all select c.task_id from ripresa.%I as c' +
        ' union all select c.task_id from ripresa.%I as c where $2) as c where c.task_id = $1 limit 1001) as x',
      'v_part text',
      'v_from_part text',
    ],
  ],
},
// task_detail's read of a finished task's patches (E11's helper, merged with the layout): its first
  // 20 patch names and their count, over the places cli_detail_checkpoints reads.
  'ripresa.cli_detail_patches(uuid,bigint,bigint)': {
    why: "a finished task's patches, from the partitions of finished_checkpoints its bucket and history_from name (sql/ripresa/932_reads_task_detail.sql)",
    templates: [
      [
        'select array(select c.name from (select c.task_id, c.seq, c.name from ripresa.checkpoints as c' +
          ' union all select c.task_id, c.seq, c.name from ripresa.%I as c' +
          ' union all select c.task_id, c.seq, c.name from ripresa.%I as c where $2)' +
          ' as c where c.task_id = $1 and c.seq < 0 order by c.task_id desc, c.seq desc limit 20)',
        'v_part text',
        'v_from_part text',
      ],
      [
        'select count(*) from (select c.task_id, c.seq from ripresa.checkpoints as c' +
          ' union all select c.task_id, c.seq from ripresa.%I as c' +
          ' union all select c.task_id, c.seq from ripresa.%I as c where $2)' +
          ' as c where c.task_id = $1 and c.seq < 0',
        'v_part text',
        'v_from_part text',
      ],
    ],
  },
  // tick's buckets ahead (E17 B3, 440_tick_buckets.sql; B "Where the drop runs"): a bucket's
// partition, created empty like its twin and attached, from the bucket's id and the bounds the
// engine computed, as history_create_partition's.
'ripresa.history_attach_partition(regclass,bigint,timestamp with time zone,timestamp with time zone)': {
  why:
    "a bucket's partition of a finished table, added ahead by tick: the name from the table's relname and the bucket's id with " +
    '%I, the table its schema-qualified name from its OID, the bounds two timestamps as literals (%L); ' +
    "the parent's lock first, NOWAIT, by the same name",
  templates: [
    ['lock table %s in share update exclusive mode nowait', 'v_twin text'],
    ['create table ripresa.%I (like %s including defaults including constraints)', 'v_name text', 'v_twin text'],
    ['alter table %s attach partition ripresa.%I for values from (%L) to (%L)', 'v_twin text', 'v_name text', 'v_lo text', 'v_hi text'],
  ],
},
// tick's keep-moves (E17 B3, 440_tick_buckets.sql; P2 step 3): a batch of a kept task's history
// from its source bucket's partitions to its destination's, each member's twin and columns from
// the catalog, the values all parameters.
'ripresa.history_keep_rows(uuid,timestamp with time zone,timestamp with time zone,timestamp with time zone,integer,bigint)': {
  why:
    "a keep-move's history batch: the twin its schema-qualified name from its OID, its size column quoted with %I and " +
    'its ordering key each quoted with %I from ripresa.history_tables; the task, bounds and limits parameters',
  templates: [
    [
      'with r as (select x.ctid as c, sum(x.%1$s) over w as s, row_number() over w as n from %2$s as x where x.task_id = $1 and x.bucket_at >= $2 and x.bucket_at < $3 window w as (order by %3$s) order by %3$s limit $5 + 1), u as (update %2$s as l set bucket_at = $4 from r where l.ctid = r.c and l.task_id = $1 and l.bucket_at >= $2 and l.bucket_at < $3 and r.n <= $5 and (r.s <= $6 or (r.n = 1 and $7)) returning l.%1$s as z) select (select count(*) from u)::int, (select coalesce(sum(u.z), 0) from u)::bigint, (select count(*) from r)::int',
      'v_size text',
      'v_twin text',
      'v_keys text',
    ],
  ],
},
// tick's drop of a detached bucket's tables (E17 B3, 440_tick_buckets.sql; P2 step 5): the name
// from the twin's relname and the bucket's id, as history_create_partition writes it.
'ripresa.history_drop_detached(bigint)': {
  why: "a detached bucket's table, by the name history_create_partition gave it (the twin's relname and the bucket's id, %I), its lock NOWAIT first",
  templates: [
    ['lock table ripresa.%I in access exclusive mode nowait', 'v_name text'],
    ['drop table ripresa.%I', 'v_name text'],
  ],
},
};

/**
 * ripresa functions that are SECURITY DEFINER, with why (every other must not be): the history
 * layout's deferred check (E17, 070_history.sql), a constraint trigger that fires at the caller's
 * commit, outside every engine call, as whatever role the session is then, and reads one row of
 * ripresa.tasks by the id of the row that fired it.
 */
const DEFINERS = {
  'ripresa.tasks_final_moved()': 'a deferred constraint trigger runs as the committing session, which needn\'t read ripresa.tasks',
};

/**
 * Functions that run SQL given as text (query_to_xml and its kin, ts_stat, ts_rewrite), or read
 * whatever relation, cursor, schema, database, document, file or large object a value names, so a
 * definer calling them with a client's value runs the client's query as the owner; and dblink's.
 * Never on the allow-list: main() refuses a list that holds one.
 */
const NEVER = /^(query_to_xml\w*|(table|cursor|schema|database)_to_xml\w*|ts_stat|ts_rewrite|xpath\w*|xmlexists|dblink\w*|lo_\w+|pg_read_\w+|pg_ls_\w+|pg_stat_file)$/;

/** The PL/pgSQL statements this checker reads; any other is uninspected. */
const STATEMENTS = new Set([
  'PLpgSQL_stmt_block', 'PLpgSQL_stmt_assign', 'PLpgSQL_stmt_if', 'PLpgSQL_stmt_case', 'PLpgSQL_stmt_loop',
  'PLpgSQL_stmt_while', 'PLpgSQL_stmt_fori', 'PLpgSQL_stmt_fors', 'PLpgSQL_stmt_forc', 'PLpgSQL_stmt_foreach_a',
  'PLpgSQL_stmt_exit', 'PLpgSQL_stmt_return', 'PLpgSQL_stmt_return_next', 'PLpgSQL_stmt_return_query',
  'PLpgSQL_stmt_raise', 'PLpgSQL_stmt_assert', 'PLpgSQL_stmt_execsql', 'PLpgSQL_stmt_dynexecute',
  'PLpgSQL_stmt_dynfors', 'PLpgSQL_stmt_getdiag', 'PLpgSQL_stmt_open', 'PLpgSQL_stmt_fetch', 'PLpgSQL_stmt_close',
  'PLpgSQL_stmt_perform', 'PLpgSQL_stmt_call', 'PLpgSQL_stmt_commit', 'PLpgSQL_stmt_rollback',
]);

/** Every PL/pgSQL node it knows: those statements, declarations, and the parts of statements. */
const PL_NODES = new Set([
  ...STATEMENTS, 'PLpgSQL_function', 'PLpgSQL_var', 'PLpgSQL_row', 'PLpgSQL_rec', 'PLpgSQL_recfield', 'PLpgSQL_type',
  'PLpgSQL_expr', 'PLpgSQL_if_elsif', 'PLpgSQL_case_when', 'PLpgSQL_exception_block', 'PLpgSQL_exception',
  'PLpgSQL_condition', 'PLpgSQL_diag_item', 'PLpgSQL_raise_option',
]);

/** Each PL/pgSQL statement's dynamic command, which must be one string literal. */
const DYNAMIC = { PLpgSQL_stmt_dynexecute: 'query', PLpgSQL_stmt_dynfors: 'query', PLpgSQL_stmt_return_query: 'dynquery', PLpgSQL_stmt_open: 'dynquery' };

/**
 * The SQL statement kinds the checker reads inside executable code (function bodies, DO blocks and
 * the SQL in EXECUTE literals): DML, whose every expression it walks, CALL, whose procedure is
 * checked like any function, DO blocks, which it reads in turn, and LOCK, GRANT, REVOKE and ALTER
 * DEFAULT PRIVILEGES, which run nothing. Any other kind is
 * uninspected: CREATE FUNCTION and PROCEDURE above all (a DO block could create an evaluator, call
 * it and drop it, leaving nothing in pg_proc), and whatever binds a function to syntax or events
 * (operators, casts, aggregates, triggers, rules) or replaces, drops, renames or moves one.
 */
const EXECUTABLE = new Set([
  'SelectStmt', 'InsertStmt', 'UpdateStmt', 'DeleteStmt', 'MergeStmt', 'CallStmt', 'DoStmt', 'LockStmt', 'GrantStmt',
  'AlterDefaultPrivilegesStmt', 'TruncateStmt',
  // SET CONSTRAINTS (E17, 070_history.sql's tasks_final_defer): it names constraints and runs nothing.
  'ConstraintsSetStmt',
]);

/**
 * The kinds an install file may hold at its top level: those, and DDL whose every expression the
 * checker walks (defaults, checks, index expressions, views, a trigger's function and condition)
 * or that runs nothing. CREATE FUNCTION is read here only, under the rules in statement().
 */
const TOP_LEVEL = new Set([
  ...EXECUTABLE, 'CreateSchemaStmt', 'CreateStmt', 'CompositeTypeStmt', 'CreateEnumStmt', 'CreateDomainStmt',
  'CreateSeqStmt', 'IndexStmt', 'AlterTableStmt', 'ViewStmt', 'CommentStmt', 'CreateFunctionStmt', 'CreateTrigStmt',
]);

/**
 * Every node of a SQL parse tree the checker knows: those statements, and the parts below. Each
 * runs nothing but through the nodes under it, which are walked too, and what is checked where it
 * stands: a call (FuncCall), an operator (A_Expr, SubLink, SortBy, an exclusion Constraint), a type
 * or relation named with its schema (TypeName, RangeVar), a DO block's body, a trigger's function.
 * Any other node (XMLTABLE, JSON_TABLE, SELECT INTO, LIKE another table, a CREATE FUNCTION below
 * the top level of an install file) is uninspected.
 */
const KNOWN = new Set([
  ...[...TOP_LEVEL].filter((kind) => kind !== 'CreateFunctionStmt'),
  // Values and references.
  'String', 'Integer', 'Float', 'Boolean', 'BitString', 'List', 'A_Const', 'ColumnRef', 'ParamRef', 'A_Star',
  // Expressions: SQL syntax with a fixed, built-in meaning, but for the calls and operators checked.
  'FuncCall', 'NamedArgExpr', 'A_Expr', 'BoolExpr', 'NullTest', 'BooleanTest', 'CaseExpr', 'CaseWhen', 'CoalesceExpr',
  'MinMaxExpr', 'SQLValueFunction', 'TypeCast', 'CollateClause', 'A_Indirection', 'A_Indices', 'A_ArrayExpr',
  'RowExpr', 'SubLink', 'SetToDefault', 'MultiAssignRef',
  // Clauses.
  'ResTarget', 'RangeVar', 'RangeSubselect', 'RangeFunction', 'JoinExpr', 'Alias', 'SortBy', 'WindowDef',
  'WithClause', 'CommonTableExpr', 'OnConflictClause', 'InferClause', 'LockingClause', 'MergeWhenClause', 'ReturningClause',
  // The parts of DDL.
  'ColumnDef', 'Constraint', 'TypeName', 'DefElem', 'IndexElem', 'AlterTableCmd', 'ObjectWithArgs', 'RoleSpec',
  'AccessPriv', 'FunctionParameter', 'ReturnStmt',
]);

/** The operator expressions, each naming its operator; BETWEEN names itself, for its comparisons. */
const OPERATIONS = new Set([
  'AEXPR_OP', 'AEXPR_OP_ANY', 'AEXPR_OP_ALL', 'AEXPR_DISTINCT', 'AEXPR_NOT_DISTINCT', 'AEXPR_NULLIF', 'AEXPR_IN',
  'AEXPR_LIKE', 'AEXPR_ILIKE', 'AEXPR_SIMILAR',
]);
const BETWEEN = new Map([['AEXPR_BETWEEN', ['>=', '<=']], ['AEXPR_BETWEEN_SYM', ['>=', '<=']], ['AEXPR_NOT_BETWEEN', ['<', '>']], ['AEXPR_NOT_BETWEEN_SYM', ['<', '>']]]);

/**
 * The parts of a node that hold a node of a fixed type, which the parser writes without its kind:
 * each part's name and its type, for the types the checker knows (from @pgsql/types, libpg-query's
 * node definitions). Any other part written so, an INTO clause say, is uninspected.
 */
const TYPED = new Map([
  ['sval', 'String'], ['ival', 'Integer'], ['fval', 'Float'], ['boolval', 'Boolean'], ['bsval', 'BitString'],
  ['typeName', 'TypeName'], ['argType', 'TypeName'], ['ofTypename', 'TypeName'], ['returnType', 'TypeName'],
  ['relation', 'RangeVar'], ['view', 'RangeVar'], ['sequence', 'RangeVar'], ['typevar', 'RangeVar'], ['constrrel', 'RangeVar'],
  ['pktable', 'RangeVar'], ['identitySequence', 'RangeVar'], ['alias', 'Alias'], ['join_using_alias', 'Alias'],
  ['collClause', 'CollateClause'], ['funccall', 'FuncCall'], ['over', 'WindowDef'], ['withClause', 'WithClause'],
  ['onConflictClause', 'OnConflictClause'], ['infer', 'InferClause'], ['returningClause', 'ReturningClause'],
  ['larg', 'SelectStmt'], ['rarg', 'SelectStmt'], ['action', 'GrantStmt'], ['grantor', 'RoleSpec'], ['newowner', 'RoleSpec'],
  ['authrole', 'RoleSpec'],
]);

const sval = (node) => node?.String?.sval;
/** Whether a value is an object with no keys but these. */
const only = (node, keys) => node !== null && typeof node === 'object' && !Array.isArray(node) && Object.keys(node).every((k) => keys.includes(k));
/** A string literal's text, if the node is one and nothing more (no cast, no collation). */
const literal = (node) => (only(node, ['A_Const']) && only(node.A_Const, ['sval', 'location']) ? node.A_Const.sval?.sval : undefined);
/** Whether a value is a node as the parser writes it: an object with one key, its kind. */
const isNode = (value) => value !== null && typeof value === 'object' && !Array.isArray(value) && Object.keys(value).length === 1 && /^[A-Z]/.test(Object.keys(value)[0]);
/** A setting's name, if it's written as a literal: as is, or cast to text as pg_get_functiondef writes a default. */
function settingName(node) {
  const cast = only(node, ['TypeCast']) ? node.TypeCast : undefined;
  const text = cast !== undefined && only(cast, ['arg', 'typeName', 'location']) && only(cast.typeName, ['names', 'typemod', 'location']) &&
    ['text', 'pg_catalog.text'].includes((cast.typeName.names ?? []).map(sval).join('.'));
  return text ? literal(cast.arg) : literal(node);
}

/** The value of a parsed "SELECT <value>", if the tree is exactly that: one target, no clause. */
function bare(tree) {
  const stmt = tree?.stmts?.length === 1 ? tree.stmts[0].stmt : undefined;
  const select = only(stmt, ['SelectStmt']) ? stmt.SelectStmt : undefined;
  if (!only(select, ['targetList', 'limitOption', 'op']) || select.op !== 'SETOP_NONE' || (select.limitOption ?? 'LIMIT_OPTION_DEFAULT') !== 'LIMIT_OPTION_DEFAULT') return undefined;
  const target = select.targetList?.length === 1 && only(select.targetList[0], ['ResTarget']) ? select.targetList[0].ResTarget : undefined;
  return only(target, ['val', 'location']) ? target.val : undefined;
}

/** Reads one piece of SQL or PL/pgSQL and reports what breaks the rules, as "<rule> <where>: <what>". */
class Inspector {
  /** fn: the function whose body this reads (schema.name), for the writer rule; none for install statements. */
  constructor(where, allow, fn) {
    this.where = where;
    this.allow = allow;
    this.fn = fn;
    this.found = [];
  }

  report(rule, what) {
    this.found.push(`${rule} ${this.where}: ${what}`);
  }

  /** Parses SQL statements (the server's default parse mode), or reports why not. */
  parse(sql, context) {
    try {
      return parser.parseSync(sql);
    } catch (error) {
      this.report('uninspected', `${context} doesn't parse (${error.message}): ${sql.slice(0, 80)}`);
      return undefined;
    }
  }

  /** Reads parsed SQL statement by statement. */
  statements(tree, context, kinds = EXECUTABLE) {
    for (const raw of tree?.stmts ?? []) this.statement(raw.stmt, context, kinds);
  }

  /** Reads one statement, if it's of a kind the checker reads where it stands (EXECUTABLE, TOP_LEVEL). */
  statement(node, context, kinds = EXECUTABLE) {
    const [kind, stmt] = Object.entries(node ?? {})[0] ?? [];
    if (kind === 'CreateFunctionStmt' && kinds === TOP_LEVEL) {
      // Its body is read as written, so one that ran before a later file replaced it is read too
      // (and the installed one again, from pg_proc). Functions live only where the checker looks,
      // and nothing drops, renames or moves one, since no statement that does is read anywhere.
      const name = (stmt.funcname ?? []).map(sval);
      if (name.length !== 2 || !SCHEMAS.includes(name[0])) {
        this.report('uninspected', `${context}: creates ${name.join('.')} outside ${SCHEMAS.join(' and ')}, where the checker doesn't read functions`);
      }
      // Parameter defaults run in the calls that omit them.
      this.sql(stmt.parameters ?? [], context);
      const fn = writtenFunction(stmt);
      const language = sval((stmt.options ?? []).find((o) => o.DefElem?.defname === 'language')?.DefElem?.arg);
      const body = new Inspector(this.where, ALLOW[fn.signature], name.join('.'));
      inspectBody(body, stmt, language ?? (stmt.sql_body !== undefined ? 'sql' : undefined), fn, `${context}, the body of ${name.join('.')}`);
      this.found.push(...body.found);
      return;
    }
    if (!kinds.has(kind)) {
      const what =
        kind === 'CreateFunctionStmt'
          ? `creates a ${stmt.is_procedure ? 'procedure' : 'function'} inside executable code, where its body is never read`
          : `${kind ?? 'a statement without a kind'}, which the checker doesn't read ${kinds === TOP_LEVEL ? 'in an install file' : 'inside executable code'}`;
      this.report('uninspected', `${context}: ${what}`);
      return;
    }
    this.sql(node, context);
  }

  /** Walks what the parser returns, parse results and lists, down to its nodes, each read by node(). */
  sql(value, context) {
    if (Array.isArray(value)) {
      for (const v of value) this.sql(v, context);
      return;
    }
    if (value === null || typeof value !== 'object') return;
    for (const [key, v] of Object.entries(value)) {
      // A node is an object keyed by its kind, the only keys that start with a capital.
      if (/^[A-Z]/.test(key)) this.node(key, v, context);
      else this.sql(v, context);
    }
  }

  /**
   * Reads one node, failing closed: its kind is one the checker knows (KNOWN), the call, operator,
   * type or relation it names is checked, and so is each of its parts. A part is a scalar (a name,
   * a number, a flag, an enum), a node, a list of nodes, or a node of a fixed type, which the parser
   * writes without its kind (TYPED); any other part is uninspected.
   */
  node(kind, body, context) {
    if (!KNOWN.has(kind)) {
      const what = kind === 'CreateFunctionStmt' ? 'a function created where its body is never read' : `${kind}, which the checker doesn't know`;
      this.report('uninspected', `${context}: ${what}`);
      return;
    }
    if (kind === 'UpdateStmt') this.transition(body?.relation, body?.targetList, context, 'an UPDATE');
    // The update arms of an upsert and of a MERGE write a transition as an UPDATE does.
    if (kind === 'InsertStmt' && body?.onConflictClause?.action === 'ONCONFLICT_UPDATE') {
      this.transition(body.relation, body.onConflictClause.targetList, context, 'an INSERT ... ON CONFLICT DO UPDATE');
    }
    if (kind === 'MergeStmt') {
      for (const w of body?.mergeWhenClauses ?? []) {
        if (w?.MergeWhenClause?.commandType === 'CMD_UPDATE') this.transition(body.relation, w.MergeWhenClause.targetList, context, 'a MERGE ... UPDATE');
      }
    }
    if (kind === 'TruncateStmt') this.truncate(body, context);
    if (kind === 'InsertStmt' || kind === 'MergeStmt') this.write(body, context);
    if (kind === 'FuncCall') this.call(body, context);
    else if (kind === 'A_Expr') this.operation(body, context);
    else if (kind === 'SubLink' && body?.operName !== undefined) this.operator(body.operName, context);
    else if (kind === 'SortBy' && body?.useOp !== undefined) this.operator(body.useOp, context);
    else if (kind === 'Constraint') for (const e of body?.exclusions ?? []) this.operator(e?.List?.items?.[1]?.List?.items, context);
    else if (kind === 'TypeName') this.type(body, context);
    else if (kind === 'RangeVar') this.relation(body, context);
    else if (kind === 'DoStmt') this.doBlock(body, context);
    else if (kind === 'CreateTrigStmt') this.trigger(body, context);
    for (const [part, value] of Object.entries(body ?? {})) {
      if (value === null || typeof value !== 'object') continue;
      if (Array.isArray(value)) {
        for (const item of value) {
          if (isNode(item)) this.sql(item, context);
          else if (!only(item, [])) this.report('uninspected', `${context}: a list in ${kind}.${part} the checker can't read`);
        }
      } else if (isNode(value)) {
        this.sql(value, context);
      } else if (TYPED.has(part)) {
        this.node(TYPED.get(part), value, context);
      } else {
        this.report('uninspected', `${context}: ${kind}.${part}, which the checker doesn't know`);
      }
    }
  }

  /** A call of a function or procedure: Ripresa's own, written with its schema, or on the allow-list. */
  call(fc, context) {
    const names = (fc.funcname ?? []).map(sval);
    if (names.length === 0 || names.length > 2 || names.some((n) => typeof n !== 'string')) {
      this.report('uninspected', `${context}: a function call without a plain name`);
      return;
    }
    const [schema, name] = names.length === 2 ? names : [undefined, names[0]];
    if (SCHEMAS.includes(schema)) return; // its body is read where it's created
    if (schema !== undefined && schema !== 'pg_catalog') {
      this.report('dynamic-sql', `${context}: calls ${names.join('.')}, outside pg_catalog and Ripresa's schemas`);
    } else if (NEVER.test(name)) {
      this.report('dynamic-sql', `${context}: calls ${name}, which runs SQL or reads what a value names`);
    } else if (!LIST.functions.has(name)) {
      this.report('dynamic-sql', `${context}: calls ${name}, which isn't on the allow-list (scripts/check-sql.allow)`);
    } else if (name === 'set_config' || name === 'current_setting') {
      // A setting named at run time could be one a client mustn't read or change.
      const setting = settingName(fc.args?.[0]);
      if (typeof setting !== 'string') this.report('dynamic-sql', `${context}: ${name} of a setting named at run time`);
      else if (name === 'set_config' && /^\s*search_path\s*$/i.test(setting)) this.report('dynamic-sql', `${context}: sets search_path at run time`);
    }
  }

  /** An operator expression: its operator, or the comparisons BETWEEN stands for. */
  operation(expr, context) {
    const between = BETWEEN.get(expr?.kind);
    if (between !== undefined) for (const op of between) this.operator([{ String: { sval: op } }], context);
    else if (OPERATIONS.has(expr?.kind)) this.operator(expr.name, context);
    else this.report('uninspected', `${context}: an operator expression of kind ${expr?.kind}`);
  }

  /** An operator: pg_catalog's, on the allow-list. */
  operator(name, context) {
    const names = (Array.isArray(name) ? name : []).map(sval);
    if (names.length === 0 || names.length > 2 || names.some((n) => typeof n !== 'string')) {
      this.report('uninspected', `${context}: an operator without a plain name`);
    } else if (names.length === 2 && names[0] !== 'pg_catalog') {
      this.report('dynamic-sql', `${context}: operator ${names.join('.')}, outside pg_catalog`);
    } else if (!LIST.operators.has(names.at(-1))) {
      this.report('dynamic-sql', `${context}: operator ${names.at(-1)}, which isn't on the allow-list (scripts/check-sql.allow)`);
    }
  }

  /** A type named with its schema is pg_catalog's or Ripresa's (%TYPE names a column, not a type). */
  type(t, context) {
    const names = (t?.names ?? []).map(sval);
    if (t?.pct_type) return;
    if (names.length === 0 || names.length > 2 || names.some((n) => typeof n !== 'string')) {
      this.report('uninspected', `${context}: a type without a plain name`);
    } else if (names.length === 2 && !TRUSTED.has(names[0])) {
      this.report('dynamic-sql', `${context}: type ${names.join('.')}, outside pg_catalog and Ripresa's schemas`);
    }
  }

  /** A relation named with its schema is pg_catalog's or Ripresa's: a view or policy elsewhere could call anything. */
  relation(r, context) {
    if (r?.catalogname !== undefined || (r?.schemaname !== undefined && !TRUSTED.has(r.schemaname))) {
      const name = [r.catalogname, r.schemaname, r.relname].filter((n) => n !== undefined).join('.');
      this.report('dynamic-sql', `${context}: relation ${name}, outside pg_catalog and Ripresa's schemas`);
    }
  }

  /**
       * The provenance rule (E18): an UPDATE of ripresa.tasks (named with its schema or not) that sets
       * state sets entered_by and entered_at too; an UPDATE of ripresa.attempts that sets outcome is in
       * one of ENDERS.
       */
          transition(r, targetList, context, form) {
        if (r === undefined || (r.schemaname !== undefined && r.schemaname !== 'ripresa')) return;
        const set = new Set((targetList ?? []).map((t) => t?.ResTarget?.name));
        if (r.relname === 'tasks' && set.has('state')) {
          const missing = ['entered_by', 'entered_at'].filter((c) => !set.has(c));
          if (missing.length > 0) {
            this.report('provenance', `${context}: ${form} of ripresa.tasks sets state without ${missing.join(' and ')}: every writer records what made the transition and when, in the same statement (contract, "Observability (E18)")`);
          }
        } else if (r.relname === 'attempts' && set.has('outcome') && !ENDERS.has(this.fn)) {
          this.report('provenance', `${context}: ends an attempt outside ${[...ENDERS].join(' and ')} (${form}): an attempt ends only through ripresa.end_running, so its outcome and the task's entered_by can't disagree`);
        }
      }

      /**
       * The truncate rule (E18): only TRUNCATE_RESET, the trigger that resets the counts with
       * TRUNCATE ripresa.tasks (test installs), truncates, and only the metric tables (TRUNCATED).
       * A TRUNCATE is not MVCC-safe: the reset truncates them so an old snapshot sees them all empty.
       */
      truncate(stmt, context) {
        const names = (stmt?.relations ?? []).map((n) => n?.RangeVar);
        const metric = names.every((r) => r !== undefined && r.catalogname === undefined && (r.schemaname === undefined || r.schemaname === 'ripresa') && TRUNCATED.has(r.relname));
        if (this.fn === TRUNCATE_RESET && metric && names.length > 0) return;
        this.report('truncate', `${context}: a TRUNCATE outside ${TRUNCATE_RESET}'s reset of the metric tables (${[...TRUNCATED].join(', ')})`);
      }

  /** An INSERT or MERGE into ripresa.checkpoints (named with its schema or not): only by a listed writer. */
  write(stmt, context) {
    const r = stmt?.relation;
    if (r?.relname !== 'checkpoints' || (r.schemaname !== undefined && r.schemaname !== 'ripresa')) return;
    if (this.fn !== undefined && LIST.writers.has(this.fn)) return;
    this.report(
      'writer',
      `${context}: writes ripresa.checkpoints, and ${this.fn ?? 'an install statement'} isn't on the checkpoint writers' list (scripts/check-sql.allow): ` +
        'a writer takes the task row lock before it inserts (.ael/versioning.k, invariant.patch_guard)',
    );
  }

  /** A trigger runs its function on the rows it fires for: checked as a call, and named with its schema. */
  trigger(stmt, context) {
    if ((stmt.funcname ?? []).length < 2) this.report('uninspected', `${context}: a trigger function named without its schema`);
    else this.call({ funcname: stmt.funcname }, context);
  }

  doBlock(stmt, context) {
    let body;
    let language = 'plpgsql';
    for (const arg of stmt.args ?? []) {
      const d = arg.DefElem;
      if (d?.defname === 'as') body = sval(d.arg);
      else if (d?.defname === 'language') language = sval(d.arg);
    }
    if (typeof body !== 'string' || language !== 'plpgsql') {
      this.report('uninspected', `${context}: a DO block in ${language ?? 'an unknown language'}`);
      return;
    }
    this.plpgsql(`create function pg_temp.ripresa_do_block() returns void language plpgsql as ${dollarQuote(body)}`, `${context}, DO block`);
  }

  /** Reads a CREATE FUNCTION ... LANGUAGE plpgsql statement with the PL/pgSQL compiler. */
  plpgsql(definition, context) {
    let parsed;
    try {
      parsed = parser.parsePlPgSQLSync(definition);
    } catch (error) {
      this.report('uninspected', `${context}: PL/pgSQL that doesn't compile (${error.message})`);
      return;
    }
    const funcs = parsed?.plpgsql_funcs ?? [];
    if (funcs.length !== 1) {
      this.report('uninspected', `${context}: expected one PL/pgSQL function, found ${funcs.length}`);
      return;
    }
    // Its variables, for the templates in ALLOW; a nested DO block has its own.
    const outer = this.vars;
    this.vars = variables(funcs[0]);
    this.pl(funcs[0], context);
    this.vars = outer;
  }

  /** Walks a PL/pgSQL tree, failing closed: every node known (PL_NODES), every expression parsed, dynamic commands checked. */
  pl(node, context) {
    if (Array.isArray(node)) {
      for (const n of node) this.pl(n, context);
      return;
    }
    if (node === null || typeof node !== 'object') return;
    for (const [key, value] of Object.entries(node)) {
      if (/^[A-Z]/.test(key) && !PL_NODES.has(key)) {
        this.report('uninspected', `${context}: PL/pgSQL ${key.startsWith('PLpgSQL_stmt_') ? 'statement' : 'node'} ${key} at line ${value?.lineno ?? '?'}`);
        continue;
      }
      if (key === 'PLpgSQL_expr') {
        this.expression(value, context);
        continue;
      }
      const dynamic = DYNAMIC[key];
      if (dynamic !== undefined && value?.[dynamic] !== undefined) {
        this.dynamic(value[dynamic], `${context}, line ${value.lineno ?? '?'}`);
        const { [dynamic]: _command, ...rest } = value;
        this.pl(rest, context);
        continue;
      }
      this.pl(value, context);
    }
  }

  /** A PL/pgSQL expression or statement, parsed the way the server parses it. */
  expression(expr, context) {
    const query = expr?.query;
    if (typeof query !== 'string') {
      this.report('uninspected', `${context}: a PL/pgSQL expression without text`);
      return;
    }
    let sql;
    switch (expr.parseMode ?? 0) {
      case 0: // a statement
        sql = query;
        break;
      case 2: // an expression: a SELECT without the keyword
        sql = `SELECT ${query}`;
        break;
      case 3: // assignments: target := expression
      case 4:
      case 5:
        this.assignment(query, context);
        return;
      default:
        this.report('uninspected', `${context}: a PL/pgSQL expression in parse mode ${expr.parseMode}`);
        return;
    }
    this.statements(this.parse(sql, `${context}: the expression`), context);
  }

  /**
   * An assignment, "target := expression" or "target = expression". PostgreSQL's lexer finds the
   * operator: the first := or = outside brackets, since a target is a name followed by fields and
   * subscripts. Each side is then parsed as an expression, so a subscript is checked like any other
   * expression, and a target that isn't a variable, field or element is unread, never skipped.
   */
  assignment(query, context) {
    let tokens;
    try {
      tokens = parser.scanSync(query).tokens;
    } catch (error) {
      this.report('uninspected', `${context}: an assignment the lexer rejects (${error.message}): ${query.slice(0, 80)}`);
      return;
    }
    let depth = 0;
    const op = tokens.find((t) => {
      if (t.text === '[' || t.text === '(') depth++;
      else if (t.text === ']' || t.text === ')') depth--;
      return depth === 0 && (t.text === ':=' || t.text === '=');
    });
    // Token offsets count UTF-8 bytes.
    const bytes = Buffer.from(query, 'utf8');
    const target = op === undefined ? undefined : this.parse(`SELECT ${bytes.subarray(0, op.start).toString('utf8')}`, `${context}: the assignment's target`);
    const select = target?.stmts?.length === 1 ? target.stmts[0].stmt?.SelectStmt : undefined;
    const only = select !== undefined && Object.keys(select).every((k) => ['targetList', 'limitOption', 'op'].includes(k));
    const res = only && select.targetList?.length === 1 ? select.targetList[0].ResTarget : undefined;
    const ref = res !== undefined && res.name === undefined ? (res.val?.A_Indirection?.arg ?? res.val) : undefined;
    if (ref?.ColumnRef === undefined && ref?.ParamRef === undefined) {
      // (A target that doesn't parse has been reported by parse().)
      if (op === undefined || target !== undefined) this.report('uninspected', `${context}: an assignment target the checker can't read: ${query.slice(0, 80)}`);
      return;
    }
    this.sql(target, context);
    this.statements(this.parse(`SELECT ${bytes.subarray(op.end).toString('utf8')}`, `${context}: the expression`), context);
  }

  /**
   * A dynamic command, which PL/pgSQL computes as "SELECT <command>": exactly one string literal,
   * with no clause around it (a FROM or WHERE runs before the command does), whose SQL is checked;
   * or a template ALLOW lists for this function.
   */
  dynamic(node, context) {
    const query = node?.PLpgSQL_expr?.query;
    if (typeof query !== 'string') {
      this.report('uninspected', `${context}: a dynamic command without text`);
      return;
    }
    const tree = this.parse(`SELECT ${query}`, `${context}: the dynamic command`);
    if (tree === undefined) return;
    const value = bare(tree);
    const sql = literal(value);
    if (typeof sql === 'string') {
      this.statements(this.parse(sql, `${context}: the SQL in the EXECUTE literal`), `${context}, inside the EXECUTE literal`);
      return;
    }
    if (!this.template(value?.FuncCall)) this.report('dynamic-sql', `${context}: EXECUTE of ${query.replace(/\s+/g, ' ').trim()}`);
  }

  /** Whether a call is format() with one of ALLOW's templates, filled with exactly its variables, declared with its types. */
  template(fc) {
    if (this.allow === undefined || !only(fc, ['funcname', 'args', 'funcformat', 'location']) || fc.funcformat !== 'COERCE_EXPLICIT_CALL') return false;
    const names = (fc.funcname ?? []).map(sval);
    if (!(names.join('.') === 'format' || names.join('.') === 'pg_catalog.format')) return false;
    const args = fc.args ?? [];
    return this.allow.templates.some(([format, ...fill]) =>
      args.length === fill.length + 1 &&
      literal(args[0]) === format &&
      fill.every((variable, i) => {
        const [name, type] = variable.split(' ');
        const ref = args[i + 1]?.ColumnRef;
        const declared = this.vars?.get(name);
        return only(args[i + 1], ['ColumnRef']) && only(ref, ['fields', 'location']) && ref.fields?.length === 1 &&
          sval(ref.fields[0]) === name && declared?.size === 1 && declared.has(type);
      }));
  }
}

/** Dollar-quotes a body with a tag it doesn't contain. */
function dollarQuote(body) {
  let tag = 'ripresa_body';
  while (body.includes(`$${tag}$`)) tag += '_';
  return `$${tag}$${body}$${tag}$`;
}

/** A PL/pgSQL function's variables, parameters included: each name with the types it's declared with, in any block. */
function variables(fn) {
  const vars = new Map();
  for (const datum of fn?.PLpgSQL_function?.datums ?? []) {
    const d = Object.values(datum ?? {})[0];
    if (typeof d?.refname !== 'string') continue;
    if (!vars.has(d.refname)) vars.set(d.refname, new Set());
    vars.get(d.refname).add(d.datatype?.PLpgSQL_type?.typname);
  }
  return vars;
}

/**
 * Reads the allow-list into LIST, or throws: a line that isn't "function <name> <why>",
 * "operator <name> <why>" or "writer <schema.function> <why>" (or blank, or a # comment), a name
 * listed twice, or an evaluator.
 */
function readAllowList(file) {
  readFileSync(file, 'utf8').split('\n').forEach((line, i) => {
    if (/^\s*(#.*)?$/.test(line)) return;
    const where = `${file} line ${i + 1}`;
    const m = /^(function|operator|writer)\s+(\S+)\s+(\S.*)$/.exec(line);
    if (m === null) throw new Error(`${where}: expected "function <name> <why>", "operator <name> <why>" or "writer <schema.function> <why>"`);
    const [, kind, name, why] = m;
    const list = { function: LIST.functions, operator: LIST.operators, writer: LIST.writers }[kind];
    if (kind === 'writer' && !/^ripresa(_v1)?\.[a-z_][a-z0-9_]*$/.test(name)) throw new Error(`${where}: a writer is a function named with its schema, ripresa or ripresa_v1`);
    if (list.has(name)) throw new Error(`${where}: ${kind} ${name} is listed twice`);
    if (kind === 'function' && NEVER.test(name)) throw new Error(`${where}: ${name} runs SQL or reads what a value names, so it can't be allowed`);
    list.set(name, why);
  });
}

/**
 * The CREATE FUNCTION the PL/pgSQL compiler reads for a function: its body and its parameters'
 * names and modes. The compiler here has no catalog: it takes a type it doesn't know for a record,
 * which serves Ripresa's composites, but an array of records can't be returned or read INTO beside
 * other targets. So arrays of types outside pg_catalog become text[], in the signature and in the
 * body: types decide only what a value may hold at run time, never which statements or SQL the
 * body contains.
 */
function plpgsqlDefinition(fn) {
  const typeOf = (t) => (t.catalog || !t.array ? t.type : 'text[]');
  const modes = { i: '', o: 'out ', b: 'inout ', v: 'variadic ', t: 'out ' };
  const params = (fn.args ?? []).map((a) => `${modes[a.mode] ?? '?'}${a.name ? `"${a.name.replaceAll('"', '""')}" ` : ''}${typeOf(a)}`);
  const out = (fn.args ?? []).some((a) => ['o', 'b', 't'].includes(a.mode));
  const result = out ? 'record' : typeOf({ type: fn.rettype, catalog: fn.ret_catalog, array: fn.ret_array });
  return `create function pg_temp.ripresa_check(${params.join(', ')}) returns ${fn.retset ? 'setof ' : ''}${result} ` +
    `language plpgsql as ${dollarQuote(arraysAsText(fn.src ?? ''))}`;
}

/**
 * A PL/pgSQL body with every array of a schema-qualified type outside pg_catalog written as text[],
 * found with PostgreSQL's lexer, so strings and comments stay as they are. Empty brackets follow a
 * type, never an expression, so no call or SQL changes.
 */
function arraysAsText(body) {
  let tokens;
  try {
    tokens = parser.scanSync(body).tokens;
  } catch {
    return body; // the compiler reports it
  }
  const name = (t) => t !== undefined && /^([A-Za-z_][A-Za-z0-9_$]*|"([^"]|"")+")$/.test(t.text);
  const bytes = Buffer.from(body, 'utf8');
  const parts = [];
  let at = 0;
  for (let i = 0; i + 4 < tokens.length; i++) {
    const [schema, dot, type, open, close] = tokens.slice(i, i + 5);
    if (name(schema) && dot.text === '.' && name(type) && open.text === '[' && close.text === ']' && !/^"?pg_catalog"?$/i.test(schema.text)) {
      parts.push(bytes.subarray(at, schema.start), Buffer.from('text[]'));
      at = close.end;
      i += 4;
    }
  }
  parts.push(bytes.subarray(at));
  return Buffer.concat(parts).toString('utf8');
}

/** What plpgsqlDefinition needs, and the signature ALLOW is keyed by, from a CREATE FUNCTION as an install file writes it. */
function writtenFunction(create) {
  const modes = { FUNC_PARAM_IN: 'i', FUNC_PARAM_DEFAULT: 'i', FUNC_PARAM_OUT: 'o', FUNC_PARAM_INOUT: 'b', FUNC_PARAM_VARIADIC: 'v', FUNC_PARAM_TABLE: 't' };
  // pg_catalog's names for the types the signature shows otherwise (format_type's).
  const shown = { int2: 'smallint', int4: 'integer', int8: 'bigint', bool: 'boolean', float4: 'real', float8: 'double precision', varchar: 'character varying', bpchar: 'character', timestamptz: 'timestamp with time zone', timestamp: 'timestamp without time zone' };
  const typeOf = (t) => {
    const names = (t?.names ?? []).map(sval);
    const array = (t?.arrayBounds ?? []).length > 0;
    if (t?.pct_type) return { type: 'text', catalog: true, array: false, shown: '?' }; // a column's type
    const catalog = names.length === 1 || names[0] === 'pg_catalog';
    const base = catalog ? names.at(-1) : names.join('.');
    return { type: `${names.join('.')}${array ? '[]' : ''}`, catalog, array, shown: `${shown[base] ?? base}${array ? '[]' : ''}` };
  };
  const params = (create.parameters ?? []).map((p) => ({ mode: modes[p.FunctionParameter?.mode] ?? '?', name: p.FunctionParameter?.name ?? '', ...typeOf(p.FunctionParameter?.argType) }));
  const src = (create.options ?? []).find((o) => o.DefElem?.defname === 'as')?.DefElem?.arg?.List?.items?.map(sval);
  const ret = create.returnType === undefined ? { type: 'void', catalog: true, array: false } : typeOf(create.returnType);
  return {
    signature: `${(create.funcname ?? []).map(sval).join('.')}(${params.filter((a) => ['i', 'b', 'v'].includes(a.mode)).map((a) => a.shown).join(',')})`,
    args: params,
    rettype: ret.type,
    ret_catalog: ret.catalog,
    ret_array: ret.array,
    retset: create.returnType?.setof === true,
    src: src?.length === 1 ? src[0] : undefined,
  };
}

/**
 * Reads a function's body: PL/pgSQL with the compiler (fn holds what plpgsqlDefinition needs), SQL
 * statement by statement, a SQL-standard body as parsed with its CREATE FUNCTION.
 */
function inspectBody(ins, create, language, fn, context) {
  if (language === 'plpgsql') {
    if (typeof fn.src !== 'string') ins.report('uninspected', `${context}: a PL/pgSQL body the checker can't find`);
    else ins.plpgsql(plpgsqlDefinition(fn), context);
  } else if (language === 'sql') {
    const body = create.sql_body;
    if (body?.ReturnStmt !== undefined) {
      // A SQL-standard body, parsed with the definition: RETURN and an expression ...
      ins.sql(body, context);
    } else if (body !== undefined) {
      // ... or BEGIN ATOMIC and its statements.
      const lists = body.List?.items;
      if (!Array.isArray(lists) || !lists.every((l) => l?.List !== undefined)) {
        ins.report('uninspected', `${context}: a SQL-standard body the checker can't read`);
      } else {
        for (const list of lists) for (const s of list.List.items ?? []) ins.statement(s, context);
      }
    } else {
      const as = (create.options ?? []).find((o) => o.DefElem?.defname === 'as')?.DefElem?.arg;
      const src = as?.List?.items?.map(sval);
      if (src === undefined || src.length !== 1 || typeof src[0] !== 'string') {
        ins.report('uninspected', `${context}: a SQL body the checker can't find`);
      } else {
        ins.statements(ins.parse(src[0], context), context);
      }
    }
  } else {
    ins.report('uninspected', `${context}: language ${language ?? 'unknown'}, which this checker can't read`);
  }
}

/** Checks one installed function: its body, and its parameters' defaults. */
function inspectFunction(fn) {
  const ins = new Inspector(fn.signature, ALLOW[fn.signature], fn.signature.slice(0, fn.signature.indexOf('(')));
  if (fn.kind === 'a' || typeof fn.def !== 'string') {
    ins.report('uninspected', `an aggregate or a function without a definition`);
    return ins.found;
  }
  const tree = ins.parse(fn.def, 'the definition');
  if (tree === undefined) return ins.found;
  const create = tree.stmts?.length === 1 ? tree.stmts[0].stmt?.CreateFunctionStmt : undefined;
  if (create === undefined) {
    ins.report('uninspected', 'a definition that is not one CREATE FUNCTION');
    return ins.found;
  }
  // A parameter default runs in every call that omits the argument.
  ins.sql(create.parameters ?? [], 'a parameter default');
  inspectBody(ins, create, fn.language, fn, 'the body');
  return ins.found;
}

/** The line a statement starts on (offset in UTF-8 bytes, as the parser gives it), past the whitespace and line comments before it. */
function lineOf(text, offset) {
  let i = Buffer.from(text, 'utf8').subarray(0, offset).toString('utf8').length;
  for (;;) {
    while (i < text.length && /\s/.test(text[i])) i++;
    if (!text.startsWith('--', i)) break;
    const nl = text.indexOf('\n', i);
    i = nl < 0 ? text.length : nl + 1;
  }
  return text.slice(0, i).split('\n').length;
}

/**
 * Reads every statement of the install files (TOP_LEVEL): the DO blocks, code the install runs once
 * and pg_proc never keeps; the functions as written, a body a later file replaces included; and the
 * expressions in the DDL (defaults, checks, index expressions, views, triggers).
 */
function inspectFiles(dir) {
  const found = [];
  for (const file of readdirSync(dir).filter((f) => f.endsWith('.sql')).sort()) {
    const text = readFileSync(join(dir, file), 'utf8');
    const ins = new Inspector(file);
    const tree = ins.parse(text, 'the file');
    for (const raw of tree?.stmts ?? []) {
      ins.where = `${file} line ${lineOf(text, raw.stmt_location ?? 0)}`;
      ins.statement(raw.stmt, 'a statement', TOP_LEVEL);
    }
    found.push(...ins.found);
  }
  return found;
}

async function check(client, sqlDir) {
  const violations = [];
  // Every name written schema-qualified, whatever the role's default path.
  await client.query('set search_path = pg_catalog');
  const { rows: fns } = await client.query(
    `select p.oid::regprocedure::text as signature, n.nspname as schema, l.lanname as language, p.prokind as kind,
            case when p.prokind <> 'a' then pg_get_functiondef(p.oid) end as def, p.prosrc as src, p.proretset as retset,
            format_type(p.prorettype, null) as rettype, rt.typnamespace = 'pg_catalog'::regnamespace as ret_catalog,
            rt.typcategory = 'A' as ret_array,
            (select json_agg(json_build_object(
                      'mode', coalesce(p.proargmodes[a.i], 'i'), 'name', coalesce(p.proargnames[a.i], ''),
                      'type', format_type(t.oid, null), 'catalog', t.typnamespace = 'pg_catalog'::regnamespace,
                      'array', t.typcategory = 'A') order by a.i)
               from unnest(coalesce(p.proallargtypes, p.proargtypes::oid[])) with ordinality as a (type, i)
               join pg_type t on t.oid = a.type) as args,
            p.prosecdef as secdef, p.proconfig as config
       from pg_proc p join pg_namespace n on n.oid = p.pronamespace join pg_language l on l.oid = p.prolang
       join pg_type rt on rt.oid = p.prorettype
      where n.nspname = any ($1) order by 2, 1`,
    [SCHEMAS],
  );
  for (const fn of fns) {
    violations.push(...inspectFunction(fn));
    if (fn.schema === 'ripresa_v1' && !(fn.secdef && (fn.config ?? []).includes(SEARCH_PATH))) {
      violations.push(`definer ${fn.signature}: must be SECURITY DEFINER with SET ${SEARCH_PATH.replace('=', ' = ')}`);
    }
    if (fn.schema !== 'ripresa_v1' && fn.secdef && !(fn.signature in DEFINERS && (fn.config ?? []).includes('search_path=pg_catalog, pg_temp'))) {
      violations.push(`definer ${fn.signature}: only ripresa_v1 functions may be SECURITY DEFINER`);
    }
  }
  violations.push(...inspectFiles(sqlDir));
  const { rows: grants } = await client.query(
    `select 'schema ' || n.nspname as object from pg_namespace n
      where n.nspname = any ($1) and (has_schema_privilege('public', n.oid, 'usage') or has_schema_privilege('public', n.oid, 'create'))
     union all
     select 'function ' || p.oid::regprocedure::text from pg_proc p join pg_namespace n on n.oid = p.pronamespace
      where n.nspname = any ($1) and has_function_privilege('public', p.oid, 'execute')
     union all
     select 'relation ' || c.oid::regclass::text from pg_class c join pg_namespace n on n.oid = c.relnamespace
      where n.nspname = any ($1)
        and case when c.relkind in ('r', 'p', 'v', 'm', 'f')
                 then has_table_privilege('public', c.oid, 'select,insert,update,delete,truncate,references,trigger') end
     union all
     select 'sequence ' || c.oid::regclass::text from pg_class c join pg_namespace n on n.oid = c.relnamespace
      where n.nspname = any ($1)
        and case when c.relkind = 'S' then has_sequence_privilege('public', c.oid, 'usage,select,update') end
     union all
     select 'type ' || t.oid::regtype::text from pg_type t join pg_namespace n on n.oid = t.typnamespace
      where n.nspname = any ($1) and has_type_privilege('public', t.oid, 'usage')
     order by 1`,
    [SCHEMAS],
  );
  for (const g of grants) violations.push(`public ${g.object}: PUBLIC must have no privilege here`);
  return { checked: fns.length, violations };
}

function engineFiles(dir) {
  return readdirSync(dir).filter((f) => f.endsWith('.sql')).sort().map((f) => ({ name: f, text: readFileSync(join(dir, f), 'utf8') }));
}

async function connect(url) {
  const client = new pg.Client({ connectionString: url, application_name: 'ripresa-check-sql', connectionTimeoutMillis: 10_000 });
  client.on('error', () => {});
  await client.connect();
  return client;
}

function options(args) {
  const opts = {};
  for (let i = 0; i < args.length; i += 2) {
    const [flag, value] = [args[i], args[i + 1]];
    if (!['--url', '--sql-dir'].includes(flag) || value === undefined || value === '' || flag.slice(2) in opts) return undefined;
    opts[flag.slice(2)] = value;
  }
  return opts;
}

async function main() {
  const opts = options(process.argv.slice(2));
  if (opts === undefined) {
    console.error('usage: check-sql.sh [--url <database url>] [--sql-dir <dir>]');
    return 2;
  }
  const sqlDir = resolve(opts['sql-dir'] ?? join(root, 'sql', 'ripresa'));
  readAllowList(ALLOW_FILE);
  await parser.loadModule();
  let url = opts.url;
  let scratch;
  const admin = process.env.RIPRESA_TEST_ADMIN_URL ?? 'postgresql://ripresa:ripresa@127.0.0.1:55440/postgres';
  if (url === undefined) {
    // A name the e2e harness's stale cleanup recognises, in case this run dies before dropping it.
    scratch = `t_${Date.now()}_${randomBytes(4).toString('hex')}`;
    const a = await connect(admin);
    await a.query(`create database "${scratch}"`).finally(() => a.end());
    const u = new URL(admin);
    u.pathname = `/${scratch}`;
    url = u.toString();
    const installer = await connect(url);
    try {
      await installer.query('begin');
      for (const file of engineFiles(sqlDir)) {
        await installer.query(file.text).catch((e) => {
          throw new Error(`${join(sqlDir, file.name)}: ${e.message}`);
        });
      }
      await installer.query('commit');
    } finally {
      await installer.end();
    }
  }
  try {
    const client = await connect(url);
    const { checked, violations } = await check(client, sqlDir).finally(() => client.end());
    const where = scratch === undefined ? new URL(url).pathname.slice(1) : `a scratch install of ${opts['sql-dir'] ?? 'sql/ripresa'}`;
    for (const v of violations) console.log(`check-sql: ${v}`);
    console.log(`check-sql: ${checked} functions in ${where}: ${violations.length === 0 ? 'ok' : `${violations.length} violations`}`);
    for (const [fn, { why }] of Object.entries(ALLOW)) console.log(`check-sql: allowed dynamic SQL in ${fn}: ${why}`);
    return violations.length === 0 ? 0 : 1;
  } finally {
    if (scratch !== undefined) {
      const a = await connect(admin);
      await a.query(`drop database if exists "${scratch}" with (force)`).finally(() => a.end());
    }
  }
}

main().then(
  (code) => process.exit(code),
  (error) => {
    console.error(`check-sql: could not run: ${error.message}`);
    process.exit(2);
  },
);
