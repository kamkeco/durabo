// migrate(): install the engine when it's absent, and refuse an incompatible one.
//
// Before 0.1 the engine has no upgrades (core contract, section 1): migrate installs every file of
// sql/durabo in lexical order, in one transaction, under an advisory lock, when the database has
// no Durabo; otherwise it checks that protocol_range() includes this SDK's protocol and that every
// function this SDK calls exists, so a partial or foreign install is refused instead of failing
// later. The SQL files are read from the repository for now (or `sqlDir`, or DURABO_SQL_DIR);
// packaging them with the SDK comes later.

import { createHash } from 'node:crypto';
import { existsSync, readdirSync, readFileSync, statSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

import type pg from 'pg';

import { isTransient, mapDbError } from './dberrors.ts';
import { ProtocolMismatchError, DuraboError, ValueProfileError } from './errors.ts';
import { PROTOCOL } from './profile.ts';
import { PROTOCOL_RANGE } from './sql.ts';

const LOCK = "select pg_advisory_xact_lock(hashtext('durabo.migrate'))";
const STATE = `
select exists (select 1 from pg_namespace where nspname in ('durabo', 'durabo_v1')) as has_schema,
       coalesce(array_agg(p.proname::text) filter (where p.proname is not null), '{}') as functions
from pg_namespace n left join pg_proc p on p.pronamespace = n.oid
where n.nspname = 'durabo_v1'`;
const RECORD_HASH = 'update durabo.installation set source_hash = $1 where source_hash is null';
const INSTALLATION = `
select to_regclass('durabo.installation') is not null as has_table,
       to_regnamespace('durabo') is not null as has_durabo, to_regnamespace('durabo_v1') is not null as has_v1`;
const INSTALLATION_ROW = 'select protocol from durabo.installation order by installed_at desc limit 1';

/** Every durabo_v1 function this SDK calls. */
export const REQUIRED_FUNCTIONS: readonly string[] = [
  'protocol_range', 'enqueue', 'enqueue_many', 'cancel', 'task', 'register_worker', 'heartbeat_worker', 'claim', 'renew',
  'complete', 'fail', 'release', 'acknowledge_cancel', 'quarantine', 'checkpoints', 'put_checkpoint', 'sleep', 'tick',
];

export interface MigrateOptions {
  /** Where the engine's .sql files are. Default: DURABO_SQL_DIR, or sql/durabo in the repository. */
  readonly sqlDir?: string;
}

/** Where the engine's SQL files are: the argument, DURABO_SQL_DIR, or the repository's sql/durabo. */
export function sqlDir(explicit?: string): string {
  if (explicit !== undefined) return explicit;
  const env = process.env.DURABO_SQL_DIR;
  if (env) return env;
  let dir = dirname(fileURLToPath(import.meta.url));
  for (;;) {
    const candidate = join(dir, 'sql', 'durabo');
    if (existsSync(candidate) && statSync(candidate).isDirectory()) return candidate;
    const parent = resolve(dir, '..');
    if (parent === dir) break;
    dir = parent;
  }
  throw new DuraboError("can't find the engine's SQL files (sql/durabo); pass sqlDir or set DURABO_SQL_DIR");
}

export function engineFiles(directory: string): Array<{ name: string; text: string }> {
  const names = readdirSync(directory).filter((name) => name.endsWith('.sql')).sort();
  if (names.length === 0) throw new DuraboError(`no .sql files in ${directory}`);
  return names.map((name) => ({ name, text: readFileSync(join(directory, name), 'utf8') }));
}

/** The digest the e2e harness keys its templates with. */
export function sourceHash(files: ReadonlyArray<{ name: string; text: string }>): string {
  const digest = createHash('sha256');
  for (const { name, text } of files) digest.update(`${name}\0${text}\0`);
  return digest.digest('hex').slice(0, 16);
}

/** Throws unless the row of protocol_range() includes this SDK's protocol. */
export function checkProtocol(row: { min?: unknown; max?: unknown } | undefined): void {
  if (row === undefined) throw new ProtocolMismatchError('protocol_range() returned nothing');
  const low = Number(row.min);
  const high = Number(row.max);
  if (!(low <= PROTOCOL && PROTOCOL <= high)) {
    throw new ProtocolMismatchError(`the database speaks protocols ${low}..${high}; this SDK speaks ${PROTOCOL}`);
  }
}

function missingFunctions(present: readonly string[]): string[] {
  const have = new Set(present);
  return REQUIRED_FUNCTIONS.filter((name) => !have.has(name));
}

/**
 * Installs the engine on `client` if the database has none; returns true when it installed.
 * `client` must not be inside a transaction: migrate runs its own.
 */
export async function migrate(client: pg.ClientBase, options: MigrateOptions = {}): Promise<boolean> {
  await client.query('begin');
  try {
    await client.query(LOCK);
    const state = (await client.query<{ has_schema: boolean; functions: string[] }>(STATE)).rows[0];
    if (state === undefined) throw new DuraboError('could not read the catalog');
    if (state.has_schema) {
      const partial = 'a partial or foreign install; drop the durabo and durabo_v1 schemas to reinstall (before 0.1 there are no upgrades)';
      const parts = (await client.query<{ has_table: boolean; has_durabo: boolean; has_v1: boolean }>(INSTALLATION)).rows[0];
      if (!parts?.has_durabo || !parts.has_v1) throw new ProtocolMismatchError(`only one of the durabo and durabo_v1 schemas exists: ${partial}`);
      if (!parts.has_table) throw new ProtocolMismatchError(`the database has Durabo's schemas but no durabo.installation table: ${partial}`);
      const installed = (await client.query<{ protocol: number }>(INSTALLATION_ROW)).rows[0];
      if (installed === undefined) throw new ProtocolMismatchError(`durabo.installation has no row: ${partial}`);
      if (!state.functions.includes('protocol_range')) {
        throw new ProtocolMismatchError(`the database has Durabo's schemas without durabo_v1.protocol_range(): ${partial}`);
      }
      checkProtocol((await client.query<{ min: number; max: number }>(PROTOCOL_RANGE)).rows[0]);
      const missing = missingFunctions(state.functions);
      if (missing.length > 0) throw new ProtocolMismatchError(`the installed engine lacks durabo_v1.${missing.join(', durabo_v1.')}: ${partial}`);
      await client.query('commit');
      return false;
    }
    const files = engineFiles(sqlDir(options.sqlDir));
    for (const { name, text } of files) {
      try {
        await client.query(text);
      } catch (err) {
        // 40001 and 40P01 stay themselves, so the caller reruns the whole install (re-review R2).
        if (isTransient(err)) throw err;
        // Input PostgreSQL rejected stays a ValueProfileError with its SQLSTATE (re-review R3-5).
          const mapped = mapDbError(err);
        if (mapped instanceof ValueProfileError) throw new ValueProfileError(`sql/durabo/${name}: ${mapped.field}`, mapped.problem, mapped.sqlstate);
        throw new DuraboError(`sql/durabo/${name}: ${err instanceof Error ? err.message : String(err)}`, { cause: err });
      }
    }
    checkProtocol((await client.query<{ min: number; max: number }>(PROTOCOL_RANGE)).rows[0]);
    const after = (await client.query<{ has_schema: boolean; functions: string[] }>(STATE)).rows[0];
    const missing = missingFunctions(after?.functions ?? []);
    if (missing.length > 0) throw new ProtocolMismatchError(`the engine files lack durabo_v1.${missing.join(', durabo_v1.')}`);
    await client.query(RECORD_HASH, [sourceHash(files)]);
    await client.query('commit');
    return true;
  } catch (err) {
    await client.query('rollback').catch(() => undefined);
    throw err;
  }
}

