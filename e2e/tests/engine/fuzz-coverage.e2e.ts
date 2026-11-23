// E03 Done-when 3's coverage check: every installed ripresa_v1 function is drawn by a seeded
// generator (generative.e2e.ts, generative-families.e2e.ts), listed by value-profile.e2e.ts, or
// excluded here with the reason it needn't be: a pure read, an operator's read, or an administrator's
// call whose inputs no claim, transition or tick reads. A new function without a place fails, so it
// gets one before it ships.
//
// What a file draws is read from its source: every `ripresa_v1.<name>` it names, and every Engine
// helper it calls (`e.tick(...)` names tick, helpers.ts's Engine methods below).

import { readFileSync } from 'node:fs';
import { join } from 'node:path';

import { expect, test } from '../../fixtures/index.ts';
import { E2E_DIR } from '../../support/paths.ts';

const GENERATORS = ['tests/engine/generative.e2e.ts', 'tests/engine/generative-families.e2e.ts'];
const LISTED = ['tests/engine/value-profile.e2e.ts'];

/** helpers.ts's Engine methods, by the function each calls. */
const ENGINE_HELPERS: Record<string, string> = {
  putQueue: 'put_queue',
  enqueue: 'enqueue',
  claim: 'claim',
  claimOne: 'claim',
  renew: 'renew',
  complete: 'complete',
  fail: 'fail',
  release: 'release',
  acknowledgeCancel: 'acknowledge_cancel',
  quarantine: 'quarantine',
  putCheckpoint: 'put_checkpoint',
  sleep: 'sleep',
  checkpoints: 'checkpoints',
  tick: 'tick',
  cancel: 'cancel',
  task: 'task',
};

const PURE = 'a pure read: it writes nothing a claim, a transition or tick reads';
const OPERATOR = "an operator's read (E19): it writes nothing a claim, a transition or tick reads";
/** Every function no generator draws, with why it needn't be. */
const EXCLUDED: Record<string, string> = {
  hello: "a stateless handshake: it validates the client's description and keeps nothing (contract section 5)",
  protocol_range: PURE,
  engine_database: PURE,
  result_channel: `${PURE} (a channel's name and a switch)`,
  stream_channel: `${PURE} (a channel's name and a switch)`,
  task_detail: OPERATOR,
  find_tasks_by_key: OPERATOR,
  list_tasks: OPERATOR,
  task_counts: OPERATOR,
  list_queues: OPERATOR,
  queue: OPERATOR,
  list_workers: OPERATOR,
  list_schedules: OPERATOR,
  ready_versions: OPERATOR,
  worker_health: OPERATOR,
  maintenance_lag: OPERATOR,
  role_map: OPERATOR,
  schema_migrations: OPERATOR,
  history_status: OPERATOR,
  metrics: `${OPERATOR}; p_fresh refreshes the metrics' own cut, which no claim, transition or tick reads`,
  demand: OPERATOR,
  explain: OPERATOR,
  flow_status: OPERATOR,
  version_inventory: OPERATOR,
  drain_status: `${OPERATOR}; it records the barrier's horizon on the drain's own row, read only by drain_status, and refuses REPEATABLE READ, SERIALIZABLE and a transaction holding an xid (25000)`,
  schedule: `${PURE} (a schedule's row)`,
  next_fire_times: `${PURE} (fire times computed as put_schedule's, which the generator draws)`,
  configure_grants: "the owner's call: role grants (E20), read by no claim, transition or tick",
};

/** The ripresa_v1 functions a test file names, directly or through an Engine helper. */
function drawnBy(file: string): Set<string> {
  const source = readFileSync(join(E2E_DIR, file), 'utf8');
  const names = new Set<string>();
  for (const m of source.matchAll(/ripresa_v1\.([a-z_0-9]+)/g)) names.add(m[1] as string);
  for (const m of source.matchAll(/\be\.([A-Za-z]+)\(/g)) {
    const fn = ENGINE_HELPERS[m[1] as string];
    if (fn) names.add(fn);
  }
  return names;
}

test('every ripresa_v1 function is drawn by a generator, listed by the value profile test, or excluded with a reason', async ({ db }) => {
  const installed = (
    await db.pool.query<{ name: string }>(
      `select distinct p.proname as name from pg_catalog.pg_proc as p
       join pg_catalog.pg_namespace as n on n.oid = p.pronamespace
       where n.nspname = 'ripresa_v1' order by 1`,
    )
  ).rows.map((r) => r.name);
  const drawn = new Set(GENERATORS.flatMap((f) => [...drawnBy(f)]));
  const listed = new Set(LISTED.flatMap((f) => [...drawnBy(f)]));

  // Without a place: neither drawn, listed nor excluded.
  const placeless = installed.filter((f) => !drawn.has(f) && !listed.has(f) && !(f in EXCLUDED));
  expect({ placeless }).toEqual({ placeless: [] });
  // Every name the files and the exclusions give is installed, so none of them goes stale.
  const unknown = [...drawn, ...listed, ...Object.keys(EXCLUDED)].filter((f) => !installed.includes(f));
  expect({ unknown: [...new Set(unknown)].sort() }).toEqual({ unknown: [] });
  // An exclusion is for a function no generator draws: one that is drawn needs none.
  expect({ excludedButDrawn: Object.keys(EXCLUDED).filter((f) => drawn.has(f)) }).toEqual({ excludedButDrawn: [] });
  // Not vacuous: the generators draw most of the surface.
  expect({ drawn: drawn.size > 50, installed: installed.length > 80 }).toEqual({ drawn: true, installed: true });
});
