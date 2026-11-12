// The randomised soak's runner (E15, Done-when line 2; release gate 3): the workload (workload.ts)
// under the fault scheduler (faults.ts), the checks (checks.ts) running all along, then a quiet
// period in which every fault ends, nothing new starts and everything settles, then every check
// once more. It writes a report, JSON and markdown, with the seed, the counts by feature, fault and
// outcome, every check's runs over time, the sizes, and on a violation the exact evidence and the
// command that replays the seed. A violation stops the soak at once: workers are killed where they
// stand and the database is kept, renamed soak_<seed>_<time>, for inspection.
//
//   RIPRESA_SOAK_SECONDS        how long faults and work run (default 300); S11 runs 86,400
//   RIPRESA_SOAK_QUIET_SECONDS  the quiet period's bound (default 240: the slowest task's settling,
//                               then retention and its recheck of kept tasks)
//   RIPRESA_E2E_SEED            the seed (default: a fresh one, printed and in the report)
//   RIPRESA_SOAK_FAULT_SCALE    every fault rate times this (default 1; 0: no faults)
//   RIPRESA_SOAK_CLOCK_JUMPS=1  inject clock jumps too (I2 and I4 are then left out of the checks)
//   RIPRESA_SOAK_OUT            where the report goes (default e2e/.e2e/soak/<time>-<seed>/)

import { mkdirSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';

import type { TestDb } from '../../fixtures/db.ts';
import type { InvariantChecks } from '../../fixtures/invariants.ts';
import type { Network } from '../../fixtures/network.ts';
import type { PythonScripts } from '../../fixtures/python.ts';
import type { TypeScriptScripts } from '../../fixtures/typescript.ts';
import { resolveSeed } from '../../support/random.ts';
import { sleep } from '../../support/wait.ts';
import { Checks, type ChecksOptions, type CheckRun, DEFAULT_CHECKS, EXPECTED_ERRORS, GROWS_BY_DESIGN, type SizeSample } from './checks.ts';
import { DEFAULT_RATES, type FaultOptions, FaultScheduler, type FaultRates } from './faults.ts';
import { Fleet, type FleetOptions } from './fleet.ts';
import { Journal, type JournalEvent, type Violation } from './journal.ts';
import { DEFAULT_WORKLOAD, setUp, Workload, type WorkloadOptions } from './workload.ts';

export const SOAK_QUEUES = ['soak_py', 'soak_py_keyed', 'soak_py_kids', 'soak_ts', 'soak_ts_keyed', 'soak_ts_kids'];

export interface SoakOptions {
  readonly seed: number;
  readonly seconds: number;
  readonly quietSeconds: number;
  readonly fleet: FleetOptions;
  readonly faults: FaultOptions;
  readonly workload: WorkloadOptions;
  readonly checks: Omit<ChecksOptions, 'queues'>;
  readonly outDir: string;
  /** Progress lines and the interim report, this often. */
  readonly progressEveryMs: number;
}

export interface SoakDeps {
  readonly db: TestDb;
  readonly invariants: InvariantChecks;
  readonly network: Network;
  readonly python: PythonScripts;
  readonly typescript: TypeScriptScripts;
}

export interface SoakReport {
  readonly seed: number;
  readonly replay: string;
  readonly ok: boolean;
  readonly startedAt: string;
  readonly endedAt: string;
  readonly phase: 'running' | 'quiet' | 'done' | 'stopped';
  readonly durationMs: number;
  readonly options: Omit<SoakOptions, 'outDir'>;
  readonly engine: { readonly server: string; readonly database: string };
  readonly enqueued: number;
  readonly unfinished: number;
  /** The most tasks the engine held at once, live and finished (both places of E17's layout). */
  readonly maxPopulation: number;
  /** The most live tasks (ripresa.tasks) at once. */
  readonly maxLive: number;
  readonly counts: {
    readonly features: Record<string, number>;
    readonly faults: Record<string, number>;
    readonly killPoints: Record<string, number>;
    readonly outcomes: Record<string, number>;
    readonly fleet: Record<string, number>;
    readonly other: Record<string, number>;
  };
  readonly expectedErrors: Record<string, number>;
  readonly checks: Record<string, { runs: number; failed: number; maxMs: number; series: readonly CheckRun[] }>;
  readonly sizes: readonly SizeSample[];
  readonly growsByDesign: Readonly<Record<string, string>>;
  readonly violations: readonly Violation[];
  readonly kept?: { readonly database: string; readonly url: string };
  readonly events: readonly JournalEvent[];
}

function num(text: string | undefined, fallback: number): number {
  if (text === undefined || text.trim() === '') return fallback;
  const value = Number(text);
  if (!Number.isFinite(value) || value < 0) throw new Error(`not a non-negative number: ${JSON.stringify(text)}`);
  return value;
}

/** The soak's options from the environment (see the header), over the defaults. */
export function soakOptionsFromEnv(env: NodeJS.ProcessEnv = process.env, root = join(import.meta.dirname, '..', '..', '.e2e', 'soak')): SoakOptions {
  const { seed } = resolveSeed(env);
  const seconds = num(env.RIPRESA_SOAK_SECONDS, 300);
  const scale = num(env.RIPRESA_SOAK_FAULT_SCALE, 1);
  const leaseMs = 10_000;
  const rates = Object.fromEntries(
    Object.entries(DEFAULT_RATES).map(([kind, rate]) => [kind, kind === 'clock-jump' ? (env.RIPRESA_SOAK_CLOCK_JUMPS === '1' ? 0.5 * scale : 0) : rate * scale]),
  ) as unknown as FaultRates;
  const stamp = new Date().toISOString().replace(/[:.]/g, '-');
  return {
    seed,
    seconds,
    quietSeconds: num(env.RIPRESA_SOAK_QUIET_SECONDS, 240),
    fleet: { python: 2, typescript: 2, leaseMs, concurrency: 8, restartMaxMs: 3_000, notifications: { drop: 0.1, duplicate: 0.1, reorder: 0.1, seed } },
    faults: { rates, killPointShare: 0.5, killPointMaxAt: 40, leaseMs },
    workload: DEFAULT_WORKLOAD,
    checks: rates['clock-jump'] > 0 ? { ...DEFAULT_CHECKS, leaseMs, skipInvariants: { ids: ['I2', 'I4'], why: 'clock jumps: I2 and I4 compare fence_now() samples, which hold only on a clock that never runs backwards' } } : { ...DEFAULT_CHECKS, leaseMs },
    outDir: env.RIPRESA_SOAK_OUT ?? join(root, `${stamp}-${seed}`),
    progressEveryMs: 60_000,
  };
}

/** Runs a soak and returns its report, also written to options.outDir (report.json, report.md). */
export async function runSoak(deps: SoakDeps, options: SoakOptions): Promise<SoakReport> {
  const { db } = deps;
  const seed = options.seed;
  const journal = new Journal((line) => console.log(line));
  mkdirSync(options.outDir, { recursive: true });
  console.log(`soak: seed ${seed}, ${options.seconds} s, report in ${options.outDir}; replay with RIPRESA_E2E_SEED=${seed}`);
  await setUp(db, options.workload.retentionMs);
  const [server] = await db.query<{ v: string }>('select version() as v');
  const fleet = new Fleet({ ...deps, journal, seed }, options.fleet);
  const faults = new FaultScheduler({ db, fleet, journal, seed }, options.faults);
  const checks = new Checks(
    { ...deps, fleet, journal, struck: (process, at, kinds, lookbackMs) => faults.struck(process, at, kinds, lookbackMs) },
    { ...options.checks, queues: SOAK_QUEUES },
  );
  const workload = new Workload({ db, fleet, journal, seed }, options.workload);
  const started = Date.now();
  let phase: SoakReport['phase'] = 'running';
  let quietAt = started + options.seconds * 1_000;
  let kept: SoakReport['kept'];

  const report = (): SoakReport => {
    const runs: SoakReport['checks'] = {};
    for (const [name, series] of Object.entries(checks.runs)) {
      runs[name] = { runs: series.length, failed: series.filter((r) => !r.ok).length, maxMs: Math.max(0, ...series.map((r) => r.ms)), series };
    }
    const pick = (prefix: string): Record<string, number> => journal.counts(prefix);
    const all = journal.counts();
    const other = Object.fromEntries(Object.entries(all).filter(([name]) => !/^(feature|fault|killpoint|outcome|fleet):/.test(name)));
    const { outDir: _, ...shown } = options;
    return {
      seed,
      replay: `RIPRESA_E2E_HEAVY=1 RIPRESA_E2E_SEED=${seed} RIPRESA_SOAK_SECONDS=${options.seconds} scripts/e2e.sh --workers 1 tests/soak/soak.e2e.ts`,
      ok: journal.violations.length === 0 && phase === 'done',
      startedAt: new Date(started).toISOString(),
      endedAt: new Date().toISOString(),
      phase,
      durationMs: Date.now() - started,
      options: shown,
      engine: { server: server?.v ?? '', database: db.name },
      enqueued: workload.enqueued,
      unfinished: workload.unfinished,
      maxPopulation: workload.maxPopulation,
      maxLive: workload.maxLive,
      counts: { features: pick('feature:'), faults: pick('fault:'), killPoints: pick('killpoint:'), outcomes: pick('outcome:'), fleet: pick('fleet:'), other },
      expectedErrors: Object.fromEntries(checks.expected),
      checks: runs,
      sizes: checks.samples,
      growsByDesign: GROWS_BY_DESIGN,
      violations: journal.violations,
      ...(kept === undefined ? {} : { kept }),
      events: journal.events,
    };
  };
  const write = (): SoakReport => {
    const r = report();
    writeFileSync(join(options.outDir, 'report.json'), `${JSON.stringify(r, null, 1)}\n`);
    writeFileSync(join(options.outDir, 'report.md'), markdown(r));
    return r;
  };

  try {
    await fleet.start();
    workload.start();
    faults.start();
    checks.start();
    let next = Date.now() + options.progressEveryMs;
    while (Date.now() < quietAt && !journal.signal.aborted) {
      await sleep(Math.min(1_000, quietAt - Date.now()), journal.signal);
      if (Date.now() >= next) {
        next += options.progressEveryMs;
        console.log(`soak: ${Math.round((Date.now() - started) / 1000)} s, ${workload.enqueued} enqueued, ${workload.unfinished} unfinished, faults ${JSON.stringify(journal.counts('fault:'))}`);
        write();
      }
    }
    if (!journal.signal.aborted) {
      phase = 'quiet';
      quietAt = Date.now();
      journal.note('quiet period: faults end, nothing new starts');
      await faults.stop();
      await workload.quiet();
      const quietEnd = quietAt + options.quietSeconds * 1_000;
      const left = await workload.settle(quietEnd - Date.now());
      if (left > 0 && !journal.signal.aborted) {
        journal.violate('settle', `${left} task(s) unfinished ${options.quietSeconds} s into the quiet period`, workload.unfinishedTasks());
      }
      await workload.stop();
      if (!journal.signal.aborted) await workload.finalCheck(Math.max(0, quietEnd - Date.now()));
      await checks.stop();
      if (!journal.signal.aborted) await checks.final();
      if (!journal.signal.aborted) checks.judgeGrowth({ from: started + (quietAt - started) / 4, to: quietAt });
      if (!journal.signal.aborted) phase = 'done';
    }
  } catch (error) {
    if (!journal.signal.aborted) journal.violate('runner', `the soak failed: ${(error as Error).message}`, (error as Error).stack);
  } finally {
    if (journal.signal.aborted) {
      // Stopped at once: workers killed where they stand, the database kept as it is.
      phase = 'stopped';
      await faults.stop().catch(() => {});
      await workload.stop().catch(() => {});
      await checks.stop().catch(() => {});
      await fleet.stop({ kill: true }).catch(() => {});
      const as = `soak_${seed}_${new Date(started).toISOString().slice(0, 16).replace(/\D/g, '')}`;
      db.keep(as);
      const url = new URL(db.directUrl);
      url.pathname = `/${as}`;
      url.password = '';
      kept = { database: as, url: url.toString() };
    } else {
      await faults.stop().catch(() => {});
      await workload.stop().catch(() => {});
      await checks.stop().catch(() => {});
      await fleet.stop().catch(() => {});
    }
  }
  const final = write();
  console.log(`soak: ${final.ok ? 'passed' : 'FAILED'}; report ${join(options.outDir, 'report.md')}`);
  return final;
}

function table(rows: Record<string, number>): string {
  const entries = Object.entries(rows);
  if (entries.length === 0) return '(none)\n';
  return `| | |\n|---|---:|\n${entries.map(([k, v]) => `| ${k} | ${v} |`).join('\n')}\n`;
}

/** The report as markdown. */
export function markdown(r: SoakReport): string {
  const mb = (b: number): string => `${(b / 1024 / 1024).toFixed(1)} MB`;
  const first = r.sizes[0];
  const last = r.sizes.at(-1);
  const biggest = last === undefined ? [] : Object.entries(last.bytes).sort(([, a], [, b]) => b - a).slice(0, 12);
  const lines = [
    `# Soak ${r.ok ? 'passed' : 'FAILED'}: seed ${r.seed}`,
    '',
    `- ${r.startedAt} to ${r.endedAt} (${Math.round(r.durationMs / 1000)} s; ${r.options.seconds} s of faults and work, then a quiet period of at most ${r.options.quietSeconds} s); phase ${r.phase}`,
    `- ${r.engine.server.split(' on ')[0]}, database ${r.engine.database}`,
    `- replay: \`${r.replay}\``,
    `- ${r.enqueued} tasks enqueued by the soak (kids and schedule occurrences besides), ${r.unfinished} unfinished; at most ${r.maxPopulation} tasks in the engine at once, live and finished (${r.maxLive} live in ripresa.tasks)`,
    ...(r.kept === undefined ? [] : [`- **database kept for inspection: ${r.kept.database}** (${r.kept.url}); drop it when done`]),
    '',
    '## Violations',
    '',
    ...(r.violations.length === 0
      ? ['None.']
      : r.violations.map((v) => `- **${v.check}** at ${v.at}: ${v.message}\n\n\`\`\`\n${typeof v.evidence === 'string' ? v.evidence : JSON.stringify(v.evidence, null, 1)}\n\`\`\``)),
    '',
    '## Checks',
    '',
    '| check | runs | failed | slowest |',
    '|---|---:|---:|---:|',
    ...Object.entries(r.checks).map(([name, c]) => `| ${name} | ${c.runs} | ${c.failed} | ${c.maxMs} ms |`),
    '',
    '## Features',
    '',
    table(r.counts.features),
    '## Outcomes',
    '',
    table(r.counts.outcomes),
    '## Faults',
    '',
    table(r.counts.faults),
    '### Kill points armed',
    '',
    table(r.counts.killPoints),
    '### Workers',
    '',
    table(r.counts.fleet),
    '## Records at ERROR the plan explains',
    '',
    ...(Object.keys(r.expectedErrors).length === 0 ? ['None.'] : Object.entries(r.expectedErrors).map(([why, n]) => `- ${n}: ${why}`)),
    '',
    '## Sizes',
    '',
    first === undefined || last === undefined
      ? 'No samples.'
      : [
          `${r.sizes.length} samples; connections ${first.connections} to ${last.connections} (most ${Math.max(...r.sizes.map((s) => s.connections))}), deferrals at most ${Math.max(...r.sizes.map((s) => s.deferrals))}, maintenance errors ${last.maintenanceErrors}, ledger ${mb(last.ledgerBytes)}.`,
          '',
          ...history(r.sizes),
          '| table | first | last | largest | dead tuples, most |',
          '|---|---:|---:|---:|---:|',
          ...biggest.map(([rel, b]) => `| ${rel} | ${mb(first.bytes[rel] ?? 0)} | ${mb(b)} | ${mb(Math.max(...r.sizes.map((s) => s.bytes[rel] ?? 0)))} | ${Math.max(...r.sizes.map((s) => s.dead[rel] ?? 0))} |`),
          '',
          `Left out of the growth judgement: ${Object.entries(r.growsByDesign).map(([t, why]) => `${t} (${why})`).join('; ')}.`,
        ].join('\n'),
    '',
    '## Other counts',
    '',
    table(r.counts.other),
    '## Last events',
    '',
    '```',
    ...r.events.slice(-60).map((e) => `${e.at} ${e.text}`),
    '```',
    '',
  ];
  return lines.join('\n');
}

export { EXPECTED_ERRORS };
/** The history layout's line of the sizes section (E17): buckets, the overflow table, the cursor's set-asides, moves. */
function history(sizes: readonly SizeSample[]): string[] {
  const h = sizes.flatMap((s) => (s.history === undefined ? [] : [s.history]));
  const last = h.at(-1);
  if (last === undefined) return [];
  const most = (f: (x: NonNullable<SizeSample['history']>) => number): number => Math.max(...h.map(f));
  return [
    `History layout: buckets attached at most ${most((x) => x.attached)} (cap ${last.cap}), due for a detach at most ${most((x) => x.due)}, overflow rows at most ${most((x) => x.overflowRows)}, tasks the retention cursor set aside at most ${most((x) => x.retentionDeferred)} (${last.retentionDeferred} at the end), finished tasks with history to move at most ${most((x) => x.pendingMoves)}. Partitions count toward their table (ripresa.finished, the twins).`,
    '',
  ];
}
