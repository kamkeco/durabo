// doctor: checks the database, the engine and the deployment around them, and gives each problem
// a specific fix (doctor-checks.ts). Exit 1 when it found a problem, 0 otherwise (warnings
// included); a database it can't reach is exit 3, like every command.

import type { CommandSpec } from '../args.ts';
import type { Ctx } from '../context.ts';
import { EXIT } from '../errors.ts';
import {
  type CheckResult, checkEngine, checkListen, checkPooler, checkPrivileges, checkQuarantine, checkRetention, checkSchema, checkTick, checkVersion,
  checkVersions, checkWorkers, gatherFacts,
} from './doctor-checks.ts';

const LABEL: Record<CheckResult['status'], string> = { ok: 'ok', warn: 'warn', problem: 'PROBLEM', skip: 'skip' };

export const doctor: CommandSpec<Ctx> = {
  path: ['doctor'],
  summary: 'check PostgreSQL, the engine, privileges, the schema version, LISTEN, poolers, tick, quarantine, versions, workers and retention',
  details: [
    'Checks, in order: postgres (version 15 to 18), engine (installed, protocol in range), privileges (the',
    'connecting role against the role map), schema (the schema version, and migrations a newer release registered),',
    'listen (a notification from another session arrives), pooler (transaction pooling, which breaks LISTEN and',
    'session advisory locks), tick (how far its jobs are behind), quarantine (tasks and schedules), versions (ready',
    'tasks no live worker serves), workers (silent, draining and stale), retention (settings and lag).',
    'Exit 1 when any check found a problem; warnings don\'t change the exit status.',
  ].join('\n'),
  async run(ctx) {
    const db = await ctx.db({ hello: false });
    const facts = await gatherFacts(db, Number(db.client.port));
    const checks: CheckResult[] = [checkVersion(facts), await checkEngine(db, facts), await checkPrivileges(db, facts)];
    checks.push(await checkSchema(db, facts));
    const other = await ctx.open({ applicationName: 'ripresa-cli-doctor' });
    checks.push(await checkListen(db, other));
    checks.push(await checkPooler(db, other, facts));
    checks.push(await checkTick(db, facts));
    checks.push(await checkQuarantine(db, facts));
    checks.push(await checkVersions(db, facts));
    checks.push(await checkWorkers(db, facts));
    checks.push(await checkRetention(db, facts));
    const problems = checks.filter((c) => c.status === 'problem').length;
    const warnings = checks.filter((c) => c.status === 'warn').length;
    if (ctx.json) {
      ctx.emit({ target: db.target.description, checks, problems, warnings });
    } else {
      ctx.out(`ripresa doctor: ${db.target.description}\n`);
      const width = Math.max(...checks.map((c) => c.check.length)) + 2;
      for (const c of checks) {
        ctx.out(`${LABEL[c.status].padEnd(9)}${c.check.padEnd(width)}${c.summary}`);
        const indent = ' '.repeat(9 + width);
        for (const d of c.details) ctx.out(`${indent}${d}`);
        if (c.fix !== undefined) ctx.out(`${indent}fix: ${c.fix}`);
      }
      ctx.out(`\n${problems === 0 ? 'no problems' : `${problems} problem${problems === 1 ? '' : 's'}`}${warnings ? `, ${warnings} warning${warnings === 1 ? '' : 's'}` : ''}`);
    }
    return problems > 0 ? EXIT.problems : EXIT.ok;
  },
};
