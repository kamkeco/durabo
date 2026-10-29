// Threat-model rows held to the server (docs/security/threat-model.md), from the notify review's
// R8 (T25) and R9 (T27).

import { readFile } from 'node:fs/promises';
import { join } from 'node:path';

import { REPO_ROOT } from '../../fixtures/db.ts';
import { expect, test } from '../../fixtures/index.ts';
import { waitUntil } from '../../support/wait.ts';
import { Engine } from '../engine/helpers.ts';
import { armShards, wakeChannels } from '../notify/helpers.ts';
import { quoteIdent, withRoles } from './helpers.ts';

/** The row of the threat model's table for threat `id`. */
async function threatRow(id: string): Promise<string> {
  const model = await readFile(join(REPO_ROOT, 'docs', 'security', 'threat-model.md'), 'utf8');
  return model.split('\n').find((line) => line.startsWith(`| ${id} |`)) ?? '';
}

// T25 says renewals keep extending a lease after a cancellation request, which is fine because
// enforcement doesn't depend on the lease (tick's enforced cancellation, tested on ws/hot-path).
test('positive control: renewals keep extending a lease after a cancellation request, answering cancel_requested (T25)', async ({ db }) => {
  const e = await Engine.open(db);
  const id = await e.enqueue('q', 'job', {});
  const lease = await e.claimOne('q', { leaseMs: 10_000 });
  expect(await e.cancel(id)).toBe('cancel_requested');
  const expiries: number[] = [];
  for (let i = 0; i < 3; i++) {
    await e.advance(9_000);
    const [renewed] = await e.renew([lease], 10_000);
    expect(renewed?.status).toBe('cancel_requested');
    expiries.push(renewed?.lease_expires_at?.getTime() ?? 0);
  }
  // Claimed at the start with a 10 s lease, renewed at 9, 18 and 27 s: each expiry 10 s later.
  const start = e.now.getTime() - 27_000;
  expect(expiries.map((at) => (at - start) / 1000)).toEqual([19, 28, 37]);
});

// Review R9: T27 said a PID identifies a backend, not a role. Any role can read pg_stat_activity's
// login, database and application name for every backend, so a listener with no grants resolves a
// notification's PID to the login role that sent it. T27 now names what's visible and what isn't.
test("a notification's sender PID resolves to its login role through pg_stat_activity, as T27 states", async ({ db }) => {
  const channel = (await wakeChannels(db, ['q'])).get('q') ?? '';
  const sender = await db.session();
  await sender.query("set application_name = 'ripresa_t27_sender'");
  const login = (await sender.query<{ login: string }>('select session_user as login')).rows[0]?.login;

  await withRoles(db, ['t27'], async (roles) => {
    const listener = await db.session();
    const pids: number[] = [];
    listener.on('notification', (n) => {
      if (n.channel === channel) pids.push(n.processId);
    });
    // A role with no grant at all, which may still LISTEN and read pg_stat_activity.
    await listener.query(`set role ${quoteIdent(roles.t27 ?? '')}`);
    await listener.query(`listen ${channel}`);
    // Producers notify only while a worker of the shard is armed (wake arming): one is.
    expect(await armShards(await db.session(), [channel])).toBe(true);
    await sender.query("select * from ripresa_v1.enqueue('q', 'job', '{}')");
    const pid = await waitUntil(() => pids[0], 'the wake-up', { timeoutMs: 15_000, intervalMs: 10 });
    const { rows } = await listener.query<Record<string, string | null>>(
      'select usename, datname, application_name, client_addr::text, state, query from pg_stat_activity where pid = $1',
      [pid],
    );
    const seen = rows[0] ?? {};
    const visible = Object.keys(seen).filter((k) => seen[k] !== null && seen[k] !== '<insufficient privilege>');
    expect({ visible, usename: seen.usename, datname: seen.datname, application: seen.application_name }).toEqual({
      visible: ['usename', 'datname', 'application_name'],
      usename: login,
      datname: db.name,
      application: 'ripresa_t27_sender',
    });
    await listener.query('reset role');

    // The threat model names each column, as visible or hidden.
    const row = await threatRow('T27');
    for (const column of Object.keys(seen)) expect({ column, named: row.includes(`\`${column}\``) }).toEqual({ column, named: true });
    expect(row).toContain('Accepted disclosure');
  });
});
