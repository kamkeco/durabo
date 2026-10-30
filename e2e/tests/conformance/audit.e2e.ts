// The safety audit's leak check (harness/trace.ts, auditCalls) on real traffic through the recording
// proxy: an SDK diagnostic may repeat its own error text and the names of operations, never a value
// a step returned. Review 2's nit: every string of 3 or more characters in any checkpoint counted as
// a secret, the text of a caught SDK error included, so a correct diagnostic could fail the audit.

import pg from 'pg';

import { expect, test } from '../../fixtures/index.ts';
import { loadSignatures } from './harness/calls.ts';
import { auditCalls } from './harness/trace.ts';
import { RecordingProxy } from './harness/wire.ts';

const WORKER = '00000000-0000-4000-8000-0000000000a1';
const TIMEOUT = { type: 'step_timeout', message: 'step attempt timed out after 50 ms' };

interface Claimed {
  task_id: string;
  epoch: string;
  lease_token: string;
}

test('conformance audit: a diagnostic may repeat its own error text and operation names, but never a step value (review 2 nit)', async ({ db }) => {
  const recording = new RecordingProxy({ host: new URL(db.url).hostname, port: Number(new URL(db.url).port || 5432) });
  await recording.start();
  const client = new pg.Client({ connectionString: recording.route(db.url) });
  client.on('error', () => {});
  await client.connect();
  try {
    await db.query("select ripresa_v1.enqueue('audit', 'job', '{}', '{}') from generate_series(1, 2)");
    const claim = await client.query<Claimed>(`select * from ripresa_v1.claim($1, 'audit', '[{"task": "job", "version": 1}]', 2, 30000)`, [WORKER]);
    const [quiet, leaky] = claim.rows.filter((r) => r.task_id !== null);
    if (quiet === undefined || leaky === undefined) throw new Error(`expected 2 claims, got ${JSON.stringify(claim.rows)}`);
    const put = (c: Claimed, seq: number, name: string, value: unknown): Promise<unknown> =>
      client.query('select * from ripresa_v1.put_checkpoint($1, $2, $3, $4, $5, $6, $7::jsonb)', [c.task_id, c.epoch, c.lease_token, seq, 'step', name, JSON.stringify(value)]);
    for (const c of [quiet, leaky]) {
      await put(c, 0, 'charge', { error: TIMEOUT }); // a caught step timeout: the SDK's own text, checkpointed
      await put(c, 1, 'reserve-a-seat', { ok: { seat: 'reserve-a-seat', card: 's3cr3t-4242', note: 'abc' } });
    }
    // The step_timeout diagnostic repeats its own checkpointed text, an operation's name, and a
    // short word a step happened to return: none of them is a leak.
    const repeat = { ...TIMEOUT, message: `${TIMEOUT.message} (step reserve-a-seat, abc)` };
    await client.query('select * from ripresa_v1.fail($1, $2, $3, $4::jsonb, $5)', [quiet.task_id, quiet.epoch, quiet.lease_token, JSON.stringify(repeat), true]);
    // A nondeterminism diagnostic quoting a value the step returned is.
    const quoting = { type: 'nondeterminism', message: 'operation 1 (step reserve-a-seat): stored s3cr3t-4242' };
    await client.query('select ripresa_v1.quarantine($1, $2, $3, $4) as status', [leaky.task_id, leaky.epoch, leaky.lease_token, JSON.stringify(quoting)]);

    const signatures = await loadSignatures(await db.session());
    const problems = auditCalls(recording.calls, signatures, new Map([[quiet.task_id, 'quiet'], [leaky.task_id, 'leaky']]));
    expect(problems).toEqual(['quarantine for leaky@1: the nondeterminism diagnostic carries a checkpoint value (s3cr3t-4242)']);
  } finally {
    await client.end().catch(() => {});
    await recording.close();
  }
});
