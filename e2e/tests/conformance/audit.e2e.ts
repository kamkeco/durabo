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

// S3, the TypeScript SDK's fencing/lost-reply-replayed under load: complete's reply was lost, a
// renewal sent meanwhile was answered lost (the complete had ended the lease), and only then did the
// SDK repeat complete, exactly, and get its recorded answer (OI-15). The SDK can't tell its own
// committed call from a takeover without that answer, so the repeat is allowed whatever it was told
// meanwhile; any other call after the renewal's lost is still a finding.
test('conformance audit: the exact repeat of a call whose reply was lost is allowed after a renewal said lost; another call is not (S3)', async ({ db }) => {
  const recording = new RecordingProxy({ host: new URL(db.url).hostname, port: Number(new URL(db.url).port || 5432) });
  await recording.start();
  const url = new URL(recording.route(db.url));
  url.searchParams.set('application_name', 'conformance-A');
  const connect = async (): Promise<pg.Client> => {
    const c = new pg.Client({ connectionString: url.toString() });
    c.on('error', () => {});
    await c.connect();
    return c;
  };
  const clients: pg.Client[] = [];
  try {
    await db.query("select ripresa_v1.enqueue('audit', 'job', '{}', '{}') from generate_series(1, 3)");
    const first = await connect();
    clients.push(first);
    const claim = await first.query<Claimed>(`select * from ripresa_v1.claim($1, 'audit', '[{"task": "job", "version": 1}]', 3, 30000)`, [WORKER]);
    // renew locks its leases' tasks in descending id order (contract section 5): the highest one,
    // which another session holds, keeps it waiting before it reaches the other two.
    const [blocker, repeated, other] = claim.rows.filter((r) => r.task_id !== null).sort((a, b) => (a.task_id < b.task_id ? 1 : -1));
    if (blocker === undefined || repeated === undefined || other === undefined) throw new Error(`expected 3 claims, got ${JSON.stringify(claim.rows)}`);
    const complete = (c: pg.Client, t: Claimed, result: string): Promise<{ rows: Array<{ status: string }> }> =>
      c.query<{ status: string }>('select ripresa_v1.complete($1, $2, $3, $4::jsonb) as status', [t.task_id, t.epoch, t.lease_token, result]);
    const holder = await db.session();
    await holder.query('begin');
    await holder.query('select 1 from ripresa.tasks where id = $1 for update', [blocker.task_id]);
    // A renewal of all three, sent first: it waits on the held row, as one in flight does.
    const renewer = await connect();
    clients.push(renewer);
    const leases = [blocker, repeated, other].map((t) => ({ task_id: t.task_id, epoch: Number(t.epoch), lease_token: t.lease_token }));
    const renewing = renewer.query<{ task_id: string; status: string }>('select * from ripresa_v1.renew($1, $2::jsonb, 30000)', [WORKER, JSON.stringify(leases)]);
    renewing.catch(() => undefined); // awaited below; a failure before then isn't unhandled
    for (let i = 0; (await db.query("select 1 from pg_stat_activity where application_name = 'conformance-A' and wait_event_type = 'Lock'")).length === 0; i++) {
      if (i > 500) throw new Error('the renewal never waited on the held row');
      await new Promise((r) => setTimeout(r, 10));
    }
    // Each other task's complete commits meanwhile, and its reply is lost with the connection.
    for (const t of [repeated, other]) {
      const c = await connect();
      clients.push(c);
      recording.loseReply('conformance-A', 'complete');
      await complete(c, t, '{"done": true}').catch(() => undefined);
    }
    // The held row goes; the renewal is answered lost for the two completed leases: the runner is told.
    await holder.query('commit');
    const renewed = new Map((await renewing).rows.map((r) => [r.task_id, r.status]));
    expect([renewed.get(blocker.task_id), renewed.get(repeated.task_id), renewed.get(other.task_id)]).toEqual(['ok', 'lost', 'lost']);
    // Then the exact repeat for one (its recorded answer, ok), and, past TS-4's grace, another call for the other.
    const again = await connect();
    clients.push(again);
    expect((await complete(again, repeated, '{"done": true}')).rows[0]!.status).toBe('ok');
    await new Promise((r) => setTimeout(r, 1_100));
    expect((await complete(again, other, '{"done": false}')).rows[0]!.status).toBe('lease_lost');

    const signatures = await loadSignatures(await db.session());
    const problems = auditCalls(recording.calls, signatures, new Map([[blocker.task_id, 'blocker'], [repeated.task_id, 'repeated'], [other.task_id, 'other']]));
    expect(problems).toEqual([expect.stringMatching(/^complete sent for other@1 after the runner was told the attempt had ended \(renew answered lost\), \d+ ms after it was told, past the 1000 ms grace/)]);
  } finally {
    for (const c of clients) await c.end().catch(() => {});
    await recording.close();
  }
});
