// The trace normalizer (harness/trace.ts, buildTraces) on real engine traffic through the recording
// proxy, where its rules reduce a call: what they leave out must be exactly what an SDK may vary.

import pg from 'pg';

import { expect, test } from '../../fixtures/index.ts';
import { loadSignatures, parseCalls, type Signature, type Signatures } from './harness/calls.ts';
import { canonical, type JsonObject } from './harness/json.ts';
import { buildTraces } from './harness/trace.ts';
import { RecordingProxy, type WireCall } from './harness/wire.ts';

const WORKER = '00000000-0000-4000-8000-0000000000b1';

interface Claimed {
  task_id: string;
  epoch: string;
  lease_token: string;
  run: number;
}

test("conformance normalization: a replayed sleep's time is left out within a run, never for a new run's first sleep after continue_as_new (round 8's S2)", async ({ db }) => {
  // Normalization rule 13 lets a later attempt's sleep at a stored seq send another time (the stored
  // one wins). continue_as_new clears the task's checkpoints, so run 2's sleep at seq 0 is a new one
  // the application asked for: its duration is behaviour, and two delays must give two traces.
  const recording = new RecordingProxy({ host: new URL(db.url).hostname, port: Number(new URL(db.url).port || 5432) });
  await recording.start();
  const client = new pg.Client({ connectionString: recording.route(db.url) });
  client.on('error', () => {});
  await client.connect();
  try {
    await db.query(`select * from ripresa_v1.put_queue('naps', '{}'::jsonb)`);
    const aliases = new Map<string, string>();
    for (const alias of ['t-2000', 't-9000']) {
      const rows = await db.query<{ task_id: string }>(`select task_id from ripresa_v1.enqueue('naps', 'job', 'null', '{}')`);
      aliases.set(rows[0]!.task_id, alias);
    }
    const claim = async (): Promise<Claimed[]> =>
      (await client.query<Claimed>(`select * from ripresa_v1.claim($1, 'naps', '[{"task": "job", "version": 1}]', 2, 30000)`, [WORKER])).rows.filter((r) => r.task_id !== null);
    const fence = (c: Claimed): unknown[] => [c.task_id, c.epoch, c.lease_token];
    const sleep = async (c: Claimed, delay: number): Promise<string> =>
      (await client.query<{ status: string }>('select status from ripresa_v1.sleep($1, $2, $3, 0, $4, null, $5)', [...fence(c), 'nap', delay])).rows[0]!.status;
    // Run 1: a sleep of no time suspends, the task is ready again, and attempt 2 replays it.
    for (const c of await claim()) expect(await sleep(c, 0)).toBe('suspended');
    for (const c of await claim()) {
      expect(c.run).toBe(1);
      expect(await sleep(c, 0)).toBe('elapsed');
      const { rows } = await client.query<{ status: string }>(`select status from ripresa_v1.continue_as_new($1, $2, $3, 'null'::jsonb)`, fence(c));
      expect(rows[0]!.status).toBe('continued');
    }
    // Run 2, attempt 3: a new sleep at seq 0, 2,000 ms for one task, 9,000 ms for the other.
    for (const c of await claim()) {
      expect(c.run).toBe(2);
      expect(await sleep(c, aliases.get(c.task_id) === 't-2000' ? 2000 : 9000)).toBe('suspended');
    }
    const traces = buildTraces(recording.calls, { signatures: await loadSignatures(await db.session()), aliases, knownErrors: new Set() });
    const sleeps = (alias: string): string[] => (traces.get(alias)?.worker ?? []).filter((e) => (e as JsonObject).call === 'sleep').map((e) => canonical((e as JsonObject).args ?? null));
    // Attempt 2's replay keeps its name and seq only; run 2's first sleep keeps its duration.
    expect(sleeps('t-2000')).toEqual(['{"delay_ms":0,"name":"nap","seq":0}', '{"name":"nap","seq":0}', '{"delay_ms":2000,"name":"nap","seq":0}']);
    expect(sleeps('t-9000')).toEqual(['{"delay_ms":0,"name":"nap","seq":0}', '{"name":"nap","seq":0}', '{"delay_ms":9000,"name":"nap","seq":0}']);
    expect(canonical(traces.get('t-2000')!.worker)).not.toBe(canonical(traces.get('t-9000')!.worker));
  } finally {
    await client.end().catch(() => {});
    await recording.close();
  }
});

test('conformance calls: a producer send is parsed against the producer overload whatever order the catalog lists the overloads in', () => {
  // On PostgreSQL 18 the catalog listed the lease-owned send (eight parameters) before the producer's
  // (three), and the parser named a producer send's arguments after the lease-owned one, so the
  // trace saw a forged lease (the history layout's trial, PostgreSQL 18, five waits scenarios).
  const producer: Signature = { fn: 'send', params: [{ name: 'p_target', type: 'jsonb' }, { name: 'p_topic', type: 'text' }, { name: 'p_payload', type: 'jsonb' }] };
  const owned: Signature = {
    fn: 'send',
    params: ['p_task_id', 'p_epoch', 'p_lease_token', 'p_seq', 'p_name', 'p_target', 'p_topic', 'p_payload'].map((name) => ({ name, type: 'text' })),
  };
  const recorded = (sql: string, params: string[]): WireCall => ({ n: 0, conn: 0, app: '', sql, params, results: [], done: true });
  for (const order of [[producer, owned], [owned, producer]]) {
    const signatures: Signatures = new Map([['send', order]]);
    const [byProducer] = parseCalls(recorded('select * from ripresa_v1.send($1, $2, $3)', ['{"task_id": "x"}', 'orders', '1']), signatures);
    expect([...byProducer!.args.keys()]).toEqual(['p_target', 'p_topic', 'p_payload']);
    const [lease] = parseCalls(recorded('select * from ripresa_v1.send($1, $2, $3, $4, $5, $6, $7, $8)', ['a', '1', 'b', '0', 'n', '{}', 't', '1']), signatures);
    expect([...lease!.args.keys()]).toEqual(owned.params.map((p) => p.name));
    const [named] = parseCalls(recorded('select * from ripresa_v1.send(p_target => $1, p_topic => $2, p_payload => $3)', ['{}', 't', '1']), signatures);
    expect(named!.args.get('p_target')?.type).toBe('jsonb');
  }
});
