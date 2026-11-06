// The trace normalizer (harness/trace.ts, buildTraces) on real engine traffic through the recording
// proxy, where its rules reduce a call: what they leave out must be exactly what an SDK may vary.

import pg from 'pg';

import { expect, test } from '../../fixtures/index.ts';
import { loadSignatures } from './harness/calls.ts';
import { canonical, type JsonObject } from './harness/json.ts';
import { buildTraces } from './harness/trace.ts';
import { RecordingProxy } from './harness/wire.ts';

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
