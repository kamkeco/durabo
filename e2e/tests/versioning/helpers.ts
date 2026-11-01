// Helpers for E11's tests (contract section "Changing workflow code (E11)"; design
// docs/design/versioning.md): typed calls to patched, replay_outline and the drain functions, and
// what the engine stored, read as the owner.

import type { Lease } from '../engine/helpers.ts';
import type { Runner } from '../waits/helpers.ts';

export interface Patched {
  status: string;
  seq: number | null;
  kind: string | null;
  name: string | null;
}

export const PATCHED_SQL = 'select * from ripresa_v1.patched($1, $2, $3, $4, $5)';
export const PUT_SQL = 'select * from ripresa_v1.put_checkpoint($1, $2, $3, $4, $5, $6, $7)';

export const patchedArgs = (l: Lease, seq: number, name: string): unknown[] => [l.task_id, l.epoch, l.lease_token, seq, name];
export const stepArgs = (l: Lease, seq: number, name: string): unknown[] => [
  l.task_id,
  l.epoch,
  l.lease_token,
  seq,
  'step',
  name,
  JSON.stringify({ ok: seq }),
];

export function patched(r: Runner, l: Lease, seq: number, name: string): Promise<Patched> {
  return r.one<Patched>(PATCHED_SQL, patchedArgs(l, seq, name));
}

export function outline(r: Runner, taskId: string): Promise<{ last_seq: number; patches: string[] }> {
  return r.one('select * from ripresa_v1.replay_outline($1)', [taskId]);
}

/** Every row of the task's history, patches included, in seq order. */
export function history(r: Runner, taskId: string) {
  return r.query<{ seq: number; kind: string; name: string; value: unknown }>(
    'select seq, kind, name, value from ripresa.checkpoints where task_id = $1 order by seq',
    [taskId],
  );
}
