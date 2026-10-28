// The registered invariants, checked by the `invariants` fixture's check(), expectHold() and
// watch(). Empty until the specification (docs/spec/invariants.md, epic E02) and the engine are
// merged: each invariant there that has a SQL predicate becomes one entry here, with the same id,
// written as a query that returns the violating rows.
//
// Example, from I1 in the spec (provisional names):
//   {
//     id: 'I1',
//     title: 'at most one live lease per task, at the task\'s epoch',
//     violations: [
//       `SELECT task_id FROM ripresa.attempts WHERE outcome = 'running' GROUP BY task_id HAVING count(*) > 1`,
//       `SELECT t.task_id, t.state, t.epoch, a.epoch AS attempt_epoch
//          FROM ripresa.tasks t
//          FULL JOIN (SELECT * FROM ripresa.attempts WHERE outcome = 'running') a ON a.task_id = t.task_id
//         WHERE (t.state = 'running') IS DISTINCT FROM (a.task_id IS NOT NULL)
//            OR a.epoch IS DISTINCT FROM CASE WHEN t.state = 'running' THEN t.epoch END`,
//     ],
//     requires: ['ripresa.tasks', 'ripresa.attempts'],
//     source: 'docs/spec/invariants.md#i1--one-live-lease-and-only-the-current-epoch-writes',
//   },

import type { Invariant } from './invariants.ts';

export const INVARIANTS: readonly Invariant[] = [];
