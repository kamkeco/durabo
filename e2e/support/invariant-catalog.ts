// The registered invariants, checked by the `invariants` fixture's check(), expectHold() and
// watch(). Empty until the specification (docs/spec/invariants.md, epic E02) and the engine are
// merged: each invariant there that has a SQL predicate becomes one entry here, with the same id,
// written as a query that returns the violating rows.
//
// Example, with provisional names:
//   {
//     id: 'INV-1',
//     title: 'a running task has exactly one running attempt, at its epoch',
//     violations: `select t.id from ripresa.tasks t
//                   where t.state = 'running'
//                     and (select count(*) from ripresa.attempts a
//                           where a.task_id = t.id and a.outcome = 'running' and a.epoch = t.epoch) <> 1`,
//     requires: ['ripresa.tasks', 'ripresa.attempts'],
//     source: 'docs/spec/invariants.md#inv-1',
//   },

import type { Invariant } from './invariants.ts';

export const INVARIANTS: readonly Invariant[] = [];
