// The registered invariants, checked by the `invariants` fixture's check(), expectHold() and
// watch(), and against every test's database at teardown: the specification's catalog
// (docs/spec/invariant-catalog.ts, the invariants of docs/spec/invariants.md that a SQL query can
// check on one snapshot), re-exported, so the harness and the spec can't drift. Edit the catalog
// there, and add each new query's evidence to docs/spec/catalog-evidence.sh.

export { INVARIANTS } from '../../docs/spec/invariant-catalog.ts';
