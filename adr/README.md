# Architecture decision records

One record per founding choice (epic E02). Each has its context, the decision, its consequences and a status. A record is changed only to update its status; a new decision that replaces one gets a new record that says which one it supersedes.

| ADR | Decision | Status |
|---|---|---|
| [0001](0001-shared-tables.md) | Shared tables, not tables per queue | accepted |
| [0002](0002-static-plpgsql.md) | PL/pgSQL and SQL functions with static SQL | accepted |
| [0003](0003-database-clock.md) | The database clock is the only clock | accepted |
| [0004](0004-notification-policy.md) | Notifications are hints, never state | accepted |
| [0005](0005-uuidv7.md) | UUIDv7 identifiers | accepted |
| [0006](0006-history-layout.md) | Current state in one row, history in narrow append-only tables | accepted |
| [0007](0007-no-extensions.md) | No extensions | accepted |
| [0008](0008-workers-in-any-language.md) | Workers in any language | accepted |
| [0009](0009-migrations.md) | Migrations: the engine decides, a thin client executes | accepted (E17) |
| [0010](0010-history-layout.md) | Finished tasks partitioned by expiry, created and dropped by `tick`, detached by the owner's maintenance loop (supersedes the retention part of 0006) | proposed (E17) |
| [0011](0011-changing-workflow-code.md) | Changing workflow code: patches outside the numbering, drains without locks, encodings in the value | proposed (E11) |
| [0012](0012-observability.md) | Observability: transitions counted in an insert-only table, a one-statement scrape, explain over task_detail, OpenTelemetry from the SDK | proposed (E18) |
| [0013](0013-durable-agents.md) | Durable agents: a message log a turn reads a window of, streams by position under the row lock, budgets charged in full when an attempt ends | proposed (E22) |
| [0014](0014-rate-limits.md) | Rate limits: a GCRA bucket per queue and key, spent by every start at the claim, held tasks admitted on the bucket's due time, fast buckets sharded | proposed (E09) |
