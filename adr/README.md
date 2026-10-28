# Architecture decision records

One record per founding choice (epic E02). Each has its context, the decision, its consequences and a status. A record is changed only to update its status; a new decision that replaces one gets a new record that says which one it supersedes.

| ADR | Decision | Status |
|---|---|---|
| [0001](0001-shared-tables.md) | Shared tables, not tables per queue | proposed |
| [0002](0002-static-plpgsql.md) | PL/pgSQL and SQL functions with static SQL | proposed |
| [0003](0003-database-clock.md) | The database clock is the only clock | proposed |
| [0004](0004-notification-policy.md) | Notifications are hints, never state | proposed |
| [0005](0005-uuidv7.md) | UUIDv7 identifiers | proposed |
| [0006](0006-history-layout.md) | Current state in one row, history in narrow append-only tables | proposed |
| [0007](0007-no-extensions.md) | No extensions | proposed |
| [0008](0008-workers-in-any-language.md) | Workers in any language | proposed |
