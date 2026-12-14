# Durabo protocol 1

Durabo uses the runtime names `ripresa` and `ripresa_v1`. Start at `ael map --no-daemon`.
For a change, run `ael contract --no-daemon <file>` and expand the relevant operations with
`ael inspect --no-daemon <id>`. The model covers the current engine and clients. The release
constraint records which surfaces ship in 1.0.

| Topic | Module | Example entity |
| --- | --- | --- |
| Ownership and import boundaries | system.k | component.admin |
| Deployment and wire rules | protocol.k | interface.protocol |
| Claims, replayed responses, task and attempt transitions | lifecycle.k | state.engine::task |
| Maintenance, messages, child waits and transactional checkpoints | coordination.k | flow.uncertain_commit |
| Slots, rates and bounded admission | limits.k | operation.flow::take |
| Listener and producer handover | wake.k | flow.idle_listener |
| Recurrence and missed fires | schedules.k | operation.schedules::fire |
| Compatibility, drains and exports | versioning.k | operation.versions::barrier |
| Partition movement and retention | history.k | flow.retire_after_crash |
| Installation and live migration | upgrades.k | flow.resume_migration |
| Message logs, streams, approvals and usage | agents.k | flow.charged_crash |
| Roles, administrative audit and operator reads | access.k | operation.access::grants |
| Metrics, explanations, logs and traces | telemetry.k, catalog.k | flow.publish |
| Python execution, codecs and testing clock | python.k, values.k | flow.lost_answer |
| TypeScript worker, Node admin client, CLI | node.k, cli.k | operation.cli::migrate |

## SQL navigation

AEL 0.2.0 indexes Python and TypeScript declarations. It classifies SQL as `other`.
The engine owns the ordered install inputs and their bundler. SQL operations and states
link the exact files with `impl.file`. For a SQL edit, use the engine contract and find
the specific bindings by path. For example, run the following from the repository root.

```sh
rg -n -F 'sql/ripresa/300_leases.sql' .ael -g '*.k'
ael inspect --no-daemon operation.engine::renew
```

`ael reconcile` compares declared dependencies with source imports. SQL calls through
the wire protocol, trigger calls and intra-engine SQL calls have no AST import edge.
Review those dependencies against their bindings. The lock records indexed signatures
and verifier content. SQL bodies still need the engine and conformance scenarios.

## Observability inventory

`catalog.k` declares one `ext.Telemetry` interface. Its `catalog` field is a JSON object
checked by `ext/observability.k`. AEL 0.2.0 omits custom fields in its normalized interface
output. A Node consumer can read the data directly from the KCL source.

```js
import { readFileSync } from 'node:fs'
const source = readFileSync('.ael/catalog.k', 'utf8')
const match = /\bcatalog\s*=\s*(\{[\s\S]*\})\s*\}\s*$/.exec(source)
if (!match) throw new Error('Missing observability catalog')
const catalog = JSON.parse(match[1])
```

* `engine_metrics` lists every label including queue. `values` enumerates state or outcome.
  Use `causes`, `lag_jobs` and `error_jobs` for the respective cause and job series.
  `histogram_ms` holds inclusive finite bounds. Export bucket upper limits in seconds,
  with an additional `le` label, then +Inf, sum and count.
* `sdk_metrics` records the actual instrument kind, unit and attributes. Each entry in
  `spans` has operations, a name template, optional bare fallback, kind, parent and
  span-specific attributes. Apply `common_attrs` when known and `failure_attrs` on failure.
  `attribute_keys` lists the complete key set. `attribute_values` gives closed vocabularies.
  `log_contexts` assigns `log_attrs` to attempts, workers and emitting loggers.
* `explain_reasons` gives facts, ordered actions and possible `next.what` values by reason.
  Expand `quarantined.<type>` over `quarantine_types`. Optional `common_facts` apply across
  reasons. The union of actions and next values must match `actions` and `next_values`.

## Verification

Review drift before refreshing the lock. Run the corresponding e2e scenarios and models
when behavior changes. AEL resolves verifier bindings without executing the tests.

```sh
ael reconcile --no-daemon
ael lock --no-daemon
ael check --no-daemon --yes --strict --depth
```
