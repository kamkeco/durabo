# Versioning policy

> **Pending the project lead's approval** (release gate 10). The interfaces it covers were reviewed
> for 1.0 and are marked stable (release gate 2; [What 1.0 declares stable](#what-10-declares-stable)).

Ripresa follows [Semantic Versioning 2.0.0](https://semver.org/spec/v2.0.0.html). This page says what a version number promises, which interfaces it covers, which versions get fixes, how deprecations work, and how the SDKs and the engine agree on a protocol.

## One version for everything

The engine (`sql/ripresa`), the Python and TypeScript SDKs, the CLI, the UI and the tools' container image share one version number and are released together, after being tested together. "Ripresa 1.4" means the 1.4 engine, the 1.4 SDKs and the 1.4 tools. Every release publishes every package at the new version, even a package that didn't change, so the numbers never drift apart.

Mixing versions is still supported, within the limits below: workers on different 1.x versions can run side by side against one database, and an SDK works with any engine of the same major version that speaks its protocol.

## What a version number promises

For a release `MAJOR.MINOR.PATCH`:

- **Patch releases** fix bugs. They don't add to or change any public interface. A patch may change the engine's internals, through a migration if the fix needs one.
- **Minor releases** add things: functions, options, metrics, commands. Everything that worked keeps working, and upgrading from any earlier release with the same major version works online, while workers keep running.
- **Major releases** may change or remove things that went through the deprecation process below, and come with an upgrade guide.

**Before 1.0.0**, anything can change in any release, and until the engine ships versioned migrations a changed engine needs a fresh install. Breaking changes are still listed in the [changelog](../CHANGELOG.md).

## What it covers

| Interface | Covered | Not covered |
|---|---|---|
| SQL API | Everything in the `ripresa_v1` schema: function names, argument names, types and defaults, results, and the errors the contract defines (such as `RP002`) and when they're raised. The task states and the transitions between them. The value profile: which values the engine accepts. | Every other schema and object, such as internal tables, views and functions. Reading them is fine for debugging, but they can change in any release. |
| SDK APIs | The names the Python package `ripresa` and the TypeScript package export, their signatures and types, and their documented behaviour, including the durable behaviour: how steps are identified and replayed. | Names that start with `_` in Python, members whose docstring starts "Internal" (the SDK's own, called across its modules), anything a TypeScript package doesn't export, and modules documented as internal. |
| CLI | Commands, flags, exit codes and machine-readable (`--json`) output. | Human-readable output. |
| Metrics and traces | Metric names, types, units and label names. Span names and attribute names. | Log messages. |
| Configuration | Setting names, environment variables, accepted values and defaults. | |
| Stored state | A workflow started on one release resumes on any later release with the same major version. Checkpoints and suspended workflows survive upgrades. | |

Each covered interface has an inventory, made from the code: [the SQL API](stable/sql.md), [the Python package](stable/python.md), [the CLI](stable/cli.md), and [metrics, spans, logs and `explain`](stable/observability.md). `scripts/stable-inventory.sh` writes them, and a test fails whenever one of them and the code disagree, so a change that removes or renames anything covered shows as a removed line in review.

Some details:

- Adding metrics, spans, attributes or labels is a minor change. Renaming or removing them, or changing a type, a unit or a meaning, is a major one.
  - Closed vocabularies: a label's or attribute's values from a fixed list (`state`, `outcome`, `cause`, `job`, `explain`'s reasons and actions) are covered. A minor release may add a value, never rename or remove one.
  - `explain`'s reason codes (`<state>.<cause>`, listed in the contract's "Observability (E18)" and the [observability catalog](../.ael/catalog.k)) are covered like metric names, and so are its `next.what` values, its actions and its facts' names: a minor release may add a reason (the rate limits' and E22's waits' are planned) or a fact, never rename or remove one or change what it means. A client that meets a reason it doesn't know reads its state from the prefix.
  - Histogram buckets are fixed for 1.x: a minor release may add a boundary (existing series keep their meaning), never remove or move one.
  - Span kinds are part of a span's meaning.
  - Followed conventions: `messaging.*` and `error.type` follow the pinned OpenTelemetry semantic-conventions release. Moving to a newer release that renames one is minor, with both names emitted until the next major.
  - Spans: the names `send {queue}` (and `send` for a batch over several queues), `process {queue}`, `step {name}`, `sleep {name}`, `receive {name}`, `wait {name}`, `transaction {name}` and `message {name}` (a receive or a durable send named by its topic is `receive` or `message` alone), their kinds, and the attribute keys listed in the [observability catalog](../.ael/catalog.k), with the batch counts `ripresa.enqueue.created` and `ripresa.enqueue.existing`, are covered. The pinned release is 1.45.0 (`https://opentelemetry.io/schemas/1.45.0`, the schema URL of Ripresa's tracer and meter). The propagation headers are W3C's `traceparent` and `tracestate`; changing them is a major change.
  - Logs: attribute names are covered, messages aren't. `explain`'s `message` isn't covered; its reason, facts and actions are.
- A default can change in a minor release when the old value stays available and the changelog says so. A default that a guarantee depends on changes only in a major release.
- Features documented as experimental are off by default and can change or go away in a minor release, until they're declared stable.
- The published performance envelope is enforced in CI. Falling outside it is a bug, but performance isn't an interface.

## What 1.0 declares stable

Everything the table above covers is stable from 1.0.0, as its inventory lists it, with these limits:

- **Engine-only in 1.0: durable AI agents (E22).** The `ripresa_v1` functions for message logs, streams, approvals and budgets (`log_append`, `log_entries`, `log_head`, `log_tail`, `stream_append`, `stream_read`, `stream_channel`, `watch_stream`, `decide`, `put_budget`, `budget_reserve`, `budget_settle`, `budget_status`) are stable SQL: their names, arguments, results and errors are covered like any other. No 1.0 SDK calls them yet; the Python and TypeScript SDKs' APIs for them come in 1.1, and their design (the contract's "Durable AI agents (E22)", SDK rules) isn't covered until then.
- **Experimental in 1.0: the Python testing kit's fault points.** `ripresa.testing`'s fault injection (`arm`, `arm_from_env`, `disarm`, `fired`, `release`, `fault_boundary`, `Armed`, `FAULT_POINTS`, `KILL_STATUS` and the `RIPRESA_FAULTS` variable) names points inside the SDK's own steps, which a later release may move, add or remove. It is off unless a test arms it. The rest of `ripresa.testing` (the virtual clock, the in-process worker, `history`, `assert_once`, the boundary observer) and the pytest plugin are stable.
- **Not in 1.0: the TypeScript SDK and the UI.** The CLI is built on the TypeScript SDK's client, but the SDK's own API is declared stable with 1.1, its first release for applications.
- **Planned additions,** which minor releases make: rate limits in `flow_status` and `explain` (the contract's "Rate limits", **Visibility**), a link from one attempt's span to the next (protocol 2).

## Which versions get fixes

- The latest minor release gets every fix, as patch releases.
- The minor release before it gets fixes for security problems and correctness bugs (lost or duplicated work, broken fencing or recovery, failed upgrades) for six months after its successor comes out.
- When a new major version comes out, the last minor release of the previous major version gets security and correctness fixes for twelve months.

Because upgrades within a major version work online from any earlier release, upgrading is usually the quickest way to a fix.

Each release supports every PostgreSQL major version that's still supported upstream when it comes out. Once a PostgreSQL version reaches end of life, the next minor release may drop it, and the changelog says so. The same applies to the Python and Node.js versions the SDKs support.

## Deprecations

1. Anything covered above can be deprecated in a minor release, and only once its replacement is available.
2. The changelog and the documentation announce the deprecation, name the replacement and explain how to move to it.
3. Deprecated things warn when they're used: Python SDK calls raise a `DeprecationWarning`, TypeScript declarations are marked `@deprecated` and the SDK logs a warning once per process, the CLI prints a warning to standard error, and deprecated SQL functions say so in their comment. A deprecated metric or span is emitted alongside its replacement until it's removed.
4. Deprecated things keep working until the next major release, and for at least six months after the deprecation.
5. Removals happen only in a major release, and its upgrade guide lists them.

## How SDKs and the engine agree on a protocol

The SQL API has two version levels:

- **The schema name carries the major version.** `ripresa_v1` serves all of Ripresa 1.x. A future major version would come with a new schema.
- **The protocol number counts additions within a schema.** A release whose SQL API adds something an SDK can use raises it by one. `ripresa_v1.protocol_range()` returns `(min, max)`, the range of protocols the installed engine speaks.

When a worker or client starts:

1. The SDK calls `ripresa_v1.protocol_range()`. If no protocol the SDK speaks is in the range, it refuses to start and says what to do: migrate the database when the engine is older than the SDK needs, or upgrade the SDK when the engine has dropped the SDK's protocol, which can only happen in a new major version.
2. Otherwise the SDK uses the highest protocol both sides speak, and uses newer features only when that protocol has them. Today every SDK speaks protocol 1.
3. The engine rejects a call made with a protocol it doesn't speak, with the error `RP002`.

Within 1.x the engine never stops speaking a protocol that a 1.x SDK uses: `min` stays where 1.0.0 put it and `max` only grows. That's what lets workers on different 1.x versions run side by side, and why the upgrade order is always the same: migrate the database first, then roll out the new workers. Old workers keep running against the new schema the whole time.
