# Ripresa

Ripresa is durable execution on plain PostgreSQL. A workflow is ordinary code made of steps; Ripresa
records each step's result in your database, so when a worker crashes, another one picks the
workflow up where it stopped instead of starting it again. There is no other server to run: the
engine is SQL installed into a PostgreSQL 15 to 18 database you already have.

What Ripresa guarantees, and what it can't, comes first on this site: a crash can make a step run
twice, never make a recorded result disappear. The specification's
[failure model](reference/spec/failure-model.md) states every guarantee, and its
[traceability table](reference/spec/traceability.md) names the test that proves each one.

## Where to go

- **[Python quickstart](get-started/quickstart.md):** from nothing to a killed worker's workflow
  finishing on another worker, in about ten minutes.
- **Reference:** the [Python API](reference/python.md), generated from the SDK's docstrings; the
  [command-line interface](reference/cli.md); the [SQL protocol](reference/spec/sql-protocol.md)
  every SDK speaks; and the specification it rests on.
- **[Versioning](versioning.md):** what a version number promises, and how the protocol, the engine
  and the SDKs move.

Ripresa 1.0 ships with the Python SDK and the CLI. The TypeScript SDK's tutorials come with 1.1.
