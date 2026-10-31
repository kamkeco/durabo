# ripresa-cli

The Ripresa command line: install and upgrade the engine, diagnose a deployment, and inspect and administer
tasks, queues, workers and schedules on PostgreSQL 15 to 18, without writing SQL.

```sh
export RIPRESA_URL=postgresql://user:password@host:5432/app
ripresa migrate --dry-run   # what installing or upgrading the engine would run, step by step
ripresa migrate
ripresa doctor              # PostgreSQL, the engine, privileges, LISTEN, poolers, tick, quarantine...
ripresa status
ripresa tasks list --state failed
ripresa tasks resume <task-id> --reason "fixed the deploy"
```

Every command takes `--json` for machine output. Errors never print a stack trace: each says what
happened, how to fix it, and exits with a documented code.

The full reference, with every command's output and exit codes, is docs/cli.md in the Ripresa
repository. Build from the repository:
`npm ci && npm run build` here makes `dist/ripresa.cjs`; `scripts/build-cli.sh` makes a single
executable; `cli/Dockerfile` the container image.
