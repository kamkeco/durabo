# The Ripresa CLI

`ripresa` installs, upgrades, diagnoses, inspects and administers Ripresa without SQL (epic E19, first slice;
the web UI comes later). It's written in TypeScript on the TypeScript SDK's client (connection
limits, protocol negotiation, SQLSTATE mapping, the value profile), and ships as one executable, as
an npm package, as a container image and as a PyPI wheel per platform (see Installing).

Stable for 1.x ([versioning](versioning.md), release gate 2): the commands, their arguments and
flags, the exit codes, the environment variables and every `--json` document, as
[docs/stable/cli.md](stable/cli.md) lists them; a 1.x release only adds to them. The human-readable
output isn't covered.

```{data-illustrative="placeholder: the synopsis, each command below"}
ripresa <command> [arguments] [flags]
```

## Installing

Three ways, none of them published yet: the package names below are placeholders until the first
release names them, and the release dry run (`.github/workflows/release.yml`) builds and
smoke-tests all three without publishing anything. Until then, build them from a checkout (below).

- **npm** (not yet published): the bundle, which needs Node 22 or later, as the package's `ripresa`
  bin. It carries everything it runs: no dependencies to fetch.

  ```sh {data-illustrative="placeholder: the package isn't published, so its version is the reader's"}
  npm install --global ripresa-cli@<version>
  ```

- **Container image** (not yet published): the single executable alone on a distroless base (no
  shell, no Node), for linux/amd64, running as an unprivileged user. Pass the database in
  `RIPRESA_URL`; it must be reachable from the container.

  ```sh {data-illustrative="needs-docker: the image runs with Docker"}
  docker run --rm -e RIPRESA_URL=<url> <registry>/ripresa-cli:<version> doctor
  ```

- **PyPI** (not yet published): a wheel per platform wrapping that platform's single executable, as
  ruff and uv ship theirs, for Linux x86_64 and aarch64 (glibc 2.28 or later, so no musl) and macOS
  13.5 or later on arm64 and x86_64 (Node 24's floor; the wheel's tag, `macosx_13_0`, names the
  major version only, so pip also installs it on 13.0 to 13.4, where the executable won't start).
  It installs the executable as the environment's `ripresa`
  script, and `python -m ripresa_cli` runs it too. It's `ripresa-cli`, not `ripresa`, which is the
  Python SDK: the two install side by side, sharing no file (the SDK installs no script, and its
  import package is `ripresa`, the CLI's `ripresa_cli`), so `python -m ripresa migrate` stays the
  SDK's and `ripresa` on PATH is this CLI.

  ```sh {data-illustrative="placeholder: the package isn't published, so its version is the reader's"}
  pip install ripresa-cli==<version>
  ```

**From a checkout, today.** `scripts/build-cli.sh` builds the single executable `cli/dist/ripresa`
(with Node 24, on Linux or macOS), which runs on its own: copy it onto PATH. `cli/packaging/build.sh`
builds the npm package and this machine's wheel from it, which install as the published ones will:

```sh {data-illustrative="placeholder: <out> is a directory the reader picks"}
cli/packaging/build.sh <out>
npm install --global <out>/npm/ripresa-cli-*.tgz
pip install <out>/wheels/ripresa_cli-*.whl
```

and the image builds from the repository root:

```sh {data-illustrative="needs-docker: the image builds and runs with Docker"}
docker build -f cli/Dockerfile -t ripresa-cli .
docker run --rm -e RIPRESA_URL=<url> ripresa-cli doctor
```

## Connecting

The database comes from `--url`, else `RIPRESA_URL`, else the standard PostgreSQL variables
(`PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER`, `PGPASSWORD`, `PGSSLMODE`, `PGSSLROOTCERT`,
`PGSSLCERT`, `PGSSLKEY`, `PGOPTIONS`) and `~/.pgpass`, with node-postgres's defaults for the rest. `--url` and `RIPRESA_URL` must be URLs
(`postgresql://` or `postgres://`): a keyword=value string is refused with exit 2, unshown, since it
may hold a password. Every message about a connection names the host, port, database and user,
and where those settings came from; passwords are never shown.

**Every parameter resolves as libpq resolves it** (CLI Astra review 2, B1). The URL's query is read
as libpq reads it: each parameter one `key=value` pair (a pair without `=` or with a second one is
refused), `%XX` decoded and `+` kept as a `+` (write a space as `%20`), on bytes as libpq decodes
them, so a non-ASCII character written as it is and its escaped UTF-8 bytes are the same (`café` is
`caf%C3%A9`; CLI Astra review 3, S9) and bytes that aren't UTF-8 once decoded are refused, exit 2,
since libpq would send them as they are, `ssl=true` read as
`sslmode=require`, and the **last** occurrence of a repeated parameter wins. A parameter in the URL
wins over its variable, and the variable over the default. node-postgres gets a URL with only the
parameters it resolves as libpq does (`host`, `port`, `user`, `password`), each once, at its last
value; the CLI applies the others itself: the TLS settings below, `options` (else `PGOPTIONS`),
`dbname` (over the URL's path), `application_name` (else `PGAPPNAME`, else the command's own name,
`ripresa-cli` or `ripresa-migrate`, which is the CLI's fallback as `psql` is psql's, so the URL's
`fallback_application_name` has no effect, as in psql), `connect_timeout` (else
`PGCONNECT_TIMEOUT`; whole seconds, at least 2, 0 or less for no limit; 10 s when neither is given)
and `client_encoding` (else `PGCLIENTENCODING`; `UTF8` only, which the CLI always asks for:
node-postgres decodes text as UTF-8).

**An empty value means what it means to libpq** (CLI Astra review 3, B4). It is given: an empty
parameter in the URL hides its variable, and an empty variable counts as set. libpq then reads most
empty values as the default: an empty `sslrootcert`, `sslcrl`, `sslcert` or `sslkey` is
`~/.postgresql/root.crt`, `root.crl`, `postgresql.crt` or `postgresql.key` (never a file name, so
`sslmode=require&sslrootcert=` checks the server against `~/.postgresql/root.crt` when it exists,
as psql does, even after another `sslrootcert` or over `PGSSLROOTCERT`); an empty `host`, `port` or
`user` is the CLI's default (below), the URL's own and the variable unread; an empty `password` is
none, so the password file's, the URL's own and `PGPASSWORD` unread; an empty `passfile` is
`~/.pgpass`, `PGPASSFILE` unread; an empty `options` or `client_encoding` is none, and an empty
`application_name` sends none at all; an empty `hostaddr`, `sslcrldir`, `sslpassword`,
`replication`, `requirepeer`, `gssdelegation`, `ssl_max_protocol_version`, `sslkeylogfile` or OAuth
setting is the default. libpq refuses an empty `sslmode`, `channel_binding`, `connect_timeout`,
`gssencmode`, `sslnegotiation`, `sslcertmode`, `target_session_attrs`, `load_balance_hosts`,
`service`, `keepalives` setting, `tcp_user_timeout`, protocol version or SCRAM key, and so does the
CLI (exit 2). An empty `sslsni`, `sslcompression`, `ssl_min_protocol_version` or `require_auth`
means something of its own (no SNI, compression allowed, no minimum, no method allowed), which the
CLI doesn't implement: refused, exit 2.

A parameter libpq doesn't know
(`statement_timeout`, node-postgres's `ssl=1`, ...) is refused with exit 2, as libpq refuses it, and
so is one of libpq's the CLI doesn't implement, unless at the value that is what it does anyway:
`hostaddr`, `passfile` (use `PGPASSFILE`), `service`, `keepalives` (`1`), `keepalives_idle`,
`keepalives_interval`, `keepalives_count`, `tcp_user_timeout`, `replication` (false),
`target_session_attrs` (`any`), `load_balance_hosts` (`disable`), `min_protocol_version` (`3.0`),
`max_protocol_version`, `gssdelegation` (`0`), the SCRAM keys and the OAuth settings, several
hosts, or their variables; `PGDATESTYLE`, `PGTZ` and
`PGGEQO`, which libpq sends as session settings, are refused too. `krbsrvname` and `gsslib` are
accepted without effect: the CLI doesn't implement GSSAPI, so a server that asks for it fails the
connection. node-postgres's own variables, which libpq ignores (`PGBINARY`, `PGCLIENT_ENCODING`,
`PGREPLICATION`), are ignored. Where no parameter or variable says, the CLI keeps node-postgres's
defaults: host `localhost` (not libpq's socket directory), port 5432, the operating system's user.
A refusal names the parameter and where it came from, never its value, which may be a secret (a
SCRAM key, an OAuth client secret); and no message, warning or `--json` error shows a password,
`sslpassword`, `oauth_client_secret` or SCRAM key, nor the value of a URL parameter the CLI doesn't
implement.

The password file (`PGPASSFILE`, else `~/.pgpass`) is read as libpq reads it, when the server asks
for a password and neither the URL nor `PGPASSWORD` gives one (an empty `PGPASSWORD` counts as
unset). Its lines match as libpq's do: the first whose host, port, database and user match gives
the password; a field that is exactly `*` matches anything, and `\*` is a literal star; a
`localhost` line matches no host, or a socket in a default socket directory (`/tmp`,
`/var/run/postgresql`), and a socket elsewhere only a line naming its directory; the password ends
at the first unescaped colon (write `\:` and `\\` for a colon and a backslash in it). A file that
isn't a plain file, or that has group or world access, is ignored; one that can't be read gives no
password. Each is a warning, and part of the fix when authentication then fails.

**TLS has libpq's meaning.** `sslmode`, `sslrootcert`, `sslcrl`, `sslcert`, `sslkey` and
`sslpassword` come from the URL's parameters, else `PGSSLMODE`, `PGSSLROOTCERT`, `PGSSLCRL`,
`PGSSLCERT` and `PGSSLKEY`, else libpq's defaults: `sslmode=prefer`, and `~/.postgresql/root.crt`,
`root.crl`, `postgresql.crt` and `postgresql.key` when they exist.

| `sslmode` | What the CLI does |
|---|---|
| `disable` | plaintext |
| `allow` | plaintext; when the server refuses that connection, TLS |
| `prefer` (default) | TLS; when that fails short of the network (a server without TLS, a failed handshake or check, an error the server sent), plaintext |
| `require` | TLS, the certificate unchecked, unless a root certificate file exists: then as `verify-ca` |
| `verify-ca` | TLS, the certificate checked against the root certificate file (which must exist) |
| `verify-full` | as `verify-ca`, and the certificate must name the host (`ERR_TLS_CERT_ALTNAME_INVALID` otherwise) |

A root certificate file that exists makes every encrypted attempt check the CA, so `prefer` falls
back to plaintext when the check fails, as libpq's does. `sslrootcert=system` takes the system's
root certificates and implies `verify-full` (a weaker `sslmode` with it is refused), as in libpq 16.
The client certificate is sent when its file exists; its key must then exist and have no group or
world access (0600, or 0640 owned by root), and `sslpassword` decrypts an encrypted key. A
Unix-domain socket never uses TLS.

**Revocation lists, as libpq checks them** (slice 5). When the server's certificate is checked
against a root certificate file, it is also checked against the revocation list `sslcrl` names
(else `PGSSLCRL`; an empty value is this default), else `~/.postgresql/root.crl`: PEM, one list or
more. As in libpq, once a list is given every certificate of the server's chain is checked, each
against its issuer's list (OpenSSL's `CRL_CHECK_ALL`), so the file must hold a current list from
each CA of the chain, its root included. A revoked certificate exits 3 naming the list and where it
came from (`prefer` falls back to plaintext, as libpq's does); a chain the list can't cover, or a
list expired or badly signed, exits 3 too. As in libpq, no list applies without a root certificate
file (`sslmode=require` alone checks nothing) or with `sslrootcert=system`, and a list file that
doesn't exist checks nothing (a warning when `sslcrl` named it). A file that isn't a PEM revocation
list is refused, exit 2, where libpq would silently check nothing. `sslcrldir` (and `PGSSLCRLDIR`)
is refused, exit 2.

**Channel binding has libpq's meaning** (CLI Astra review 2, B2). `channel_binding` (else
`PGCHANNELBINDING`) is `prefer` by default: over TLS, the CLI authenticates with
SCRAM-SHA-256-PLUS whenever the server offers it, binding the session to the server's certificate,
and otherwise falls back as libpq does (SCRAM-SHA-256, or the method the server asks for).
`disable` never binds. `require` binds, and refuses, as libpq does, before it runs anything: a
password request (cleartext or MD5), refused before any password is sent; SASL without
SCRAM-SHA-256-PLUS, or without TLS; and a server that authenticates the client without a
SCRAM-SHA-256-PLUS exchange whose server signature it verified (trust, a client certificate). Each
exits 3, naming `channel_binding=require` and where it came from. `require` works by replacing
node-postgres's handlers for these requests, which are not its public interface, so before each
connection the CLI checks that each one it replaces is there and is what node-postgres calls for
its request; when one isn't (a node-postgres this CLI wasn't built for), it exits 3 before
anything is sent, saying which (CLI Astra review 3, S13).

libpq's other security settings are refused before connecting,
with exit 2, unless at the value that is what the CLI does anyway: `sslnegotiation` (`postgres`
only), `gssencmode` (`disable` only), `sslsni` (`1`),
`sslcertmode` (`allow`), `sslcompression` (`0`), and `sslcrldir`,
`ssl_min_protocol_version`, `ssl_max_protocol_version`, `sslkeylogfile`, `require_auth` and
`requirepeer`, or their variables; so is any other `sslmode`. The CLI never connects with weaker
security than was asked. A failure of TLS itself (a server without it, a certificate that fails the check or doesn't
name the host) exits 3, naming the `sslmode` and where it came from.

Every connection has the SDK's producer limits: 10 s to connect (or `connect_timeout`), a 30 s
statement timeout, a 35 s client-side query timeout, TCP keepalives. `migrate` has no statement
timeout. Each statement is its own transaction, rerun after a serialization failure or deadlock
(40001, 40P01). Every session runs at READ COMMITTED, whatever the role's or the database's default:
the CLI adds `-c default_transaction_isolation=read\ committed -c client_encoding=UTF8` to the
startup options, after the URL's own `options` (or `PGOPTIONS`), so it wins over them. Engine calls are designed for READ COMMITTED, and
`put_queue` refuses changes to per-key settings at REPEATABLE READ and SERIALIZABLE (25000).

Reads need a role mapped to **observer** or **administrator**, but `tasks find`, which needs
**producer** (below); `tasks cancel`, `tasks resume`, `tasks rerun`, `schedules pause` and `schedules resume` need
**administrator** (contract, "Roles, privileges and audit (E20)"). Map a login role, as the
engine's owner:

```sql {data-test="configure-grants"}
select * from ripresa_v1.configure_grants('{"observer": ["ops_viewer"], "administrator": ["ops_admin"]}');
```

Administrative actions go through the engine's audited functions (`cancel`, `resume`,
`pause_schedule`, `resume_schedule`), which record the connecting role (`session_user`) and who it
says it acts for: `--on-behalf-of`, else `RIPRESA_ON_BEHALF_OF`, else the operating system's user
name, with `--reason` if given. Nothing writes to a table directly. `migrate`'s actions are audited
by the engine's migration loop, under the same names (`migrate`, below).

## Output

Human tables by default. With `--json`, every command prints one JSON document on stdout (the shapes
below); an error is one JSON object on stderr, `{"error": {"kind", "message", "fix", "exit"},
"warnings"?: [...]}`, and stdout stays empty. A command's own answer that isn't a success is not an
error: `doctor`'s problems (exit 1) and a refusal in the current state (exit 7: cancelling a finished
task, resuming or rerunning one that can't be, undraining a version that isn't draining, an export that left a
task out) print their document on stdout and no error object; `versions status` of a version that
isn't draining prints its status on stdout and the error (exit 6) on stderr. Times are UTC: ISO 8601
with microseconds in JSON, to the second in tables.

Warnings, the CLI's own and those of Node and node-postgres (a password file it couldn't use),
are printed once, at the end: a `ripresa: warning: ...` line
each, or with `--json` the `"warnings"` of the one object on stderr (`{"warnings": [...]}` after a
command that succeeded). With `--json`, stderr is empty or exactly one JSON object.

Lists are pages by keyset over an index. A page ends with `more: ripresa ... --after <cursor>`
(`"next"` in JSON, `null` on the last page); the cursor is opaque and belongs to the listing that
printed it (the same state, queue and task filters). A row whose ordering doesn't change is never
missed or repeated across pages; live workers move up their list with each heartbeat, so that list
is one page (`workers`, below). Every call the CLI makes reads at most 10,000
index entries, one budget for everything it lists and counts (contract, "Operator reads (E19)"):
a filter the index can't apply, or counts that use the budget up, end a page early, with fewer rows
(perhaps none), `"capped": true` and a cursor to go on from. Counts are bounded: each state is
counted up to a cap (10,000 in `status`, 1,000 per queue in `queues`) or its share of the budget,
and shown as `10,000+` when it stopped there. Exact backlog metrics come with E18; until then
nothing counts a whole backlog. The budget counts the entries a call can see: the index entries of
dead row versions (tasks claimed, finished or deleted since the last vacuum) are passed over
uncounted, each a physical read, so a call reads more than 10,000 entries physically until vacuum
removes them; on a busy table, keep autovacuum keeping up.

## Exit status

| Code | Meaning |
|---|---|
| 0 | done; `doctor` found no problem (warnings allowed) |
| 1 | `doctor` found at least one problem |
| 2 | usage: no command (with `--json`), an unknown command or flag, a missing or invalid argument, a value the engine rejected (22023), a `--url` or `RIPRESA_URL` that isn't a `postgresql://` URL, a setting in the URL's `options` (or `PGOPTIONS`) that PostgreSQL refused at connect (22023, 22P02, 42704), a TLS setting or value the CLI doesn't implement, a root certificate file `verify-ca` or `verify-full` needs that doesn't exist, a private key others can read |
| 3 | connection: refused, unknown host, authentication, no such database, TLS that failed (a server without it, a certificate that fails the check or doesn't name the host), a lock or statement timeout, a terminated backend, a connection lost during the command (for `migrate`, run it again: it resumes), a read-only server |
| 4 | no Ripresa engine, a partial one, or one of another protocol (RP002); `migrate` refusing: a partial install, one from before migrations, a bundle the engine refuses |
| 5 | permission denied (42501): the role's Ripresa mapping; for `migrate`, a role that isn't the engine's owner, or `CREATE` on its schemas granted to another role |
| 6 | the task or schedule doesn't exist; for `migrate`, the migration lock stayed held by another session |
| 7 | refused in the current state: cancelling a finished task, resuming one that isn't quarantined, failed or cancelled, undraining a version that isn't draining, `versions status --wait` timing out; for `migrate`, a migration step failed; for `export`, a task left out (its history changed while it was read, three times) |
| 70 | internal: anything unexpected, an engine error with its SQLSTATE included |
| 130 | interrupted (SIGINT, Ctrl-C), once the command's sessions have ended; or after 5 s, naming those that haven't; or saying it couldn't confirm their end, when a second connection to look can't be opened |
| 143 | stopped by SIGTERM, likewise |

Every error prints `ripresa: <what happened>` and `  fix: <what to do>` on stderr. No stack trace is
ever printed: a top-level handler maps every error, rejected promise and uncaught exception.

## Commands

### `doctor`

Checks the database, the engine and the deployment around them; each problem comes with a specific
fix. Exit 1 when a check found a problem.

| Check | Problem it finds | Seeded in e2e/tests/cli/doctor.e2e.ts |
|---|---|---|
| `postgres` | a server outside PostgreSQL 15 to 18 | not seeded: the suite runs on 15 to 18 only, where it must say ok |
| `engine` | no engine, one schema of two, no `hello()`, missing functions (the SDKs' and the CLI's), a protocol range without 1 | yes: empty database, dropped function, dropped schema, `protocol_range` 2..2 |
| `privileges` | a role mapped to nothing (no USAGE on ripresa_v1), grants that drifted from the role map (re-run `configure_grants('{}')`), a role without observer or administrator (warning); superuser or owner connections are a warning. Run as one of them (whoever can read the mapping), a mapping that still names a dropped role: a role created later under that name would get its Ripresa roles at the next `configure_grants` or install, so re-run `configure_grants('{}')`, which forgets it | yes: unmapped, revoked function, producer only, observer, a mapped role dropped |
| `schema` | the engine's schema version (E17, `ripresa_v1.schema_migrations`) against the bundle this CLI carries (warnings): migrations a newer release registered that the bundle doesn't know, by version or checksum (upgrade the CLI before running `migrate`, which runs only its own bundle's migrations), migrations registered but not applied (finish them with `migrate`), a schema version below the bundle's (`migrate --dry-run`). An engine without the read is a warning | yes: a newer release's migration 2 registered, then applied; migration 1 with another checksum, seen by an observer |
| `listen` | LISTEN that never delivers a notification sent from another session within 3 s, or that fails (a standby) | yes, through a stand-in transaction-mode pooler; through PgBouncer in CI's pooler job |
| `pooler` | transaction pooling, which breaks LISTEN and session advisory locks. How, on one connection: the server process (`pg_backend_pid()`) changes between transactions; a session setting is lost by the next transaction (a pooler handing out server connections in turn). Across doctor's two connections: one server process serves both; a session setting made on one is seen on the other (a pooler reusing the server connection released last, PgBouncer's default, which keeps the first two quiet). Weaker signs, a warning alone: the server listens on another port than the one connected to; port 6432 | yes, as for `listen`, with the stand-in pooler handing out connections in turn and LIFO |
| `tick` | tick's jobs behind by more than 30 s: the oldest overdue scheduled task, expired lease, due schedule, passed deadline, timed-out wait or queued cancellation. The contract says to call `tick` at least once a second (section 6, item 4), so an install that calls it from a once-a-minute cron is unhealthy, and doctor says so whenever it runs more than 30 s after something fell due. A probe the call's budget stopped before it found anything due (a running set larger than the 2,500 tasks one call reads) is a warning: whether tick keeps up is unknown, never "nothing is overdue" | yes: a scheduled task 9 min overdue on the virtual clock, and 45 s, as a minute cron leaves it; 3,001 running tasks with only the last lease expired |
| `quarantine` | quarantined tasks (up to 5 listed) and schedules, read by name in pages of 1,000 up to 10,000: with more schedules than that and none quarantined among them, a warning that it is unknown beyond 10,000, never "none" | yes: a quarantined schedule at position 1,001; 10,001 schedules |
| `versions` | live tasks (ready, scheduled, sleeping, held, waiting or running: `ripresa_v1.version_inventory`, E11) whose (queue, task, version) no live worker (seen within 30 s, not draining) has registered, proven by reading every live worker; when more live workers exist than one call reads (2,500), a warning that it is unknown | yes: version 2 ready and version 3 scheduled, worker of version 1; the worker going quiet |
| `workers` | on the database clock, through `ripresa_v1.worker_health` (warnings, up to 10 of each listed, each count to 1,000): silent workers, registered but not seen within 30 s (six missed heartbeats) though within an hour (check the process: it hangs, was stopped without draining, or can't reach the database; tick takes its tasks back when its leases run out); draining live workers (nothing to do unless one stays draining), counted among the 1,001 most recently seen: with more live and none of those draining, a warning that whether any is draining is unknown beyond them, never "none" (`ripresa workers --all` shows each one's state); stale registrations, not seen for an hour, which exited processes left (harmless, and nothing to do: tick's retention deletes each a week after it was last seen, at its first call after, and doctor says from when; a live worker registers again at its next heartbeat) | yes: a live, a draining, a silent and a stale worker; then the silent one back and the others silent; none; a draining worker behind 1,001 live ones, then seen again, then 1,002 draining |
| `retention` | finished tasks outliving their queue's retention by more than an hour (a problem; when the oldest waits for the retention fence, the backend the fence waits for: its pid, type and transaction age, and the fix names it); `retention_ms` 0 or over 90 days (warnings); a probe that couldn't see, the 20 finished tasks that expire first all set aside by retention (a warning: whether retention keeps up is unknown, never "keeps up") | yes: 8 days after a finish with 7 days' retention; `retention_ms` 0; twenty heads set aside with an overdue task behind them |

Checks that need the engine or the observer role say `skip` when they can't run. JSON:
`{"target", "checks": [{"check", "status": "ok"|"warn"|"problem"|"skip", "summary", "details": [...], "fix"?}], "problems", "warnings"}`.

### `status`

Tasks per state (ready, scheduled, running, waiting, held, quarantined, failed, cancelled, and
finished: succeeded, failed and cancelled together), counted up to 10,000 each; the number of queues,
of live workers and of schedules (by state); and how far tick is behind. JSON: `{"target",
"server_version", "protocol": {"cli", "engine_min", "engine_max"}, "source_hash", "test_install",
"tasks": {"<state>": {"count", "capped"}}, "count_cap", "queues": {"count", "capped"}, "workers":
{"live", "capped", "live_ms"}, "schedules": {"count", "capped", "by_state"}, "maintenance": [{"job",
"due_at", "lag_ms", "item", "capped"}]}` (a maintenance row whose probe the budget stopped before it
found anything has `due_at` and `lag_ms` null; the text says what is unknown on a line of its own
under `tick:`, never "nothing overdue"). With every task in a few states, `status` reads the
budget's share of each: 6,000 ready, 6,000 scheduled and 5,100 running tasks show as `5,926+`,
`2,963+` and `1,111+`; with every state over its share, each live state is counted to at least
1,111. Final tasks, which leave the live tables for the history layout's finished tables, are
counted in one pass on their three shares: finished to at least 3,333, failed and cancelled as
that pass finds them, exact when it isn't capped (`+`), otherwise each capped with no minimum of
its own.

### `queues [--limit <n>] [--after <cursor>]`

Queues by name, 50 a page (at most 100): paused, task counts per state up to 1,000, retention, flow
control's limits (`LIMITS`: `running <n>`, `per key <n>`, either with `(keeps slots)`,
`outstanding <n>`, and the rate limits, `rate <n> / <interval>` and `rate per key <n> / <interval>`,
each with `burst <n>` when its burst isn't its limit; `-` for none), and when the oldest finished
task finished: exact while that task is in the live tables, else, once the queue's final tasks
have moved to the history buckets, estimated to a bucket (the oldest bucket still held, less the
queue's retention: a day's granularity at the default width, earlier when the oldest buckets hold
none of the queue's tasks); `-` only for a queue with no finished task. JSON: `{"queues":
[{"queue", "paused", "retention_ms", "default_max_attempts", "default_max_losses",
"default_lease_ms", "default_retry", "flow": {"max_running", "max_running_per_key", "keep_slots",
"keep_slots_per_key", "max_outstanding", "rate_limit", "rate_interval_ms", "rate_burst",
"rate_limit_per_key", "rate_interval_ms_per_key", "rate_burst_per_key"}, "created_at",
"updated_at", "counts": {"<state>": {"count", "capped"}}, "oldest_finished_at"}], "next",
"capped", "count_cap"}` (a limit is null when the queue has none; a rate limit's interval and
burst are its defaults, 1,000 ms and the limit, when not set). A queue whose
counts the page's budget can't finish goes to the next page; running tasks are counted among the
first 1,111 of the running set, read once a page.

### `queues pause <queue>`, `queues resume <queue>` and `queues set <queue> <setting>=<value>...` `[--on-behalf-of <who>]`

An administrator's changes to a queue, each through `put_queue`, which audits every setting it
changes, from and to; `--on-behalf-of` (default `RIPRESA_ON_BEHALF_OF`, else the OS user, 1 to 255
bytes) is who the audit names, through the transaction's `ripresa.on_behalf_of` (`put_queue` takes
no reason). `pause` stops claims from the queue until `resume`; `set` changes flow control's limits,
retention and the per-task bounds: `max_running`, `max_running_per_key` and `max_outstanding` (a
whole number, or `none` to remove the limit), `keep_slots` and `keep_slots_per_key` (`true` or
`false`), `retention_ms` (milliseconds), `max_task_messages` and `max_task_children` (a whole
number: a task's unconsumed messages and its children that aren't final) and `max_log_entries` (a
whole number: the entries an agent log holds, E22), each once; the engine checks the ranges. Each
shows what it changed, from and to (`queue q: changed` and a line a setting, or `already paused,
nothing changed`); JSON: `{"queue", "changes": {"<setting>": {"from", "to"}}, "settings": {...}}`,
these thirteen of the settings `put_queue` accepts as they are now: `paused`, `retention_ms`,
`default_max_attempts`, `default_retry`, `default_lease_ms`, the five flow-control settings above,
the two per-task bounds and `max_log_entries`. An unknown setting, a value of the wrong kind, a setting given twice or a value out
of the engine's range is refused with exit 2, changing nothing. `put_queue` creates a queue it
doesn't find, so an unknown queue is refused with exit 6, read first with `ripresa_v1.queue(name)`.
What changed is exact: in one READ COMMITTED transaction, a `put_queue` that changes nothing reads
the settings and locks the queue's row, then the change is made, so no other change comes between.

### `workers [--all] [--live-ms <ms>] [--limit <n>] [--after <cursor>]`

Workers as `register_worker` and `heartbeat_worker` recorded them: by default the live ones (seen
within 30 s; workers heartbeat every 5 s), most recently seen first, and with `--all` every
registration, the dead too, by worker id. Each shows its state (live, draining, gone), when it was
last seen, its running tasks, host, pid, SDK, queues and task versions. A page has up to 1,000
workers by default (`--limit`).

Each heartbeat moves a live worker to the top of the live list, so a worker that heartbeats
between two pages would move ahead of the cursor and be missed: the live list is one page. When
more workers are live than it shows, `workers` says the list is capped (`"capped": true`) and
prints no `more:` line; `--all` pages through every registration by worker id, which never
changes, so its pages miss and repeat no one (`more: ripresa workers --all --after <cursor>`).

JSON: `{"workers": [{"worker_id", "queues", "capabilities", "sdk", "host", "pid", "draining",
"registered_at", "last_seen_at", "seen_ms_ago", "live", "running"}], "next", "capped",
"running_capped", "live_ms"}`: with `running_capped`, the running set has more tasks than the call
reads, and each `running` is a lower bound (`3+`).

### `tasks list [--queue <q>] [--state <s>] [--task <name>] [--parent <task-id>] [--worker <worker-id>] [--error-type <type>] [--version <n>] [--enqueued-after <time>] [--enqueued-before <time>] [--limit <n>] [--after <cursor>]`

A page of tasks, 50 by default (at most 1,000). Without `--state`, newest first (ids are UUIDv7);
ready tasks in claim order (queue, task, version, claim rank); running ones by id; succeeded ones by
queue descending (z to a), most recently finished first; any other state by queue descending,
newest first. With a state, the
queue is an index condition; `--task` is one for ready tasks of a queue; any other filter is checked
row by row within the page's bound.

The other filters (CLI slice 6, item 11): `--parent` lists a task's children (the tasks it
spawned), newest first, through the index on `(parent_id, id)`; `--worker` lists the running tasks a
worker holds, from the running set by id, so a running set larger than a page's bound ends the page
early (capped) with a cursor; `--version` is an index condition on ready tasks with `--queue` and
`--task`; `--enqueued-after` (inclusive) and `--enqueued-before` (exclusive) take ISO 8601 times with
`Z` or an offset and are an id range, to the millisecond, since ids are UUIDv7: an index condition on
every listing by id (no state, running, a parent's children, the other states with a queue), and for
finished tasks of a queue `--enqueued-after` also bounds `finished_at`, since no task finishes before
it was enqueued; `--error-type` is checked row by row (failed and quarantined tasks carry one).
Each page's cursor carries its filters: a page goes on only with the same ones (exit 2 otherwise).

JSON: `{"tasks": [{"task_id", "queue", "task", "state",
"version", "priority", "run_at", "enqueued_at", "started_at", "finished_at", "epoch", "failures",
"max_attempts", "losses", "cancel_requested", "parent_id", "error_type"}], "next", "scanned", "capped"}`
(`losses`: lost leases, the recovery budget, never counted in `failures`).

### `tasks show <task-id>`

One task: state, attempts used, times, idempotency key, its worker and lease, deadlines, its wait,
parent, payload size (never the payload), result or error, its last 20 attempts, its checkpoints
(counted to 1,000), the patches its run took (E11: their ids, up to 20 in the order taken, with a
count, from `task_detail`, so every role that may call it sees them) and its audit entries (the first
50, in the order they happened). A quarantined task's state names its error's type (`quarantined: nondeterminism`), and a
nondeterminism quarantine is rendered from its reason (contract, "Changing workflow code (E11)"):
`diverged: at seq 4 the code ran step 'charge-cents'; the history has step 'charge'` (or `the
handler returned`), with what to do: deploy code that replays the history (`ctx.patched` around the
change, or the old version's handler), then resume the task, or cancel it. Exit 6 when it doesn't exist or retention deleted it.
JSON: `{"task": {...}}`, as `ripresa_v1.task_detail` returns it. A task whose deletion retention
has begun (a batch deleted part of its history and left its row for the next) shows `deleting:
being deleted by retention; resume and rerun treat it as gone, and its attempts and checkpoints may
be partial` (JSON: `"deleting": true`).

For a task that looks stuck, it says why (E19's walkthrough, each case a test in
e2e/tests/cli/walkthrough.e2e.ts): a lease that expired on the database clock (its worker stopped
renewing it; tick takes the task back), a paused queue (nothing in it is claimed until an
administrator resumes it with `ripresa queues resume <queue>`), the children a wait is for (the first 10, by id), the
sleep a scheduled task is in and until when, a quarantined task's error, and the limit holding a held
task (below). JSON: `lease_expired`, `queue_paused`, `wait.child_ids`, `sleep` (`{"name", "seq",
"wake_at"}` or null).

A task held by flow control (E09) shows its concurrency key and, under `held by:`, the limit holding
it: its key's (`max_running_per_key`) or its queue's own (`max_running`), at most how many run, the
slots in use, those a lowered limit still owes and the tasks held for it (each counted to 1,000),
whether suspended tasks keep their slots, and what an operator can do: wait for a holder to finish
(`ripresa tasks list --state running --queue <q>`), raise the limit as an administrator
(`ripresa queues set <q> max_running=<n>`, or `max_running_per_key=<n>` for a key's), or cancel the task. JSON: `concurrency_key`, and `flow`: `{"limit": "queue" or "key",
"queue", "key", "max_running", "keep_slots", "in_use", "owed", "held"}`, null for a task that isn't
held. It's read from that limit's own rows by their keys, never `flow_status` over every key.

The result is shown to a role mapped to observer or producer, the roles that read it through
`task`; a role mapped to administrator alone sees its size (`result_bytes`, like `payload_bytes`)
and `result` is absent from its JSON. Errors and audit entries are shown to both operator roles
(contract, "Operator reads (E19)"), and so is the idempotency key, which applications often build
from business identifiers. Who may see a result is judged by the role the CLI logs in as
(`session_user`), not by a role set after login.

### `tasks find --key <key> [--queue <queue>] [--after <cursor>]`

The task an idempotency key names (keys are scoped to a queue), through
`ripresa_v1.find_tasks_by_key`: with `--queue`, one lookup of that queue's reservation; without,
each queue's in name order, within the read budget, every lookup charged as it happens (a queue's,
its reservation's, its task's): up to 5,000 queues a call, 3,333 when each has the key, after which
it prints a cursor to go on from (`--after`, with the same `--key`). Each match shows the task as
`tasks list` does, or `deleted by retention` while its key stays reserved, until `RESERVED UNTIL`.
The key goes to the engine as a bound parameter and is never shown back: not in the output, a
cursor or an error (the shell's history and the process list are the operator's). Exit 6 when no
task holds it in what was probed. JSON: `{"tasks": [{"queue", "task_id", "reserved_until", "task"}], "probed", "next"}`.

**It needs a login with the producer role** (CLI Astra review 3, B5); any other exits 5, saying so,
with the same error whether or not a task holds the key. Applications build idempotency keys from
business identifiers (`invoice-2026-patient-4711`), so a lookup that confirms a guessed key and names
its task discloses data, not an id. A producer can already do that: enqueueing with a key tells it
whether the key was taken, and which task holds it (docs/security/threat-model.md, T26). An observer
or an administrator sees a task's key only through that task (`tasks show`), never by testing a
guess, so neither gets the lookup: operators find tasks by id or by listing them (`tasks list`).

### `tasks cancel <task-id> [--reason <text>] [--on-behalf-of <who>]`

Cancels at once, or for a running task requests it (the worker stops at its next renewal, or tick
cancels the task a lease later). Exit 0 cancelled or requested, 7 already finished, 6 not found.
JSON: `{"task_id", "status": "cancelled"|"cancel_requested"|"already_finished"}`.

**By filter** (CLI slice 6, item 12), `tasks cancel` and `tasks resume` without a task id take the
filters of `tasks list` (`--queue`, `--state`, `--task`, `--parent`, `--worker`, `--error-type`,
`--version`, `--enqueued-after`, `--enqueued-before`, at least one) and act on the tasks they
select: a run lists up to 1,000 of them (in up to 20 pages, the order `tasks list` gives), then calls
the engine once per task, each call audited with `--on-behalf-of` and `--reason`, prints each
task's outcome and the counts, and prints `more: ...` with the cursor (`--after`) to go on from.
`--dry-run` lists the tasks and acts on none. More than one task needs `--yes`: without it the run
stops before any call (exit 2), saying how many match. Exit 0 once every task listed was called
(each one's own outcome is shown: `already_finished`, `not_resumable`...), 6 when none matches.
JSON: `{"action", "dry_run", "tasks": [{"task_id", "state", "status"?}], "counts", "next"}`.

### `tasks resume <task-id> [--reason <text>] [--on-behalf-of <who>]`

Resumes a quarantined, failed or cancelled task: ready now, keeping its checkpoints, with a fresh
attempt budget. Exit 0 resumed, 7 not resumable (its state is shown), 6 not found. JSON:
`{"task_id", "status": "resumed"|"not_resumable", "state"?}`. Resuming a task of a drained
version (E11) is allowed, since it creates no task, and warns: only a worker that still registers
that version runs it, and the drain reports `draining` again until it is gone.

### `tasks rerun <task-id> [--reason <text>] [--on-behalf-of <who>]`

Runs a finished task (succeeded, failed or cancelled) again as a new task, through the engine's
`ripresa_v1.rerun` (contract, section 5, "Administration"), and prints the new task's id. The new
task has what the original was asked to do: its queue, task, version, payload, headers (but the
engine's own, a schedule occurrence's), priority, `max_attempts` and retry policy, per-attempt
deadlines and concurrency key. It is ready now, a task of its own (no parent), without the
original's idempotency key, which stays the original's, and without start or total deadlines,
which were the original's times; it is admitted as any enqueue is, so a queue at its
`max_outstanding` refuses it (exit 7) and a concurrency limit may hold it. Its handler runs again
in full: rerun only what is safe to repeat (a charge, an email). The original is left as it was.
Audited `rerun` on the new task, with the original's id (`rerun_of`), `--on-behalf-of` and
`--reason`. An unfinished task is refused (exit 7, its state shown; a quarantined one resumes with
`tasks resume`), and so is one that retention or `purge` deleted, its payload gone with it (exit
6, as for an unknown id). JSON: `{"task_id", "status": "rerun"|"not_finished", "new_task_id"?,
"state"?}`.

### `schedules [list] [--limit <n>] [--after <cursor>]`

Schedules by name: state, when (cron or interval and time zone), the task it enqueues, next and last
fire, how many fired, owner. Like the task lists it carries no values: each `spec` is the
schedule's timing, policies and options without the payload and the headers (`payload_bytes`
instead), and of an error only its type. `schedules show` has the whole definition. JSON:
`{"schedules": [{"name", "owner", "state", "spec", "payload_bytes", "next_fire_at",
"pending_fire_at", "last_fire_at", "last_task_id", "fired", "overlapped", "dropped",
"missed_through", "handled_through", "error_type", "created_at", "updated_at"}], "next"}`.

### `schedules show <name>`

One schedule with its policies, counters, error and next five fire times (UTC and local). Exit 6
when it doesn't exist. JSON: `{"schedule": {...}, "next_fire_times": [{"fire_at", "local_time"}]}`,
the schedule as `ripresa_v1.schedule` returns it: its whole definition, payload and headers
included, and its whole error.

### `schedules pause <name>` and `schedules resume <name>` `[--reason <text>] [--on-behalf-of <who>]`

Pause (nothing fires until resumed; a waiting occurrence is dropped) or resume (a paused schedule
from now, a quarantined one from where it stopped). Exit 0 done or already so, 6 not found. JSON:
`{"schedule", "status": "paused"|"already_paused"|"resumed"|"already_active"}`.

### `schedules preview <name> | --spec <json> [--count <n>]`

The next fire times (10 by default, at most 1,000) of a stored schedule, or of a definition as
`put_schedule` takes it, storing nothing. JSON: `{"fire_times": [{"fire_at", "local_time"}]}`.

### `versions [--queue <q>] [--live-ms <ms>]`

The [version inventory](../.ael/versioning.k) (contract, "Changing workflow code (E11)") shows
each (queue, task, version) with live tasks or a drain, its tasks by state (ready,
scheduled, sleeping, held, waiting, running, quarantined), the oldest (the lowest id), the live
workers that register it and its drain, through `ripresa_v1.version_inventory`, a page of keys at a
time until the keys and the running set are both read. Every field says what it knows: a capped count
prints with `+`, an unknown one as `?`, a running count met only in the running set's later pages as
a lower bound (`1+`), and an oldest that isn't proven as `≥ <time>`, which authorizes nothing (to
retire a patch, `ripresa export --live` and `python -m ripresa replay`). A `stranded:` line names
each version with live tasks and, proven by reading every live worker, no worker that registers it;
`unknown` when there are more live workers than one call reads. Observer or administrator. JSON:
`{"versions": [{"queue", "task", "version", "ready", "scheduled", "sleeping", "held", "waiting",
"running", "quarantined", "capped", "oldest", "ready_since", "workers", "stranded", "drain",
"running_seen"?}], "running_exact", "workers_exact", "complete"}`.

### `versions drain`, `versions undrain` `<queue> <task> <version> [--reason <text>] [--on-behalf-of <who>]`

`drain` stops new tasks of a version (`ripresa_v1.drain_version`): every enqueue, `enqueue_many`,
spawn, schedule occurrence and `continue_as_new` into it raises `RP004` (the SDKs' `VersionDrained`),
while workers of the version go on claiming its live tasks. `undrain` undoes it. Administrator,
audited. Exit 0 draining (or already draining) and undrained, 7 undrain of a version that isn't
draining. JSON: `{"queue", "task", "version", "status"}`.

### `versions status <queue> <task> <version> [--wait] [--interval-ms <ms>] [--timeout-ms <ms>]`

A drain's state (`ripresa_v1.drain_status`, at READ COMMITTED, each call its own transaction):
`settling` while a transaction that may have missed the drain is open (it names the backend's pid and
its snapshot or xid, or a prepared transaction), `draining` while live tasks of the version remain
(each state's yes or no), `empty` once none is left and no enqueue that missed the drain can still
commit one. A call during which the drain is undone or redone raises 40001 and is made again at once.
`--wait` polls (every `--interval-ms`, a second by default) until `empty`, printing each change, and
says when the drain's generation changes between two calls (an undrain and a new drain);
`--timeout-ms` gives up after that long (0, the default: never). Every duration the CLI takes is in
milliseconds, its flag named `-ms`. Administrator, on a
primary. Exit 0 (with `--wait`, once empty), 6 not draining, 7 `--wait` timed out or the version was
undrained meanwhile. JSON: `{"queue", "task", "version", "status": {"state", "generation", "live",
"waiting_for", "schedules", "drained_at", "settled_at"}, "changes"?}`.

### `export [--queue <q>] [--task <name>] [--version <n>] [--live|--finished|--all] [--ids <file>] [--limit <n>] [--no-results] [--snapshot task|whole] [--out <file>]`

Writes tasks' recorded histories in [export format 1](../.ael/versioning.k) for
`python -m ripresa replay`: a header line (`{"type": "export", "format": 1, "protocol": 1,
"exported_at", "source_hash", "snapshot", "filter"}`), then each task's lines together, its task,
attempts, checkpoints (patches first), children's rows and its `end` line with their counts. Live
tasks by default (every state but the final three; `--finished`, `--all`), up to `--limit` tasks
(10,000). Observer: **the file holds production data** (payloads, step values, messages and, without
`--no-results`, results), and the CLI says so.

Each task's lines come under one snapshot. The CLI reads pages in `REPEATABLE READ READ ONLY`
transactions, committed at task boundaries, so a snapshot lives for the pages of at most one task that
runs across calls (more than 32 MiB of history); it holds a task's lines until their `end` line (in
memory up to 64 MiB, then in a temporary file). When a continuation fails (25000, 40001 from a hot
standby's recovery conflict, a terminated backend), it rolls back, drops the task's lines and exports
it again from its first line, at most three times; then it leaves the task out, names it, and exits
7. With `--snapshot task` (the default) the file isn't one point in time: a task moving between
states between two pages can be missed or met twice (the replay keeps the first complete copy).
`--snapshot whole` keeps one transaction for the whole export, one point in time, holding back
vacuum on a primary for its whole run; on a hot standby a recovery conflict can cancel it, and it
stops (exit 7). The summary (tasks, lines, bytes, tasks left out, whether a page was capped) goes to
stderr; with `--json`, which needs `--out`, to stdout as `{"file", "tasks", "lines", "bytes",
"left_out", "incomplete", "page_capped", "limit_reached", "snapshot", "point_in_time"}`.

### `migrate [--dry-run] [--role <owner>] [--takeover] [--lock-wait-ms <ms>]`

Runs E17's migration loop (contract, "Upgrades and history (E17)"), of which the CLI is the default
runner. A database without Ripresa is first installed from the SQL files the CLI carries, in one
transaction under an advisory lock; the role that runs it (or `--role`'s) owns the engine, and the
install records the bundle's base migration. Then, as on any install, the loop runs over the
migration bundle the CLI carries (sql/migrations/bundle.json, byte for byte; `RIPRESA_BUNDLE`
replaces it with a file's): the engine plans and records every step, and the CLI runs each one on
the one session that holds the migration lock. A `tx`, `batch` or `check` step runs in a
transaction that `migrate_begin` marks as the step's, and commits with its report; a step whose
lock blocks writes goes in one message with its report and `COMMIT`; a `nontx` step runs outside
any transaction, recorded as started first; a step a lock timeout, serialization failure or
deadlock stopped (55P03, 40001, 40P01) runs again after a back-off that starts at 200 ms and
doubles with each failure in a row, up to 5 s. Every report that commits (`migrate_done`, a batch's
`again` included, or `migrate_cleaned`) sets the count and the back-off back to none, and the run
stops (exit 7) when 20 attempts in a row have failed, saying how many.

Only the owner of the ripresa and ripresa_v1 schemas migrates: connect as the owner, or as a login
that is a member of it with `--role <owner>`. A run stopped anywhere (killed, its connection lost, a
step failing) resumes with the next run: a `nontx` step that was interrupted gets its cleanup
first. An install from before migrations is refused (exit 4) with how to adopt it: run the release's
sql/ripresa/970 to 974 on it once, as the owner, in one transaction.

The engine audits each migration action it commits, in the action's own transaction (contract,
"Upgrades and history (E17)", "The audit"): the install into a database without Ripresa
(`migrate_install`), an install adopted as the base (`migrate_adopt`), a migration registered
(`migrate_register`) or replaced (`migrate_replace`), a step done (`migrate_step`), the migration
applied (`migrate_apply`), a `nontx` step started (`migrate_start`, its `attempt` above 1 on a
resumption), set back to run again (`migrate_reset`) and its cleanup (`migrate_cleanup`), a run's
first committed chunk of a `batch` step (`migrate_batch`: a run killed after committing chunks keeps
its author, and the run that resumes is audited too), and an error recorded (`migrate_fail`, with its
SQLSTATE only), and a takeover (`migrate_takeover`, naming the session it ends: its pid, login,
application, start and state, and which lock it held), committed before that session is signalled.
The `actor` is the login that connected (with `--role`, the member, not the owner);
`on_behalf_of` is `RIPRESA_ON_BEHALF_OF`, else the operating system's user name (at most 255 bytes,
else exit 2), which the CLI sets as the session's `ripresa.on_behalf_of` over any startup option. A
step that fails leaves no row of its own. A dry run writes none: it tells the engine its transaction
is a dry run's (`ripresa.migrate_dry_run`), so it changes no row and no sequence. The engine ignores
that setting when it comes from a startup option (`PGOPTIONS`, a pooler's options), so a real run is
audited whatever the session was started with.

It prints what happens as it happens: the migrations by status (`installed`, `adopted`, `applied`,
`in progress`, `replaced`, `registered`, then `newer` for those the database has beyond the bundle),
each statement's outcome (`2.1 tx run: done in 12 ms`), a batch's progress, each retry
(`2.1 tx run: 55P03 after 301 ms, again in 250 ms`), then the schema version it reached.
For a step sent in one message, it also reports the message duration through `COMMIT` or
`ROLLBACK`, including lock waits. `--dry-run` lists every step not done, in the order
the run takes them, with its kind, what the run would do with it now (`run`, `cleanup` or `done`),
the locks it takes, its lock budget (`-` when its lock lets writes through), its statement timeout,
its estimate, its earlier attempts and its statement, and writes nothing: it loads the bundle in a
transaction it rolls back, and releases the lock. For a database without Ripresa it lists the
install's files.

JSON: `{"dry_run", "plan": {"action": "install"|"migrate"|"refuse", "summary", "steps": [{"id",
"description"}], "sources": {"hash", "files", "origin", "bundle"}, "notes", "fix"?}, "result":
{"action": "installed"|"migrated"|"none"|"planned", "summary", "lock": {"status", "from"},
"migrations": [{"version", "name", "status"}], "plan": [{"version", "step", "kind", "next", "locks",
"lock_budget_ms", "lock_timeout_ms", "statement_timeout_ms", "estimate_ms", "attempts", "cleanups",
"last_error", "statement"}], "steps": [{"run_id", "backend_pid", "version", "step", "kind", "phase", "status", "attempt",
"ms", "message_ms"?}], "schema_version"} | null}`: `result` is null for a refusal and for an install's dry
run, `plan` holds the dry run's steps, and `steps` what the run did, one entry per attempt, a retry
being a step whose `status` is the SQLSTATE. `run_id` is a UUID unique to this invocation,
`backend_pid` identifies its PostgreSQL session and `attempt` counts this step's attempts from 1.
For a step sent in one message, `message_ms` is an **upper bound on lock hold time**. It includes
time waiting to acquire locks and runs through the reply to `COMMIT` or, on failure, `ROLLBACK`.
If the command reports an error after collecting step events, the JSON error document on stderr
includes those events in a top-level `steps` array, including a failed attempt with a SQLSTATE.

A step whose lock blocks writes starts its single message with the comment
`/* ripresa-migrate <version>.<step>#<attempt> <run_id> */`. This identifies the invocation and
attempt even when PostgreSQL truncates the end of `pg_stat_activity.query`. The upgrade job
subtracts only waits sampled during that invocation for that attempt while it held no lock that
blocks writes. The session keeps its `application_name` (`ripresa-migrate` or `PGAPPNAME`).

Exit 0 migrated or nothing to run, 3 the connection failed or was lost, 4 a database it can't migrate
(a partial install, one from before migrations, a bundle the engine refuses), 5 not the owner (or
`CREATE` on the schemas granted to another role: revoke it, as `configure_grants('{}')` does), 6 the
migration lock is held, 7 a step failed, 130 or 143 SIGINT or SIGTERM.

**When the engine refuses a step or the bundle** (CLI slice 6, item 9), the error shows the
engine's message, then a fix of its own, never the owner advice a role that isn't the owner gets:
a report refused (42501) because an object in the schemas belongs to another role (give it to the
owner or drop it, then run again; a step that gave it away is a broken release), or because the
step wrote the cluster's roles, memberships, role settings, tablespaces, parameter privileges or
databases (an event trigger of the database's, to disable for the migration, or a broken release;
nothing of the step committed); `track_counts` off at `migrate_begin` (55000: turn it back on where
it was turned off) or turned off by the step itself (a broken release); a nontx
`REINDEX ... CONCURRENTLY` refused at load (22023, exit 4: rebuild an index as two steps instead);
and, from E17's machinery round 7, a session at REPEATABLE READ or SERIALIZABLE (25000: a step's
`SET`, or a pooler that drops the CLI's startup options, which ask for READ COMMITTED). Each but
the bundle's exits 7.

**Every exit cleans up.** `migrate` runs the loop on a session it opens for the run, in autocommit,
and closes it on every exit: success, a stop, an error before or during a step, a failed dry run,
the lock's deadline, a lock taken in part. Those exits close an idle session, which the server
answers once it has ended it and released the migration lock, so the next run can start at once and
resumes. The error that ended the run is the one reported; a failure to close is added to it.

**SIGINT and SIGTERM.** Closing a socket proves nothing while a statement runs: the server would go
on with it, holding the lock, until it next checked the connection. So on a signal `migrate` exits
only once its session has ended. The CLI refuses anything further the run would send, and cancels
the running statement from a second, short connection with the same settings (`pg_cancel_backend`
of its own session). Then it runs the cleanup on its own session: `ROLLBACK` if a transaction is
open, `migrate_unlock()`, the close. A statement still running 1 s after its cancel (a backend
blocked writing to a program, say) gets `pg_terminate_backend` from the second connection instead (a
role may end its own sessions). Either way the CLI looks for the session in `pg_stat_activity`
every 50 ms, within 5 s of the signal, and says it ended, so the run holds no lock, only once it is
gone; then it exits 130 or 143. Until then it says only what it sent (CLI Astra review 3, S8): a
statement it canceled ended on the cancel, while one that didn't is reported as "requested
cancellation ... sent pg_terminate_backend (requested termination)". A session still there at 5 s
is named, with the lock released when it ends, never said to have ended, and a second connection
that can't be opened is said to leave the end unconfirmed; the exit code is the same. Every other
command stops its sessions the same way. A second signal exits at once.

**When the migration lock is held.** Another session holds it: another migration, the owner's
maintenance pass, a client that lost its connection, or a session of a role that isn't a migrator.
`migrate` prints the engine's advice, which names the session (its pid, role and application) and
who can end it, checks again about once a second for `--lock-wait-ms` (60 s by default), then exits
6. Run it again once that session is done. A stuck session of the owner's own login is ended by
`migrate --takeover`, as the owner may end its own sessions; a stuck client that logged in as your
own login role and set its role to the owner is ended by `migrate --takeover --role <owner>` run as
that same login, which ends it as the login role ("held by your login role"). `--takeover` never ends
another login's session: its own role, a superuser or a member of `pg_signal_backend` ends it, with
the `pg_terminate_backend` the advice gives. Ending a session is audited before it happens: the
engine's `takeover` answer records the calling session, the holder and the key in a
`migrate_takeover` row without signalling that holder. The CLI asks again under the same deadline.
The engine checks the 60-second window after reading the audit. Before a signal the engine or CLI
tries the key again and checks that the same session still holds that key in this database.
A connection returned to the pool after releasing the key can continue working. For a holder of your login
role the CLI checks the session's start against the time of the audited request as that login.
`--dry-run` with `--takeover` is refused (exit 2) before connecting:
a dry run changes nothing and ends no session.

One deadline, `--lock-wait-ms` from the first try on a monotonic clock, bounds every call of the
acquisition: each retry while the lock is held, the takeover's wait for the old session to end, and
the tries after it. Before each call the CLI sets `statement_timeout` to the time left, as its own
statement, and puts the session's value back once it has the lock. So a call the engine holds (the
owner's takeover waits inside `migrate_lock`, at most about 1 s, for the session it ends, and
answers `held` if that session is still there, its advice saying it was asked to end) is canceled at
the deadline, and once no time is left no further call is made. Either way the CLI releases whatever
it took (`migrate_unlock()`: one key of the two, or what a canceled takeover got) and exits 6, naming
the holder from the last answer (and a session of this login it ended on the way), or saying that
`migrate_lock` hadn't answered and how to find the holder. An answer the server gave within the time
left is taken as it is. The own-login takeover
calls `pg_terminate_backend` without a timeout, whose answer proves nothing, and looks for the
session in `pg_stat_activity` every 50 ms: a session that is still there at the deadline (a backend
blocked in a write or a program handles the signal only once that returns) stops the run with exit
6, naming its pid. `--lock-wait-ms 0` makes one try, which waits for nothing, and `--takeover` with
it is refused (exit 2): a takeover needs time for the session it ends.

**When a migration can never complete.** A step that fails on every run (exit 7, naming the
migration, step, kind, SQLSTATE and message) keeps the database at the migration before it, while
the previous release's workers keep running. When its cause can be fixed (data a check gates on,
disk space, a lock held for good), fix it and run `migrate` again. When it can't (a gate on data
that never clears, a unique index meeting duplicates), the fix is a release whose migration
`replaces` the broken one's checksum: run that release's `ripresa migrate`, which reports the
migration `replaced` and runs the new steps (those done or started here must be the same, member for
member). An applied migration is never replaced: a release fixes it forward with a new one. A
bundle whose migration a later release replaced here is refused (exit 4): use that release's CLI
or a newer one.

`migrate` sits behind a `Migrator` interface (`plan`, read from the catalog, then `apply`, on a
session of its own), the engine's install and loop being one implementation: the partition
maintainer's sidecar will drive the same loop.

### `help [<command>]`, `--help`

The commands, a group's (`ripresa tasks --help`) or one command's arguments, flags, output and exit
codes (`ripresa tasks list --help`, `ripresa help tasks list`); exit 0. `ripresa` alone prints the
command list and exits 2; with `--json` it's a usage error like any other. With `--json`, help is
`{"commands": [...], "global_flags": [...]}`, or `{"command": {...}}` for one command, each command
`{"command", "usage", "summary", "args": [{"name", "help", "optional"}], "flags": [{"name", "type",
"value", "help"}], "details"}`.

### `version`

The CLI's version, its protocol, the SDK and Node versions, and the source hash of the engine it
installs; with `--url` or `RIPRESA_URL`, the server's version and installed protocols too. Needs no
database otherwise. `RIPRESA_SQL_DIR` replaces the carried SQL files with a directory's,
`RIPRESA_BUNDLE` the carried migration bundle with a file's, and `RIPRESA_MIGRATE_BACKOFF_MS`
(0 to 60,000) `migrate`'s first back-off after a retryable error, its cap 25 times that (tests use
them; an operator runs what the CLI carries, with the default back-off).

## The read functions

The CLI and the UI read through these `ripresa_v1` functions (sql/ripresa/930 to 940), granted to
observer and administrator, but `find_tasks_by_key` to producer alone and `role_map` to every role. Every one is SECURITY DEFINER with the fixed
search_path; every one but `role_map`, which reads only the role map and the catalogs, keeps to its
indexes whatever the statistics say (sequential scans, bitmap scans, sorts and incremental sorts
off) and reads at most 10,000 index entries a call; e2e/tests/cli/plans.e2e.ts
guards their plans and e2e/tests/cli/budget.e2e.ts counts what each call reads. Their signatures,
roles, bounds, cursors, orderings and caps are public interface, stated in the contract's
[Operator reads (E19)](design/core-contract.md#operator-reads-e19), with who sees a task's result.

| Function | Returns |
|---|---|
| `task_counts(p_queue text default null, p_cap int default 10000)` | `(state, count, capped)` per state, `finished` included |
| `list_tasks(p_queue text, p_state text, p_task text, p_after jsonb, p_limit int default 50)` | `{"tasks", "next", "scanned", "capped"}` |
| `task_detail(p_task_id uuid)` | the task as one JSON object, or NULL |
| `find_tasks_by_key(p_key text, p_queue text default null, p_after text default null)` | `{"tasks": [{"queue", "task_id", "reserved_until", "task"}], "probed", "next"}`: the key's reservations, never the key |
| `list_queues(p_after text, p_limit int default 50, p_cap int default 1000)` | `{"queues", "next", "capped"}` |
| `queue(p_name text)` | one queue's settings, the columns `put_queue` returns; no row for an unknown queue |
| `schema_migrations(p_after int default 0, p_limit int default 100)` | `{"schema_version", "migrations": [{"version", "name", "checksum", "steps", "recorded_by", "registered_at", "applied_at"}], "next"}` |
| `worker_health(p_live_ms int default 30000, p_stale_ms int default 3600000, p_limit int default 20)` | `{"live", "draining", "silent", "stale"}`, each `{"count", "capped"}`, the last three with `"workers"` |
| `list_workers(p_all boolean default false, p_live_ms int default 30000, p_after jsonb, p_limit int default 50)` | `{"workers", "next", "running_capped"}` |
| `list_schedules(p_after text, p_limit int default 50)` | `{"schedules", "next"}` |
| `ready_versions(p_live_ms int default 30000, p_limit int default 100, p_after jsonb default null)` | `{"versions": [{"queue", "task", "version", "ready", "capped", "oldest_run_at", "workers"}], "next", "capped", "workers_capped"}`: a page of ready routing keys |
| `maintenance_lag(p_running_tasks)` | `(job, due_at, lag_ms, item, capped)` per tick job with something due, or whose probe the budget stopped; the running probe reads to `p_running_tasks` tasks (default 2,500, the CLI's) |
| `role_map()` | `(role, signature, installed, mapped)`: the role map as it applies to the caller |

Two indexes back them: `tasks_listed (state, queue, id)` over scheduled, waiting, held,
quarantined, failed and cancelled tasks (claims, renewals and immediate enqueues never touch it), and
`workers_seen (last_seen_at, id)`, which makes heartbeats non-HOT.

## Building and packaging

- `cd cli && npm ci && npm run build`: typechecks the CLI with the SDK's sources (the `ripresa/admin`
  subpath, mapped by cli/tsconfig.json) and bundles it, the SDK's client parts, node-postgres and the
  engine's SQL into `cli/dist/ripresa.cjs` (Node 22 or later). That file is the npm package's `bin`.
  The SDK's dependencies must be installed (`npm ci` in sdk/typescript) for the typecheck.
- `scripts/build-cli.sh [--smoke]`: the single executable `cli/dist/ripresa`, Node 24 with the bundle
  injected (Linux and macOS), and its smoke test. CI runs the CLI's e2e tests against it. It carries
  no V8 code cache, which differs from one build to the next: two builds of one commit with the same
  Node are identical byte for byte, and so are the wheels and the image made from them.
- `docker build -f cli/Dockerfile -t ripresa-cli .` from the repository root: the container image,
  the executable on `gcr.io/distroless/cc-debian12:nonroot`, both bases pinned by digest. The
  executable is PID 1 and handles SIGINT and SIGTERM itself.
- `cli/packaging/build.sh [--wheel-only] <out>`: the npm package (`npm pack`, into `<out>/npm`) and
  this platform's wheel (`cli/packaging/wheel.py`, into `<out>/wheels`). `.github/scripts/build-packages.sh`
  calls it with the other packages. `cli/packaging/smoke.sh npm|wheel|image <package>` installs one
  as a user would (a scratch npm prefix, a scratch virtualenv, `docker run`) and runs
  `version --json`, and with `RIPRESA_URL` set `migrate` and `doctor`. The release dry run builds
  every package twice from two checkouts and compares the checksums (the image by digest), builds the
  wheels for linux aarch64 and macOS on runners of those platforms, smoke-tests them all, writes
  SBOMs, and lists every artifact's checksum; it signs only when asked to, and publishes nothing.
- Tests: `scripts/e2e.sh tests/cli` builds the bundle when it's older than its sources and runs it;
  `RIPRESA_CLI_BIN=<path>` runs another build, the single executable say. The TLS tests
  (tls.e2e.ts, tls-crl.e2e.ts, channel-binding.e2e.ts) start their own PostgreSQL with `initdb` and
  `pg_ctl`: from `RIPRESA_E2E_PG_BIN` when it is set (that directory alone), else `pg_config
  --bindir` or the usual Homebrew and Debian places. Without them they skip, except with `CI` set,
  where they fail; CI's CLI job installs PostgreSQL 16's server package for them.
