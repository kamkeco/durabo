# Threat model

What Ripresa's SQL engine protects, from whom, and how; what it leaves to the deployment; and what is still open. It covers the engine (`sql/ripresa/`) and its contract with SDKs ([`docs/design/core-contract.md`](../design/core-contract.md), "Notifications" and "Roles, privileges and audit"). The SDKs (E12, E13), the CLI and UI (E19) and the supply chain (E01) get their own sections when they exist. Epic: [E20](../../epics/E20-security.md). Written on 2026-10-28, before any external review.

## What we protect

| Asset | Why it matters |
|---|---|
| Task data: payloads, results, checkpoint values, messages, errors, headers | Application data, often personal or secret. Ripresa stores it and must not copy it anywhere else |
| The state machine: states, epochs, lease tokens, checkpoints | Exactly-once effects and recovery depend on it. A forged transition can run a step twice or lose a task |
| The engine's clock (`ripresa.now()`) | Deadlines, retries, leases and sleeps run on it |
| Availability of enqueue, claim and the lease-owned transitions | Producers and workers stall without them |
| The audit log | The record of who cancelled, resumed or reconfigured what |
| The cluster the engine shares | Ripresa usually lives in an application's own database, beside other applications |

## Who acts

| Actor | Trust | Reaches the engine through |
|---|---|---|
| Owner | Trusted: runs migrations | Owns every object |
| Producer (application servers) | Trusted to enqueue, not to run or administer tasks | The producer functions |
| Worker (SDK processes running user code) | Trusted to run any task of the queues it names | The worker functions |
| Observer (dashboards, metrics) | Read-only | The observer functions and views |
| Administrator (operators, admin tools) | Trusted to cancel, resume and configure | The administrator functions |
| Other roles of the same cluster | Untrusted | Nothing of Ripresa's; but PostgreSQL lets every role LISTEN and NOTIFY on any channel |
| Superusers and the host's administrators | Trusted, out of scope | Everything |

The network between clients and PostgreSQL (TLS, authentication, `pg_hba.conf`) is the deployment's, as is protecting backups and the server's logs.

## Threats and what answers them

Status: **mitigated** (with the test that shows it), **accepted** (with the reason), or **open**.

| # | Threat | Answer | Status |
|---|---|---|---|
| T1 | SQL injection through an API argument | Every function runs static SQL; values reach queries as parameters. `scripts/check-sql.sh` reads every function and install `DO` block with PostgreSQL's own parser (`libpg-query`) and fails on any dynamic command that isn't one string literal (checking the SQL inside it), on functions that run SQL text or read what a value names (`query_to_xml`, `table_to_xml`, `cursor_to_xml`, `database_to_xml` and kin, `ts_stat`, `ts_rewrite`, `dblink`), on calls outside `pg_catalog` and Ripresa's schemas, and on any body it can't read (it fails closed). The one exception, `ripresa.set_privilege` (GRANT and REVOKE for `configure_grants`), passes only for three fixed templates filled with variables: objects from OIDs, which PostgreSQL renders schema-qualified and quoted, privileges from a fixed list, roles with `%I` after checking they exist | Mitigated: `e2e/tests/security/check-sql.e2e.ts` plants every bypass the review found (a quoted name, a SQL-standard body, an evaluator inside an `EXECUTE` literal, the `*_to_xml` family, a nested `DO`, a `DO` block in an install file, another language) and safe code the old tokenizer rejected |
| T2 | Hijacking a `SECURITY DEFINER` function through `search_path` (a temporary or writable schema shadowing an operator or function) | Every `ripresa_v1` function sets `search_path = pg_catalog, ripresa, pg_temp`; no internal function is `SECURITY DEFINER`; PUBLIC can't create objects in Ripresa's schemas | Mitigated: check-sql's `definer` rule, the access-matrix test |
| T3 | A client reads or writes tables directly, around the state machine | No role but the owner has any privilege in the `ripresa` schema; the API is the only way in | Mitigated: `e2e/tests/security/access.e2e.ts` checks every role and PUBLIC against every function, table, sequence and schema |
| T4 | A role calls functions beyond its job (a producer claims or resumes; a dashboard enqueues) | Five roles, mapped by `configure_grants`, which converges the ACLs to exactly the mapping and revokes anything else, hand-made grants and PUBLIC included | Mitigated: `access.e2e.ts` (matrix, behaviour as each role, convergence) |
| T5 | A function added later (an upgrade, a hand-made helper) is executable by PUBLIC, as PostgreSQL's default allows | The install revokes PUBLIC's default `EXECUTE` for functions the installing role creates in the database, and fails if anything in Ripresa's schemas is left open to PUBLIC; a function gets to a role only through the role map. Default privileges belong to the creating role, so migrations run as the owner (the contract says what one run by another role must do) | Mitigated: `access.e2e.ts` creates functions after install. Side effect, documented in the contract: the owner's functions in other schemas of that database lose the PUBLIC default too |
| T6 | Moving the engine's clock: any session can set `ripresa.fake_now`, a test hook, and make deadlines pass, leases expire or sleeps end early | Honoured only on a test install, a flag the install records once from a setting of the installing session, in a table only the owner writes | Mitigated: `e2e/tests/security/install.e2e.ts`, on a production-style install by a non-superuser owner |
| T7 | Payloads leaking into notifications, error messages or the audit log, and from there into logs and monitoring | Notifications carry no payload; engine errors name the field and the rule, never the value; audit details never hold payloads, results, errors or checkpoint values (`resume` used to copy the task's error, which may quote the payload) | Mitigated: `e2e/tests/security/canary.e2e.ts` runs a workload with a canary everywhere |
| T8 | Payloads leaking through PostgreSQL itself | Out of the engine's reach: the server's log can record statements and bind parameters (`log_statement`, `log_min_duration_statement`, `log_parameter_max_length`, `log_parameter_max_length_on_error`), and PostgreSQL's own input errors (invalid JSON text) quote the bad token before Ripresa sees it. Deployments should set `log_parameter_max_length = 0` and `log_parameter_max_length_on_error = 0` and keep `log_statement` at `ddl` or `none` | Accepted: documented here; the user documentation (E21) repeats it |
| T9 | A forged lease-owned transition: completing or failing a task you don't hold | Fencing: every lease-owned call needs the current epoch and the random lease token (122 bits from `gen_random_uuid`), which only `claim` returns, to the claimer | Mitigated by the engine core's fencing tests (`e2e/tests/engine/fencing.e2e.ts`) |
| T10 | One worker or producer reading or acting on another tenant's tasks | Not separated in 1.0: any worker may claim from any queue it names, any producer may read any task whose id it knows (ids are UUIDv7 with 74 random bits, so unguessable, but they appear in logs) | Accepted: tenant isolation with row-level security is a 1.x candidate (E20, "Not in this epic"). Use separate databases to separate tenants |
| T11 | Forged or snooped notifications: PostgreSQL has no privilege for LISTEN and NOTIFY, so any role connected to the database can listen on Ripresa's channels or notify them | Notifications carry no data: a listener learns only timing (a shard got work, a task with an id it knows finished); a forged one costs a spurious claim or read. Nothing depends on a notification arriving | Accepted |
| T12 | Exhausting PostgreSQL's notification queue (a session that LISTENs and then idles in a transaction, anywhere in the cluster) so that every notifying commit fails | Ripresa stops notifying above half full and falls back to polling; a commit that notified below half can still fail with `54000` if the queue fills before it commits, rolling back as a whole. `ping_listener` reports the usage so SDKs can warn. Deployments should set `idle_in_transaction_session_timeout` and monitor `pg_notification_queue_usage()` | Mitigated for Ripresa's own load; the residual commit failure is documented in the contract |
| T13 | NOTIFY's cluster-wide commit lock throttles enqueue throughput (measured 1–9% in most runs, 20–39% on a saturated 2-vCPU server) | Coalescing per transaction and shard; switches per installation and per queue; poll-only mode | Accepted with the switches; E16 measures the reference environment |
| T14 | Two-phase commit: a transaction that NOTIFYs can't be PREPAREd, so an enqueue inside an XA transaction fails | Turn notifications off for the queues such transactions touch | Accepted: documented in the contract |
| T15 | Installing as a superuser, so every `SECURITY DEFINER` function runs as one and any flaw escalates to the whole cluster | The engine installs and runs as an ordinary role: no extension, no event trigger, no cluster-wide object | Mitigated: `install.e2e.ts` installs as a fresh non-superuser role. The recommendation is the deployment's to follow |
| T16 | Ripresa creating or changing cluster-wide objects (roles, settings) behind the operator's back | The install creates no role and sets no server setting; `configure_grants` grants only on Ripresa's own objects, to roles that exist, never to predefined `pg_` roles or the owner | Mitigated: `access.e2e.ts` validation cases |
| T17 | Repudiation: an operator denies cancelling or resuming a task | The audit records the authenticated `session_user` with every administrative action, plus who it says it acted for (`on_behalf_of`, self-reported) and a reason | Mitigated for actions through the API; the owner and superusers can still edit the table (accepted: ship the audit log off the database for tamper evidence) |
| T18 | Oversized or hostile values (deep JSON, huge batches, unbounded numbers) that break workers or the engine | The value profile bounds every input and checks it before anything is written | Mitigated by the engine core (`e2e/tests/engine/value-profile.e2e.ts`) |
| T19 | Expensive calls by a trusted role: `tick` with a 60 s budget in a loop, claims with 1,000 capabilities | Every call is bounded; roles are trusted for their job | Accepted |
| T20 | Payloads readable by anyone with database backups or the owner's credentials | The SDK encryption hook (E12, E13): codecs encrypt payloads, results and checkpoints end to end | Open: comes with the SDKs |
| T21 | The UI and CLI changing data without authentication (as Absurd's UI does) | Authentication (OIDC, static tokens) for remote use | Open: E19 |

## Recommendations for deployments

- Install as a dedicated role that isn't a superuser, and run `configure_grants` after every install, with `'{}'` after every upgrade.
- Give each component its own login role and map only the Ripresa roles it needs: a web app is a producer; a worker process a worker (and a producer if handlers enqueue); a dashboard an observer; an admin tool an administrator plus an observer.
- Keep bind parameters out of the server log (`log_parameter_max_length = 0`, `log_parameter_max_length_on_error = 0`).
- Set `idle_in_transaction_session_timeout`, and alert when `pg_notification_queue_usage()` passes 0.5.
- Connect listeners directly or through a session pooler; with a transaction pooler, run the SDK in poll-only mode.

## For the security review

- The static check reads function bodies with its own tokenizer, not PostgreSQL's parser: a construct it misreads could hide dynamic SQL. Its tests cover comments, nested comments, dollar quotes and escape strings.
- `configure_grants` revokes every grant on `ripresa_v1` it didn't make. That is the intended least privilege, but it surprises a DBA who granted something by hand; its result rows list each revocation.
- The audit trusts `on_behalf_of`, which callers state about themselves; only `actor` is authenticated.
- An external review costs money and waits for Duy (E20).
