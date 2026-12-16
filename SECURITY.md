# Security policy

## Reporting a vulnerability

Please report security problems privately. Don't open a public issue, pull request or discussion about them.

- **Email:** `duykamke@gmail.com`
- If the repository's Security tab offers **Report a vulnerability**, you can also send a private report there.

Please include:

- the Durabo version or commit, the PostgreSQL version, and how PostgreSQL is hosted;
- what an attacker can do, and what they need first (a database role, the ability to enqueue tasks, a worker's credentials);
- steps or a proof of concept that reproduces it, ideally as an e2e scenario.

If you're not sure whether something is a security problem, report it privately anyway.

## What happens next

Durabo's [sole maintainer](GOVERNANCE.md#current-maintainers), Duy Nguyen, handles reports. The response times below are targets.

- Duy aims to acknowledge your report within three working days and give you a first assessment within ten.
- He agrees a disclosure date with you. The default is when a fix is released, at most 90 days after your report.
- He prepares the fix in private, publishes a security advisory with a CVE when one applies, and credits you unless you prefer to remain anonymous.

## What counts

Anything that breaks a guarantee for someone who doesn't control the database, for example:

- a worker that has lost its lease changing a task's state or results anyway (a fencing bypass);
- task payloads, names or settings that execute SQL, or reach data they shouldn't (injection, or privilege escalation through `durabo_v1` functions);
- a value the engine accepts that stops workers from processing other tasks (one bad row blocking a queue);
- secrets or payloads leaking into logs, metrics or traces where the documentation says they don't go.

Bugs that need superuser access, or that only affect a database the reporter already fully controls, are ordinary bugs: please open an issue.

## Supported versions

Durabo hasn't been released yet. Until 1.0.0, fixes go only into the latest code on the main branch. From 1.0.0 on, the [versioning policy](docs/versioning.md#which-versions-get-fixes) says which versions get security fixes.
