# Contributing to Durabo

Thank you for helping. Durabo is pre-alpha: the engine and the SDKs are being written now and every interface can still change, so please open an issue to discuss anything bigger than a small fix before you write the code.

By taking part you agree to follow the [code of conduct](CODE_OF_CONDUCT.md). Report security problems privately, as [SECURITY.md](SECURITY.md) describes, never in a public issue.

## What matters most

Correctness comes first. Every change follows the [design rules](README.md#design-rules): the state machine lives in SQL, whatever the engine accepts every worker can process, one bad row never blocks another, cost follows the work, the database clock is the only clock, no failure is silent, and nothing correctness depends on is ever paid for ([GOVERNANCE.md](GOVERNANCE.md)).

## Setting up

You need Git, Docker, [Node.js](https://nodejs.org) 24 (the scripts switch to it through [nvm](https://github.com/nvm-sh/nvm) when it's installed), [uv](https://docs.astral.sh/uv/) for the Python SDK, and [ShellCheck](https://www.shellcheck.net) for the scripts.

```sh
scripts/install-hooks.sh   # once: checks your commit messages locally
scripts/check.sh           # lint and test everything, the same way CI does
```

`scripts/e2e.sh` starts a disposable PostgreSQL 17 container, `durabo-dev-pg` on 127.0.0.1:55440, the first time it runs. To use your own server instead, point `DURABO_TEST_ADMIN_URL` at a role that may create databases, for example `DURABO_TEST_ADMIN_URL=postgres://user:password@localhost:5432/postgres scripts/e2e.sh`.

## Testing: end to end only

Durabo has **no unit tests**, on purpose. Every test is an end-to-end scenario on the [e2e framework](https://e2e.tester.army) (npm package `e2e`), in `e2e/tests/<area>/<name>.e2e.ts`.

- Test the way users use Durabo: through the `durabo_v1` SQL functions or an SDK, with real worker processes against a real PostgreSQL. Reading internal tables to check the outcome is fine.
- Every behaviour that matters gets a scenario before it's called done, ideally with a fault injected: a killed or paused worker, a lost connection, a forced race.
- A bug fix comes with a scenario that fails without the fix.
- Don't add pytest, vitest, pgTAP or any other test runner, and don't write tests of internal functions. Type checkers and linters aren't tests, and they're welcome.

Run the suite with `scripts/e2e.sh` (everything), `scripts/e2e.sh tests/engine` (one directory) or `scripts/e2e.sh --grep "<title>"` (by title). CI runs it against every PostgreSQL major version that's still supported upstream.

## Commits

### Sign off every commit (DCO, no CLA)

Durabo doesn't ask you to sign a contributor licence agreement, and nobody gets the right to relicense your work: you keep your copyright and license your contribution under [Apache-2.0](LICENSE). Instead, every commit carries a sign-off certifying the [Developer Certificate of Origin](https://developercertificate.org):

```text
Signed-off-by: Your Name <you@example.com>
```

`git commit -s` adds it for you. Use a name you're known by (no anonymous contributions) and the email address of the commit's author. CI rejects pull requests with a commit that isn't signed off. To fix one, amend the commit with `git commit --amend -s --no-edit`, or sign off every commit on your branch with `git rebase --signoff main`, then force-push your branch.

The sign-off means you certify this:

```text
Developer Certificate of Origin
Version 1.1

Copyright (C) 2004, 2006 The Linux Foundation and its contributors.

Everyone is permitted to copy and distribute verbatim copies of this
license document, but changing it is not allowed.


Developer's Certificate of Origin 1.1

By making a contribution to this project, I certify that:

(a) The contribution was created in whole or in part by me and I
    have the right to submit it under the open source license
    indicated in the file; or

(b) The contribution is based upon previous work that, to the best
    of my knowledge, is covered under an appropriate open source
    license and I have the right under that license to submit that
    work with modifications, whether created in whole or in part
    by me, under the same open source license (unless I am
    permitted to submit under a different license), as indicated
    in the file; or

(c) The contribution was provided directly to me by some other
    person who certified (a), (b) or (c) and I have not modified
    it.

(d) I understand and agree that this project and the contribution
    are public and that a record of the contribution (including all
    personal information I submit with it, including my sign-off) is
    maintained indefinitely and may be redistributed consistent with
    this project or the open source license(s) involved.
```

### Conventional Commits

Commit messages follow [Conventional Commits 1.0](https://www.conventionalcommits.org/en/v1.0.0/):

```text
fix(engine): fence renewals from a worker whose lease has expired

Explain what changed and why, wrapped at about 72 characters.

Signed-off-by: Your Name <you@example.com>
```

- Types: `feat`, `fix`, `docs`, `test`, `refactor`, `perf`, `build`, `ci`, `chore`, `style`, `revert`, and `spec` for specification and TLA+ work.
- The scope is optional and names the area: `engine`, `sdk-python`, `sdk-typescript`, `e2e`, `cli`, `docs`, `ci`. A change to several areas lists them separated by commas, as in `fix(claims,tick): …`.
- A breaking change gets a `!` after the type or scope and a `BREAKING CHANGE:` footer. Before 1.0.0 that's allowed in any release; after 1.0.0, only in a new major version ([versioning policy](docs/versioning.md)).

`scripts/install-hooks.sh` installs a `commit-msg` hook that checks the format and the sign-off before each commit.

## AI-assisted contributions

You may use AI tools (code assistants, chat models, agents) to help with a contribution, on these terms:

- **Disclose it.** Say in the pull request which tools you used and for what, for example "Claude drafted the retry loop; I rewrote it and wrote the tests myself". A trailer such as `Assisted-by: <tool>` in the commit message is welcome too. Undisclosed AI use, once noticed, is a reason to close a pull request.
- **You're accountable for every line.** Read, understand and test everything you submit, and be ready to explain any line in review. Your sign-off covers the generated parts too: you certify that you have the right to submit them under Apache-2.0, so don't submit output you can't vouch for.
- **No unreviewed bulk changes.** No mass reformatting, sweeping refactors, or batches of generated pull requests, issues or security reports. Keep each pull request small and about one thing. Maintainers close bulk or unreviewed submissions without a detailed review.
- **Talk to us yourself.** Answer review comments in your own words. Pasting a model's answer without checking it wastes everyone's time.

The same rules apply to maintainers.

## Pull requests

- Keep a pull request focused on one change, and explain what it changes and why.
- Include the e2e scenarios that cover it, and make sure `scripts/check.sh` passes.
- If it changes anything the [versioning policy](docs/versioning.md) covers, describe the change under "Unreleased" in [CHANGELOG.md](CHANGELOG.md).
- If it changes how the engine and the SDKs work together (task states, fencing, the value profile or a `durabo_v1` function), update `docs/design/core-contract.md` in the same pull request.
- CI must pass lint, the sign-off check and the e2e suite on every supported PostgreSQL version. The sole maintainer reviews contributions and can merge their own changes under the [review rules](GOVERNANCE.md#how-decisions-are-made).

## Reporting bugs

Open an issue with the Durabo version or commit, the PostgreSQL version, what you did, what you expected and what happened instead. A failing e2e scenario is the best bug report there is.
