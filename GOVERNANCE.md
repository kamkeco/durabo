# Governance

Durabo is an open-source durable-execution library on plain PostgreSQL, licensed under [Apache-2.0](LICENSE). This document says what the project promises, who decides, and how people become maintainers.

## What will never be paid for

Durabo exists so that running durable workflows correctly never depends on a paid tier. Everything below is, and will stay, free and open source under Apache-2.0, in this repository, with no licence keys, usage limits, feature flags or separate "enterprise" builds:

- **Recovery**, including recovery from other workers: any worker can pick up a dead worker's workflows, with no coordinator.
- **Leases and fencing**: a worker that has lost its lease can't change anything.
- **Retries, timeouts and cancellation.**
- **Flow control.**
- **Versioning and upgrade safety**, including online upgrades and workers on different versions running side by side.
- **Migrations and retention.**
- **OpenTelemetry, metrics, the CLI and the UI.**
- **Sharding primitives.**

The test for anything new is the same: if it's needed to recover correctly, to keep data correct, or to upgrade safely, it belongs in the open-source project, under the same licence and on the same terms.

This list can only grow. No decision made under this document can remove an item, narrow it, or move any part of it behind a paid offering.

## Money

If Durabo ever makes money, it comes from things around the software: hosting it as a managed service, support, and service-level agreements. Never from the ability to recover correctly.

Any paid offering follows three rules:

- It runs the same open-source releases as everyone else. There is no paid fork of the engine, the SDKs or the tools.
- A fix for anything on the list above ships in the open-source project no later than in the paid offering.
- Money buys no say in decisions: sponsors and customers get no vote and no veto under this document.

## Licence and contributions

Contributors keep the copyright to their work and license it under Apache-2.0, as section 5 of the licence says. Every commit carries a [Developer Certificate of Origin](https://developercertificate.org) sign-off, and there is no contributor licence agreement: nobody, including the project lead, holds a right to relicense contributions. [CONTRIBUTING.md](CONTRIBUTING.md) has the details.

## Roles

- **Contributors** are everyone who takes part: code, documentation, reviews, bug reports, answers to other users.
- **Maintainers** review and merge changes, triage issues, respond to security reports and cut releases. They are listed below and are the only people with merge rights.
- **The project lead** started the project, settles disagreements the maintainers can't settle themselves, and approves changes to this document. The role exists while the project is young. Once there are at least three maintainers, the project lead will propose how to replace it with decisions by the maintainers as a group.

## How decisions are made

- **Day to day, by lazy consensus.** Every change is a pull request. It merges when CI passes, a maintainer other than its author approves it, and no maintainer has an unresolved objection. Until there are two maintainers, the only maintainer merges their own changes once CI passes; that gap is the main reason the project is looking for a second maintainer.
- **Significant changes start with a written proposal**, an architecture decision record in `adr/`, open for comment for at least seven days before anything is decided. A change is significant if it touches anything the [versioning policy](docs/versioning.md) covers (the `durabo_v1` SQL API, the SDK APIs, the CLI, metric and span names, configuration), the contract between the engine and the SDKs, the failure model and its guarantees, the supported PostgreSQL versions, or a new dependency every user would have to install.
- **Disagreements are settled by discussion.** If discussion doesn't settle one, the project lead decides and writes the reasons down in the issue, pull request or decision record.
- **Security fixes** may be prepared in private and merged with one maintainer's approval, as [SECURITY.md](SECURITY.md) describes.

No decision can weaken the list of what will never be paid for, add a contributor licence agreement, or take a relicensing right.

## Maintainers

The project aims for **at least two maintainers with merge rights**, so that no single person can stall reviews, releases or security fixes, or take the project somewhere alone.

**Becoming a maintainer.** A maintainer can nominate a contributor who has made sustained, high-quality contributions over several months (code, reviews, documentation or triage) and who has shown good judgement about correctness and about the promises in this document. The maintainer asks the contributor privately first, then opens a pull request adding them to the list below. The nomination is accepted when, after seven days, a majority of the maintainers approve it and none objects. While there are fewer than three maintainers, the project lead decides.

Maintainers use two-factor authentication on every account with access to the project, and follow this document and the [code of conduct](CODE_OF_CONDUCT.md). Once there are three or more maintainers, no single company or organisation should employ a majority of them.

**Stepping down.** Maintainers can step down at any time and become emeritus maintainers. A maintainer who has been inactive for twelve months is asked whether they want to continue, and becomes emeritus if they don't answer; they can come back by asking. The other maintainers can remove a maintainer for serious or repeated violations of the code of conduct or of the promises in this document, by a two-thirds majority, or by the project lead's decision while there are fewer than three maintainers.

### Current maintainers

| Name | Contact | Role |
|---|---|---|
| Duy Nguyen (`@duykamke`) | `duykamke@gmail.com` | Project lead, maintainer |

## Changing this document

Changes to this document are pull requests that stay open for at least fourteen days and need the approval of the project lead and of a majority of the maintainers. The list of what will never be paid for can only grow.

## Bootstrap notes

- **Initial release:** Durabo enters 1.0 with the project lead as its initial maintainer under the bootstrap rule in [How decisions are made](#how-decisions-are-made); adding a second maintainer with merge rights is an active priority and does not block the release candidate.
- **Neutral foundation:** Whether and when to transfer Durabo to a neutral open-source foundation will be decided later under [Changing this document](#changing-this-document) once the maintainer group has grown.
