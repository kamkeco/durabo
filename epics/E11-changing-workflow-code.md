# E11 · Changing workflow code safely

**Size:** L · **Wave:** 2 · **Depends on:** [E04](E04-constant-cost-claims.md), [E12](E12-python-sdk.md)

## Goal

Deploy new workflow code while old workflows are still running, without stranding them, silently replaying old history through new code, or paying for an upgrade tool.

## Why

- Absurd has no versioning: a renamed step silently runs again. DBOS strands old workflows unless the old code keeps running, and sells automatic upgrades as an enterprise entitlement ([Opus report](../research/opus-report.md), §b).
- pgtask routes tasks by handler version, but tasks of unrunnable versions slow every claim, and nothing detects nondeterminism. A step called three times with the default occurrence returns `[1, 1, 1]` without complaint ([pgtask report](../research/pgtask-report.md#absurds-other-findings-re-run)).
- Renaming a payment step must never quietly authorise charging again ([Astra report](../research/astra-report.md), §5 item 11).

## Scope

- **Handler versions** are recorded at enqueue. Workers claim only the versions they register, using the routing in [E04](E04-constant-cost-claims.md).
- **`ctx.patched("change-id")`** for changes made in place:
  - tasks already past that point keep the old path, and new ones take the new path;
  - the choice is recorded, so replays stay consistent;
  - a patch can be retired once no old task remains.
- **Step identity** as one sequence per run, taken in program order, with each operation's kind and name recorded and compared on replay, so there are no string suffixes to collide (Absurd's `x`, `x`, `x#2` returned `[1, 2, 2]`) and a reorder is caught, which a sequence per name would accept ([versioning.md](../docs/design/versioning.md), section 2.2). Explicit keys remain possible.
- **Nondeterminism detection:** the kind, name and sequence of every durable operation is recorded. A replay that diverges quarantines the task with a diff, instead of carrying on down a different path.
- **Offline replay:** `ripresa export` writes recorded histories from production, and each SDK's own replay (`python -m ripresa replay`) runs the new handler code against them, with no side effects, and reports which tasks would diverge. It runs in CI before a deploy.
- **Version inventory and draining:**
  - which versions have live tasks, how many, the oldest, and whether any live worker can run them;
  - a drain command that stops new enqueues for an old version and reports when it's empty.
- **Codec changes** are detectable, because the checkpoint encoding version is recorded.

## Done when

- [ ] Reordering, renaming or removing a step in a deployed handler is caught by nondeterminism detection in the Python SDK, and in TypeScript's with 1.1 ([E14](E14-conformance-suite.md)).
- [ ] A patched change sends old tasks down the old path and new ones down the new path, through replays.
- [ ] In a CI job, `python -m ripresa replay` flags a diverging change and passes a compatible one, against 10,000 histories recorded with `ripresa export`.
- [ ] With a million tasks of an old version and no worker for it, claims for the new version stay within the [E04](E04-constant-cost-claims.md) targets, and the inventory shows the stranded work.
