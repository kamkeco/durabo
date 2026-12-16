# E11 · Changing workflow code safely

**Size:** L · **Wave:** 2 · **Depends on:** [E04](E04-constant-cost-claims.md), [E12](E12-python-sdk.md)

## Goal

Deploy new workflow code while old workflows are still running, without stranding them, silently replaying old history through new code, or paying for an upgrade tool.

## Why

- Renaming a payment step must never quietly authorise charging again. Repeated names and literal names such as `x#2` must have distinct identities even after replay.
- Old workflows need an explicit path to completion when a new version deploys. Operators need to see which versions still have tasks and whether any worker can run them.

## Scope

- **Handler versions** are recorded at enqueue. Workers claim only the versions they register, using the routing in [E04](E04-constant-cost-claims.md).
- **`ctx.patched("change-id")`** for changes made in place:
  - tasks already past that point keep the old path, and new ones take the new path;
  - the choice is recorded, so replays stay consistent;
  - a patch can be retired once no old task remains.
- **Step identity** as one sequence per run, taken in program order, with each operation's kind and name recorded and compared on replay, so the calls `x`, `x`, `x#2` have three distinct identities and a reorder is caught ([step identity](../.ael/versioning.k)). Explicit keys remain possible.
- **Nondeterminism detection:** the kind, name and sequence of every durable operation is recorded. A replay that diverges quarantines the task with a diff, instead of carrying on down a different path.
- **Offline replay:** `durabo export` writes recorded histories from production, and each SDK's own replay (`python -m durabo replay`) runs the new handler code against them, with no side effects, and reports which tasks would diverge. It runs in CI before a deploy.
- **Version inventory and draining:**
  - which versions have live tasks, how many, the oldest, and whether any live worker can run them;
  - a drain command that stops new enqueues for an old version and reports when it's empty.
- **Codec changes** are detectable, because the checkpoint encoding version is recorded.

## Done when

- [x] Reordering, renaming or removing a step in a deployed handler is caught by nondeterminism detection in the Python SDK, and in TypeScript's with 1.1 ([E14](E14-conformance-suite.md)).
- [x] A patched change sends old tasks down the old path and new ones down the new path, through replays.
- [x] In a CI job, `python -m durabo replay` flags a diverging change and passes a compatible one, against 10,000 histories recorded with `durabo export`.
- [ ] With a million tasks of an old version and no worker for it, claims for the new version stay within the [E04](E04-constant-cost-claims.md) targets, and the inventory shows the stranded work.
