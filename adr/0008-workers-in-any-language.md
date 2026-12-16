# ADR 0008 · Workers in any language

**Status:** accepted at the E02 review (2026-10-28), with its corrections · **Date:** 2026-10-28 · **Epic:** E02

## Context

A state machine embedded in a language runtime ties workers in other languages to that runtime. Implementing the state machine independently in each SDK risks disagreements about when a lease expires, which writes are fenced and how to recover a task. Each new SDK needs a way to run a complete worker with the same guarantees.

## Decision

The SQL protocol `durabo_v1` is the only interface between the engine and workers. Every transition, fence, retry decision and timer lives in it (ADR 0002), so an SDK needs nothing but a PostgreSQL driver. The protocol is versioned: `protocol_range()` says which versions a schema speaks; an SDK's first call on every connection, the stateless `hello(p_protocol, p_client)`, raises `RP002` when the schema doesn't speak the SDK's protocol (OI-17), though nothing can force a client that skips it to negotiate; and an incompatible change is a new schema (`durabo_v2`) installed beside the old one. The value profile (contract §4) guarantees that every value the engine accepts can be decoded by every conforming SDK, and the conformance suite (E14) defines what conforming means.

## Consequences

- A complete worker can be written in any language with a PostgreSQL driver; SDKs stay thin.
- SDKs still own the parts that run user code: replaying checkpoints, detecting nondeterminism, renewing leases on their own connection, and aborting a handler at its local deadline. E14 tests each of these, since a mistake there loses at-least-once or fencing in practice even though the engine is right.
- Values cross the boundary as JSON within the value profile: no binary data, and no number, integer or fraction, beyond ±(2⁵³−1), so that every SDK's decode and encode lands back inside the profile. SDKs encode anything else.
- Changing the protocol is expensive by design.
