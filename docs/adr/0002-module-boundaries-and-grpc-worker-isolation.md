# ADR-0002: Multi-Module Boundaries and Worker gRPC Isolation

- **Status:** Accepted
- **Date:** 2026-11-27

## Context
Hasse separates the control plane (`:server`) from distributed task execution (`:worker`) across a shared Protocol Buffers / gRPC contract (`:proto`), with `:loadgen` isolated for benchmarking. Allowing workers direct access to PostgreSQL or Redis would bypass fencing, lease enforcement, and state-machine invariants.

## Decision
Structure Hasse as a 4-module Gradle project (`:proto`, `:server`, `:worker`, `:loadgen`). Workers communicate with the server exclusively over gRPC defined in `:proto`. The `:worker` module must have zero compile or runtime dependencies on PostgreSQL, JDBC, Flyway, or Redis, enforced automatically by the `:worker:verifyWorkerIsolation` Gradle check task.

## Consequences
- **Positive:** Enforces the architectural boundary at build time, keeps workers stateless with respect to persistence, and allows `:server` to operate active-active without leader election while remaining the sole gatekeeper of PostgreSQL state transitions.
- **Negative:** All worker operations (claim, heartbeat, checkpoint, complete, fail) require explicit gRPC message contracts and serialization via `:proto`.
