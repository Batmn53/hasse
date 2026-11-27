# ADR-0004: Replay Lineage (Option R2), Hard Cancellation, Task Routing, and Payload Limits

- **Status:** Accepted
- **Date:** 2026-11-27

## Context
Four core design decisions were resolved prior to Phase 1 implementation: dead-letter replay semantics, run cancellation semantics, worker task-type routing, and configurable payload/graph bounds.

## Decision
1. **Immutable Terminal Runs & Linked Recovery Runs (Option R2):** Terminal `workflow_runs` (`SUCCEEDED`, `FAILED`, `CANCELLED`) never reopen in place, preserving the "terminal state reached exactly once" invariant. Dead-letter replay spawns a new recovery run (`replayed_from_run_id UNIQUE`, `root_run_id` preserved across chained replays `R1 -> R2 -> R3`) pinned to the exact same `workflow_definition_id`. Each `task_instances.idempotency_key` remains `{root_run_id}:{task_key}` so external side effects stay deduplicated across recovery runs. Checkpoints carry over by default (`carryOverCheckpoints = true`, configurable).
2. **Hard Cooperative Cancellation:** Cancelling a running workflow atomically transitions all non-terminal tasks (`BLOCKED`, `READY`, `RETRY_WAIT`, `RUNNING`) to `CANCELLED` (`USER_CANCELLED`), increments `fencing_token`, discards `PENDING` DLQ records on that run, and sets the run `CANCELLED`. Cancelling an already-terminal run returns it unchanged. Fencing blocks database writes immediately; running worker code and external side effects may continue briefly until the worker observes `TASK_CANCELLED` on heartbeat/RPC and interrupts its task thread.
3. **Task-Type Routing:** Worker claim requests must pass a non-empty `supported_task_types` list; empty lists are rejected. Phase 2 selects the `READY` partial index column order using `EXPLAIN (ANALYZE, BUFFERS)`, and Phase 5 exposes a metric for `READY` tasks unsupported by live workers.
4. **Configurable Bounds:** Default limits `minTasks = 1`, `maxTasks = 500`, `maxEdges = 2500`, `maxWorkflowDefinitionBytes = 262144` (256 KiB total submission), `maxRunInputBytes = 262144` (256 KiB), `maxTaskOutputBytes = 65536` (64 KiB), and `maxCheckpointBytes = 65536` (64 KiB) are configurable under `hasse.*` and reject oversized payloads cleanly with explicit errors.

## Consequences
- **Positive:** Clear audit trail per execution attempt/recovery generation, preserved external idempotency across retries and replays, deterministic cancellation precedence, and bounded memory/DB payload sizes.
- **Negative:** `task_instances.idempotency_key` cannot carry a global `UNIQUE` constraint because recovery runs reuse `{root_run_id}:{task_key}`; uniqueness per run is enforced via `UNIQUE (workflow_run_id, task_key)`.
