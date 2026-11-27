# ADR-0003: State Machine Invariants, Fencing Tokens, and Global Lock Ordering

- **Status:** Accepted
- **Date:** 2026-11-27

## Context
Under `READ COMMITTED` isolation across multiple active-active server instances, concurrent parent completions, lease expirations by the reaper, heartbeats, checkpoints, and run cancellations can race and risk deadlocks (`40P01`), lost wakeups, premature scheduling, or stale zombie writes.

## Decision
1. Enforce task and workflow run state invariants directly in PostgreSQL via `CHECK` constraints (lease fields null iff not `RUNNING`, `next_retry_at` non-null iff `RETRY_WAIT`, `pending_deps = 0` for `READY`/`RUNNING`/`RETRY_WAIT`/`SUCCEEDED`, `pending_deps > 0` for `BLOCKED`, run task count partition-of-unity `non_terminal + succeeded + dead + cancelled = total`).
2. Assign monotonically increasing `fencing_token` values on task claims and validate `state = 'RUNNING'`, `fencing_token`, `lease_expires_at > statement_timestamp()`, and `attempt_deadline_at > statement_timestamp()` atomically on worker mutations.
3. Enforce a strict global lock hierarchy across all transactions: pre-read static dependency IDs without locks, lock all affected `task_instances` together in ascending `id` order (`ORDER BY id ASC FOR UPDATE`), mutate auxiliary tables (`task_instance_dependencies`, `task_attempts`, `task_checkpoints`, `dead_letter_records`), and update `workflow_runs` strictly last in a single atomic statement.
4. Truncate `next_retry_at` to milliseconds (`date_trunc('milliseconds', ...)`) and write Redis ZSET timers only in `TransactionSynchronization.afterCommit()`.

## Consequences
- **Positive:** Eliminates circular lock waits between completion, failure cascades, and cancellations; blocks stale worker writes at the database layer; ensures PostgreSQL remains consistent even if Redis loses data or crashes mid-transition.
- **Negative:** Requires careful multi-step pre-query + sorted lock acquisition in Java/SQL and periodic background DB reconciliation to recover Redis state after failures.
