# ADR-0006: gRPC Worker Protocol, Lease Reaper, and Worker Liveness Boundaries

- **Status:** Accepted
- **Date:** 2026-11-27
- **Deciders:** Hasse Architecture Team

## Context

Phase 3 connects isolated `:worker` processes to the authoritative `:server` control plane over gRPC so workflow runs execute end-to-end across distributed nodes while preserving:
1. Authoritative database fencing (`fencing_token`, PostgreSQL `statement_timestamp()`, global lock ordering).
2. Prompt detection and recovery from dead, partitioned, or hung workers without split-brain side effects on PostgreSQL.
3. Strict dependency isolation of `:worker` (`zero` JDBC/PostgreSQL/Flyway/Redis dependencies).

## Decision

### 1. Control-Plane gRPC Contract (`WorkerCoordinatorService`)
- `:proto` defines five unary RPCs under `com.hasse.proto.v1`:
  - `Ping` — Connectivity and identity check returning server ID and epoch timestamp.
  - `ClaimTasks` — Atomically claims up to `max_tasks` `READY` tasks matching non-empty `supported_task_types` and returns `granted_lease_ms`.
  - `HeartbeatTask` — Validates `(task_id, worker_id, fencing_token)` against PostgreSQL `RUNNING` state and `statement_timestamp()`, returning `APPLIED` (with updated `granted_lease_ms`), `ALREADY_APPLIED` (`AlreadyFinalized` if already completed/failed under the same token), or `REJECTED` (`TASK_CANCELLED`, `STALE_FENCING_TOKEN`, `LEASE_EXPIRED`, `ATTEMPT_TIMED_OUT`, etc.).
  - `CompleteTask` & `FailTask` — Delegate directly to `TaskExecutionService` under the global lock order and `task_attempts` idempotency rules.
  - Task output payloads exceeding `hasse.limits.max-task-output-bytes` (64 KiB) return `Status.RESOURCE_EXHAUSTED`. Invalid UUIDs, malformed JSON payloads, blank `worker_id`, or empty `supported_task_types` return `Status.INVALID_ARGUMENT`.
- Every outbound client RPC uses `.withDeadlineAfter(rpcDeadlineMs, MILLISECONDS)` (default `2000ms`), shorter than `heartbeatIntervalMs` (`3000ms`) and `leaseDurationMs` (`10000ms`), leaving room for subsequent heartbeat attempts before lease expiry.

### 2. Server-Side Lease Reaper & Retry Scheduler
- `LeaseReaperService` scans `task_instances WHERE state = 'RUNNING' AND (lease_expires_at <= statement_timestamp() OR attempt_deadline_at <= statement_timestamp())` (backed by partial index `idx_task_instances_running_lease`) and processes each candidate in its own short deadlock-retried transaction acquiring locks in strict ascending UUID order (`{taskId} ∪ descendants` -> `task_attempts`/`dead_letter_records` -> `workflow_runs` last).
- **Lease Expiry vs. Timeout Semantics:**
  - `LEASE_EXPIRED` (heartbeat missed before `attempt_deadline_at`):
    - If `attempt_count < max_attempts`: marks attempt `LEASE_EXPIRED` and transitions the task **directly `RUNNING -> READY`**, incrementing `fencing_token` so another worker can reclaim immediately without artificial backoff delay.
    - If `attempt_count >= max_attempts`: marks attempt `LEASE_EXPIRED`, transitions task to `DEAD`, inserts a `dead_letter_records` row (`MAX_ATTEMPTS_EXCEEDED`), cancels `BLOCKED` descendants (`UPSTREAM_FAILED`), and atomically updates `workflow_runs`.
  - `TIMED_OUT` (`attempt_deadline_at <= statement_timestamp()`):
    - Marks attempt `TIMED_OUT`; if `attempt_count < max_attempts`, moves `RUNNING -> RETRY_WAIT` using `BackoffCalculator`; otherwise dead-letters (`DEAD` + DLQ).
- **Lost `ClaimTasks` Response Recovery:**
  - If `:server` commits a `ClaimTasks` batch (`READY -> RUNNING`, `attempt_count += 1`) and crashes/drops the network connection before `:worker` receives the RPC response, the tasks stay `RUNNING` with no active worker aware of them until `lease_expires_at` elapses. `LeaseReaperService` recovers them back to `READY` (`LEASE_EXPIRED`), **consuming one attempt** from `max_attempts`.

### 3. Isolated Worker Execution Runtime
- **Dedicated Thread Isolation:** Execution threads (`taskExecutor`) run only handler code and completion/failure reporting, while separate daemon scheduler pools run polling (`pollScheduler`), heartbeats, and local lease watchdog checks (`controlScheduler`), preventing task workloads from starving heartbeats or polls.
- **Conservative Monotonic Local Lease Deadline:** Workers track `localLeaseDeadlineNanos` using monotonic `NanoClock.nanoTime()` (`System.nanoTime()`), computed conservatively from when the last successful `ClaimTasks` or `HeartbeatTask` RPC was **sent**:
  `sendStartNanos + millisToNanos(max(0, grantedLeaseMs - leaseSafetyMarginMs))`.
  If a partition makes the server unreachable past this local deadline, the watchdog aborts and interrupts the task immediately without waiting for a server rejection.
- **Physical Exit Slot Permitting:** `Semaphore(maxConcurrentTasks)` permits are acquired before `ClaimTasks` (never claiming more tasks than available slots) and released strictly inside the execution wrapper's `finally` block when task code physically exits—never prematurely when `Future.cancel(true)` returns.
- **Heartbeat Continuity During Result Reporting:** Active tasks remain registered in `ActiveTaskTracker` while `CompleteTask` or `FailTask` retries transient transport errors (`UNAVAILABLE`, `DEADLINE_EXCEEDED`, `ABORTED`), keeping heartbeats and local lease expiration active until final confirmation or abort.
- **Unique Per-Process Identity & Jittered Polling:** Each worker generates `{prefix}-{hostname}-{randomHex}` once at startup (`WorkerIdentity`), safe across scaled containers (`--scale worker=N`), and sleeps jittered intervals in `[pollMinIntervalMs, pollMaxIntervalMs]` when idle.

### 4. Security Limitation & Local Port Exposure
- Phase 3 uses plaintext, unauthenticated gRPC between `:worker` and `:server`.
- **Known Limitation:** Any caller with network reachability to gRPC port `9090` can claim/mutate tasks using an arbitrary `worker_id`. To limit local host exposure during Phase 3, `compose.yaml` binds port `9090` exclusively to loopback (`127.0.0.1:${GRPC_PORT:-9090}:9090`). Production deployments MUST place the gRPC channel on a private network with mTLS or signed worker credentials before exposing beyond localhost.

## Consequences

- Multi-server and multi-worker topologies survive arbitrary worker crashes (`SIGKILL`), transient network partitions, lost responses, and hung handlers without violating fencing invariants or single terminal transitions.
- Adding authentication/mTLS to gRPC remains an isolated additive change in `WorkerCoordinatorGrpcService` / `WorkerGrpcClient` and `compose.yaml`.
