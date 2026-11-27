# AGENTS.md — Hasse Engineering Conventions & Rules

This document defines the authoritative engineering conventions, architectural constraints, and agent workflows for **Hasse** (`com.hasse.*`), a production-oriented distributed DAG workflow orchestration engine.

> **Project Name:** The project name is **Hasse** (module root `hasse`, Java root package `com.hasse`). Never use `chronos`.

---

## 1. Non-Negotiable Workflow Rules

1. **Strict Phase Separation:** Work in strictly separated phases (Phases 1–7, then Stretch Goals only after Phase 7). Never start a later phase without explicit user approval.
2. **Pre-Phase Gate:** Before modifying files for any phase:
   - Inspect the current repository state.
   - Explain what the phase will accomplish, present the implementation plan and architectural decisions, and identify risks and open questions.
   - Wait for explicit user approval.
3. **Post-Phase Gate:** After implementing a phase:
   - Run all relevant unit and real-infrastructure Testcontainers tests.
   - Show actual command output and test results verbatim.
   - Explain implementation decisions, trade-offs, incomplete work, and known limitations.
   - Stop and wait for explicit approval before moving on.
4. **Truthfulness & Measurement Integrity:** Never fabricate test results, benchmarks, coverage percentages, or performance numbers. Any unmeasured metric must be marked `TBD`.
5. **Test Integrity:** Never delete, weaken, skip, or relax tests merely to obtain a passing build.
6. **Command Compatibility:** Provide **Windows CMD-compatible commands** (`docker compose ...`, `docker run ... ./gradlew ...`) in user-facing instructions unless explicitly requested otherwise. A host JDK 21 installation is not required when running Gradle builds/tests inside the pinned `eclipse-temurin:21.0.13.1_2-jdk-noble` container:
   ```cmd
   docker run --rm -v "%CD%:/workspace" -v hasse_gradle_cache:/root/.gradle -v /var/run/docker.sock:/var/run/docker.sock --add-host=host.docker.internal:host-gateway -e TESTCONTAINERS_HOST_OVERRIDE=host.docker.internal -w /workspace eclipse-temurin:21.0.13.1_2-jdk-noble ./gradlew check --no-daemon --console=plain -Porg.gradle.java.installations.auto-download=false
   ```
7. **Architecture Decision Records (ADRs):** Document significant architectural decisions under `docs/adr/`.

---

## 2. Module Boundaries & Technology Stack

- **Java 21** toolchain (`JvmVendorSpec.ADOPTIUM`), **Gradle 9.9.2** multi-project build with centralized `gradle/libs.versions.toml` and Gradle dependency locking (`gradle.lockfile`).
- **Spring Boot 4.2.0** (uses Jackson 3 under `tools.jackson.*` while Jackson annotations remain under `com.fasterxml.jackson.annotation.*`).
- **Modules:**
  - `:proto` — Protocol Buffers & gRPC contract definitions (`com.hasse.proto.v1`). Zero Spring or database dependencies.
  - `:server` — Authoritative control plane (REST API, Flyway, `JdbcClient` + explicit SQL, DAG validation, state machine, leases/reaper, Redis ZSET timer acceleration, gRPC server).
  - `:worker` — Isolated execution plane. Communicates **exclusively** with `:server` via gRPC. `:worker` must **never** depend on PostgreSQL, JDBC, Flyway, or Redis (enforced by `:worker:verifyWorkerIsolation` in `worker/build.gradle`).
  - `:loadgen` — Workload generator and reproducible benchmark driver (Phase 6).

---

## 3. Persistence & PostgreSQL Concurrency Rules

1. **No JPA/Hibernate:** Use Spring `JdbcClient` and explicit SQL exclusively for orchestration engine persistence.
2. **PostgreSQL Is the Source of Truth:** Redis is used exclusively for delayed-task timer acceleration (`ZSET`). The engine must remain completely correct if Redis crashes, loses data, or is unavailable.
3. **Database Time Authority:** All lease expiration checks, attempt deadlines, retry readiness (`next_retry_at <= statement_timestamp()`), and timestamps in SQL predicates MUST use PostgreSQL `statement_timestamp()`. Never pass JVM `Instant.now()` into SQL comparison predicates.
4. **Non-Aborting Unique Conflict Handling:** Never catch SQL state `23505` (`DuplicateKeyException`) inside an active `@Transactional` block as control flow (doing so puts the PostgreSQL transaction into `25P02` aborted state). Use `INSERT ... ON CONFLICT DO NOTHING RETURNING ...` followed by a `SELECT`.
5. **Global Lock Ordering (Deadlock Prevention):** Every multi-row transaction MUST acquire locks in this strict order:
   1. `task_instances` locked together in deterministic ascending UUID order (`SELECT id FROM task_instances WHERE id = ANY(:ids) ORDER BY id ASC FOR UPDATE`). Pre-read static parent/child/descendant IDs without locks first, then lock the union of all affected `task_instances` rows in one sorted pass before issuing any `UPDATE`.
   2. Child/auxiliary tables: `task_instance_dependencies`, `task_attempts`, `task_checkpoints`, `dead_letter_records`.
   3. `workflow_runs` updated **strictly LAST** right before `COMMIT` (in ascending `id` order if multiple runs are updated).
   - Update `workflow_runs` counters and terminal `state`/`completed_at` in a **single atomic `UPDATE` statement** so `CHECK` constraints (`non_terminal_task_count > 0` for `RUNNING`, partition-of-unity counts) hold at statement boundary.
6. **Redis Timer Discipline:** Persist `next_retry_at` truncated to milliseconds (`date_trunc('milliseconds', ...)`) in PostgreSQL first, and write to Redis strictly inside `TransactionSynchronization.afterCommit()`. Never perform Redis network I/O while holding PostgreSQL row locks.

---

## 4. Binding Architectural Decisions & Approved Conditions

1. **At-Least-Once Execution Semantics:** Never claim exactly-once execution. External side-effect deduplication relies on cooperative targets honoring Hasse's deterministic task idempotency key.
2. **Dead-Letter Replay (Option R2 — Immutable Terminal Runs & Linked Recovery Runs):**
   - A `workflow_run` transitions from `RUNNING` to its terminal state (`SUCCEEDED`, `FAILED`, `CANCELLED`) **at most once** and is immutable once terminal.
   - Replaying a failed run creates a new linked recovery `workflow_run` (`replayed_from_run_id` `UNIQUE` to prevent duplicate concurrent recovery runs, `root_run_id = source.root_run_id`, pinned to the **exact same `workflow_definition_id` version**).
   - **Idempotency Key Continuity:** A task's `idempotency_key` MUST remain identical across recovery runs (`{root_run_id}:{task_key}`) so external side effects are not repeated (`replay_epoch` tracks recovery generation for observability/workers).
   - **Checkpoint Carryover:** Checkpoints carry over into the recovery run by default (`carryOverCheckpoints = true`, configurable per replay request).
   - Recovery runs that fail can themselves be replayed (`R1 -> R2 -> R3`, retaining the original `root_run_id`).
3. **Hard Cooperative Cancellation:**
   - Cancelling a `RUNNING` workflow run atomically transitions all `BLOCKED`, `READY`, `RETRY_WAIT`, and `RUNNING` tasks to `CANCELLED` (`cancel_reason = 'USER_CANCELLED'`), increments `fencing_token`, clears leases/timers, marks `PENDING` DLQ records on that run `DISCARDED`, and sets `workflow_runs.state = 'CANCELLED'`.
   - Cancelling an already-terminal run (`SUCCEEDED`, `FAILED`, `CANCELLED`) is an idempotent no-op returning its unchanged terminal state.
   - Fencing blocks stale DB writes (`heartbeat`, `checkpoint`, `complete`, `fail`) **immediately**, whereas running worker code and external side effects may continue briefly until the worker notices `TASK_CANCELLED` on its next heartbeat/RPC and interrupts the task thread. Worker handlers MUST respond promptly to `Thread.interrupted()` / cancellation signals.
4. **Task-Type Routing & Claim Indexing:**
   - Worker claim requests must provide a **non-empty** `supported_task_types` list; empty lists are rejected.
   - Expose a Micrometer gauge/metric for `READY` tasks whose `task_type` is unsupported by all currently active workers (Phase 5).
   - Evaluate `READY` partial index column ordering via `EXPLAIN (ANALYZE, BUFFERS)` with single-type and multi-type worker filters (Phase 2).
5. **Configurable Bounds & Payload Size Limits (`hasse.*`):**
   - DAG structure bounds: `hasse.dag.min-tasks=1`, `hasse.dag.max-tasks=500`, `hasse.dag.max-edges=2500`.
   - Payload size bounds (all configurable, rejected cleanly with HTTP `413` / structured RPC error naming limit and actual byte size):
     - `hasse.limits.max-workflow-definition-bytes=262144` (256 KiB across the entire submitted workflow definition payload)
     - `hasse.limits.max-run-input-bytes=262144` (256 KiB)
     - `hasse.limits.max-task-output-bytes=65536` (64 KiB per task output)
     - `hasse.limits.max-checkpoint-bytes=65536` (64 KiB per checkpoint)
