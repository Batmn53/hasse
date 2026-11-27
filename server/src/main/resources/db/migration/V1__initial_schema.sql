-- Hasse Orchestration Engine — Initial Authoritative Schema (Flyway V1)
-- PostgreSQL 17+

CREATE TABLE workflow_definitions (
    id              UUID PRIMARY KEY,
    name            VARCHAR(255) NOT NULL,
    version         INTEGER NOT NULL CHECK (version >= 1),
    description     TEXT,
    definition_json JSONB NOT NULL,
    checksum        VARCHAR(64) NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT statement_timestamp(),
    CONSTRAINT uq_workflow_definitions_name_version UNIQUE (name, version)
);

CREATE INDEX idx_workflow_definitions_name_version
    ON workflow_definitions (name, version DESC);

CREATE TABLE workflow_task_definitions (
    id                     UUID PRIMARY KEY,
    workflow_definition_id UUID NOT NULL REFERENCES workflow_definitions(id) ON DELETE RESTRICT,
    task_key               VARCHAR(255) NOT NULL,
    task_type              VARCHAR(255) NOT NULL,
    default_payload        JSONB NOT NULL DEFAULT '{}'::jsonb,
    max_attempts           INTEGER NOT NULL CHECK (max_attempts >= 1),
    base_delay_ms          BIGINT NOT NULL CHECK (base_delay_ms >= 0),
    max_delay_ms           BIGINT NOT NULL CHECK (max_delay_ms >= base_delay_ms),
    timeout_ms             BIGINT NOT NULL CHECK (timeout_ms > 0),
    CONSTRAINT uq_wf_task_def_key UNIQUE (workflow_definition_id, task_key)
);

CREATE TABLE workflow_task_dependencies (
    workflow_definition_id UUID NOT NULL REFERENCES workflow_definitions(id) ON DELETE RESTRICT,
    parent_task_key        VARCHAR(255) NOT NULL,
    child_task_key         VARCHAR(255) NOT NULL,
    PRIMARY KEY (workflow_definition_id, parent_task_key, child_task_key),
    CONSTRAINT fk_wf_dep_parent
        FOREIGN KEY (workflow_definition_id, parent_task_key)
        REFERENCES workflow_task_definitions (workflow_definition_id, task_key) ON DELETE RESTRICT,
    CONSTRAINT fk_wf_dep_child
        FOREIGN KEY (workflow_definition_id, child_task_key)
        REFERENCES workflow_task_definitions (workflow_definition_id, task_key) ON DELETE RESTRICT,
    CONSTRAINT chk_wf_dep_no_self_loop CHECK (parent_task_key <> child_task_key)
);

CREATE INDEX idx_wf_task_deps_child
    ON workflow_task_dependencies (workflow_definition_id, child_task_key);

CREATE TABLE workflow_runs (
    id                      UUID PRIMARY KEY,
    root_run_id             UUID NOT NULL REFERENCES workflow_runs(id) ON DELETE RESTRICT,
    replayed_from_run_id    UUID UNIQUE REFERENCES workflow_runs(id) ON DELETE RESTRICT,
    replay_epoch            INTEGER NOT NULL DEFAULT 0 CHECK (replay_epoch >= 0),
    workflow_definition_id  UUID NOT NULL REFERENCES workflow_definitions(id) ON DELETE RESTRICT,
    state                   VARCHAR(32) NOT NULL CHECK (state IN ('RUNNING', 'SUCCEEDED', 'FAILED', 'CANCELLED')),
    idempotency_key         VARCHAR(255),
    request_fingerprint     VARCHAR(64),
    input_payload           JSONB NOT NULL DEFAULT '{}'::jsonb,
    total_task_count        INTEGER NOT NULL CHECK (total_task_count >= 1),
    non_terminal_task_count INTEGER NOT NULL CHECK (non_terminal_task_count >= 0),
    succeeded_task_count    INTEGER NOT NULL DEFAULT 0 CHECK (succeeded_task_count >= 0),
    dead_task_count         INTEGER NOT NULL DEFAULT 0 CHECK (dead_task_count >= 0),
    cancelled_task_count    INTEGER NOT NULL DEFAULT 0 CHECK (cancelled_task_count >= 0),
    created_at              TIMESTAMPTZ NOT NULL DEFAULT statement_timestamp(),
    started_at              TIMESTAMPTZ NOT NULL DEFAULT statement_timestamp(),
    completed_at            TIMESTAMPTZ,
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT statement_timestamp(),
    CONSTRAINT chk_run_idempotency_fingerprint CHECK (
        (idempotency_key IS NULL AND request_fingerprint IS NULL) OR
        (idempotency_key IS NOT NULL AND request_fingerprint IS NOT NULL)
    ),
    CONSTRAINT chk_run_counts_partition CHECK (
        non_terminal_task_count + succeeded_task_count + dead_task_count + cancelled_task_count = total_task_count
    ),
    CONSTRAINT chk_run_terminal_consistency CHECK (
        (state = 'RUNNING' AND completed_at IS NULL AND non_terminal_task_count > 0) OR
        (state = 'SUCCEEDED' AND completed_at IS NOT NULL AND non_terminal_task_count = 0 AND dead_task_count = 0 AND cancelled_task_count = 0 AND succeeded_task_count = total_task_count) OR
        (state = 'FAILED' AND completed_at IS NOT NULL AND non_terminal_task_count = 0 AND dead_task_count > 0) OR
        (state = 'CANCELLED' AND completed_at IS NOT NULL AND non_terminal_task_count = 0 AND cancelled_task_count > 0)
    ),
    CONSTRAINT chk_run_replay_lineage CHECK (
        (replayed_from_run_id IS NULL AND replay_epoch = 0 AND root_run_id = id) OR
        (replayed_from_run_id IS NOT NULL AND replay_epoch >= 1 AND root_run_id <> id)
    )
) WITH (fillfactor = 80);

CREATE UNIQUE INDEX uq_workflow_runs_idempotency_key
    ON workflow_runs (idempotency_key)
    WHERE idempotency_key IS NOT NULL;

CREATE INDEX idx_workflow_runs_state_created
    ON workflow_runs (state, created_at DESC);

CREATE TABLE task_instances (
    id                  UUID PRIMARY KEY,
    workflow_run_id     UUID NOT NULL REFERENCES workflow_runs(id) ON DELETE RESTRICT,
    task_key            VARCHAR(255) NOT NULL,
    task_type           VARCHAR(255) NOT NULL,
    state               VARCHAR(32) NOT NULL CHECK (state IN ('BLOCKED', 'READY', 'RUNNING', 'RETRY_WAIT', 'SUCCEEDED', 'DEAD', 'CANCELLED')),
    pending_deps        INTEGER NOT NULL CHECK (pending_deps >= 0),
    -- Deterministic lineage key ({root_run_id}:{task_key}) intentionally NOT globally unique
    -- so linked recovery runs (Option R2) preserve external idempotency continuity.
    idempotency_key     VARCHAR(300) NOT NULL,
    replay_epoch        INTEGER NOT NULL DEFAULT 0 CHECK (replay_epoch >= 0),
    input_payload       JSONB NOT NULL DEFAULT '{}'::jsonb,
    output_payload      JSONB,
    attempt_count       INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    max_attempts        INTEGER NOT NULL CHECK (max_attempts >= 1 AND attempt_count <= max_attempts),
    base_delay_ms       BIGINT NOT NULL CHECK (base_delay_ms >= 0),
    max_delay_ms        BIGINT NOT NULL CHECK (max_delay_ms >= base_delay_ms),
    timeout_ms          BIGINT NOT NULL CHECK (timeout_ms > 0),
    fencing_token       BIGINT NOT NULL DEFAULT 0 CHECK (fencing_token >= 0),
    lease_owner         VARCHAR(255),
    lease_expires_at    TIMESTAMPTZ,
    attempt_deadline_at TIMESTAMPTZ,
    next_retry_at       TIMESTAMPTZ,
    cancel_reason       VARCHAR(64) CHECK (cancel_reason IS NULL OR cancel_reason IN ('USER_CANCELLED', 'UPSTREAM_FAILED')),
    last_error_code     VARCHAR(128),
    last_error_message  TEXT,
    ready_at            TIMESTAMPTZ,
    claimed_at          TIMESTAMPTZ,
    completed_at        TIMESTAMPTZ,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT statement_timestamp(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT statement_timestamp(),
    CONSTRAINT uq_task_instances_run_key UNIQUE (workflow_run_id, task_key),
    CONSTRAINT uq_task_instances_run_id UNIQUE (workflow_run_id, id),
    CONSTRAINT chk_task_blocked_deps CHECK (state <> 'BLOCKED' OR pending_deps > 0),
    CONSTRAINT chk_task_unblocked_deps CHECK (state NOT IN ('READY', 'RUNNING', 'RETRY_WAIT', 'SUCCEEDED') OR pending_deps = 0),
    CONSTRAINT chk_task_lease_state CHECK (
        (state = 'RUNNING' AND lease_owner IS NOT NULL AND lease_expires_at IS NOT NULL AND attempt_deadline_at IS NOT NULL AND lease_expires_at <= attempt_deadline_at AND fencing_token >= 1) OR
        (state <> 'RUNNING' AND lease_owner IS NULL AND lease_expires_at IS NULL AND attempt_deadline_at IS NULL)
    ),
    CONSTRAINT chk_task_retry_timer CHECK (
        (state = 'RETRY_WAIT' AND next_retry_at IS NOT NULL) OR
        (state <> 'RETRY_WAIT' AND next_retry_at IS NULL)
    ),
    CONSTRAINT chk_task_cancel_reason CHECK (
        (state = 'CANCELLED' AND cancel_reason IS NOT NULL) OR
        (state <> 'CANCELLED' AND cancel_reason IS NULL)
    ),
    CONSTRAINT chk_task_terminal_completed_at CHECK (
        (state IN ('SUCCEEDED', 'DEAD', 'CANCELLED') AND completed_at IS NOT NULL) OR
        (state NOT IN ('SUCCEEDED', 'DEAD', 'CANCELLED') AND completed_at IS NULL)
    )
) WITH (
    fillfactor = 80,
    autovacuum_vacuum_scale_factor = 0.02,
    autovacuum_analyze_scale_factor = 0.02
);

CREATE INDEX idx_task_instances_ready_claim
    ON task_instances (ready_at ASC, id ASC) INCLUDE (task_type)
    WHERE state = 'READY';

CREATE INDEX idx_task_instances_running_lease
    ON task_instances (lease_expires_at ASC, id ASC)
    WHERE state = 'RUNNING';

CREATE INDEX idx_task_instances_retry_wait_due
    ON task_instances (next_retry_at ASC, id ASC)
    WHERE state = 'RETRY_WAIT';

CREATE INDEX idx_task_instances_run_state
    ON task_instances (workflow_run_id, state);

CREATE INDEX idx_task_instances_idempotency_key
    ON task_instances (idempotency_key);

CREATE TABLE task_instance_dependencies (
    workflow_run_id UUID NOT NULL REFERENCES workflow_runs(id) ON DELETE RESTRICT,
    parent_task_id  UUID NOT NULL,
    child_task_id   UUID NOT NULL,
    satisfied       BOOLEAN NOT NULL DEFAULT FALSE,
    satisfied_at    TIMESTAMPTZ,
    PRIMARY KEY (parent_task_id, child_task_id),
    CONSTRAINT fk_task_inst_dep_parent
        FOREIGN KEY (workflow_run_id, parent_task_id)
        REFERENCES task_instances (workflow_run_id, id) ON DELETE RESTRICT,
    CONSTRAINT fk_task_inst_dep_child
        FOREIGN KEY (workflow_run_id, child_task_id)
        REFERENCES task_instances (workflow_run_id, id) ON DELETE RESTRICT,
    CONSTRAINT chk_task_inst_no_self_dep CHECK (parent_task_id <> child_task_id)
);

CREATE INDEX idx_task_inst_deps_child
    ON task_instance_dependencies (child_task_id);

CREATE INDEX idx_task_inst_deps_run
    ON task_instance_dependencies (workflow_run_id);

CREATE TABLE task_attempts (
    id                 UUID PRIMARY KEY,
    task_instance_id   UUID NOT NULL REFERENCES task_instances(id) ON DELETE RESTRICT,
    workflow_run_id    UUID NOT NULL REFERENCES workflow_runs(id) ON DELETE RESTRICT,
    attempt_number     INTEGER NOT NULL CHECK (attempt_number >= 1),
    fencing_token      BIGINT NOT NULL CHECK (fencing_token >= 1),
    worker_id          VARCHAR(255) NOT NULL,
    status             VARCHAR(32) NOT NULL CHECK (status IN ('RUNNING', 'SUCCEEDED', 'FAILED', 'TIMED_OUT', 'LEASE_EXPIRED', 'CANCELLED')),
    retryable          BOOLEAN,
    error_code         VARCHAR(128),
    error_message      TEXT,
    error_details      JSONB,
    scheduled_delay_ms BIGINT,
    started_at         TIMESTAMPTZ NOT NULL DEFAULT statement_timestamp(),
    finished_at        TIMESTAMPTZ,
    CONSTRAINT uq_task_attempts_num UNIQUE (task_instance_id, attempt_number),
    CONSTRAINT uq_task_attempts_token UNIQUE (task_instance_id, fencing_token)
);

CREATE INDEX idx_task_attempts_task
    ON task_attempts (task_instance_id, attempt_number ASC);

CREATE TABLE task_checkpoints (
    id                         UUID PRIMARY KEY,
    task_instance_id           UUID NOT NULL REFERENCES task_instances(id) ON DELETE RESTRICT,
    version                    BIGINT NOT NULL CHECK (version >= 1),
    attempt_number             INTEGER NOT NULL CHECK (attempt_number >= 0),
    fencing_token              BIGINT NOT NULL CHECK (fencing_token >= 0),
    worker_id                  VARCHAR(255) NOT NULL,
    carried_from_checkpoint_id UUID REFERENCES task_checkpoints(id) ON DELETE RESTRICT,
    checkpoint_payload         JSONB NOT NULL,
    created_at                 TIMESTAMPTZ NOT NULL DEFAULT statement_timestamp(),
    CONSTRAINT uq_task_checkpoints_version UNIQUE (task_instance_id, version)
);

CREATE TABLE dead_letter_records (
    id                       UUID PRIMARY KEY,
    task_instance_id         UUID NOT NULL REFERENCES task_instances(id) ON DELETE RESTRICT,
    workflow_run_id          UUID NOT NULL REFERENCES workflow_runs(id) ON DELETE RESTRICT,
    workflow_definition_id   UUID NOT NULL REFERENCES workflow_definitions(id) ON DELETE RESTRICT,
    task_key                 VARCHAR(255) NOT NULL,
    task_type                VARCHAR(255) NOT NULL,
    final_attempt_number     INTEGER NOT NULL CHECK (final_attempt_number >= 1),
    failure_reason           VARCHAR(64) NOT NULL CHECK (failure_reason IN ('MAX_ATTEMPTS_EXCEEDED', 'PERMANENT_ERROR')),
    last_error_code          VARCHAR(128),
    last_error_message       TEXT,
    attempt_history_snapshot JSONB NOT NULL,
    status                   VARCHAR(32) NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'REPLAYED', 'DISCARDED')),
    dead_lettered_at         TIMESTAMPTZ NOT NULL DEFAULT statement_timestamp(),
    replayed_at              TIMESTAMPTZ,
    replayed_in_run_id       UUID REFERENCES workflow_runs(id) ON DELETE RESTRICT,
    replay_notes             TEXT
);

CREATE UNIQUE INDEX uq_dlq_pending_task
    ON dead_letter_records (task_instance_id)
    WHERE status = 'PENDING';

CREATE INDEX idx_dlq_run_status
    ON dead_letter_records (workflow_run_id, status);

CREATE INDEX idx_dlq_status_created
    ON dead_letter_records (status, dead_lettered_at DESC);
