package com.hasse.server.engine;

import com.hasse.server.domain.AttemptStatus;
import com.hasse.server.domain.DeadLetterFailureReason;
import com.hasse.server.domain.RunState;
import com.hasse.server.domain.TaskAttempt;
import com.hasse.server.domain.TaskState;
import java.sql.Array;
import java.sql.Types;
import java.time.OffsetDateTime;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeSet;
import java.util.UUID;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.SqlParameterValue;
import org.springframework.jdbc.core.SqlTypeValue;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/**
 * Authoritative PostgreSQL persistence operations for task execution state transitions.
 *
 * <p>All lease expiration, attempt deadline, and retry readiness predicates evaluate
 * {@code statement_timestamp()} on the PostgreSQL server so cross-host clock skew cannot
 * cause split-brain decisions. Note that PostgreSQL OS wall-clock time is not guaranteed
 * monotonic across NTP steps or failovers; leases govern liveness while monotonically
 * increasing {@code fencing_token} values enforce safety.
 */
@Repository
public class TaskExecutionRepository {

    private static final RowMapper<ClaimedTask> CLAIMED_TASK_ROW_MAPPER = (rs, rowNum) ->
            new ClaimedTask(
                    rs.getObject("task_id", UUID.class),
                    rs.getObject("attempt_id", UUID.class),
                    rs.getObject("workflow_run_id", UUID.class),
                    rs.getString("task_key"),
                    rs.getString("task_type"),
                    rs.getString("idempotency_key"),
                    rs.getInt("replay_epoch"),
                    rs.getString("input_payload"),
                    rs.getInt("attempt_count"),
                    rs.getInt("max_attempts"),
                    rs.getLong("timeout_ms"),
                    rs.getLong("fencing_token"),
                    rs.getString("lease_owner"),
                    Math.max(0L, rs.getLong("granted_lease_ms")),
                    rs.getObject("lease_expires_at", OffsetDateTime.class),
                    rs.getObject("attempt_deadline_at", OffsetDateTime.class),
                    rs.getObject("claimed_at", OffsetDateTime.class)
            );

    private static final RowMapper<TaskAttempt> TASK_ATTEMPT_ROW_MAPPER = (rs, rowNum) ->
            new TaskAttempt(
                    rs.getObject("id", UUID.class),
                    rs.getObject("task_instance_id", UUID.class),
                    rs.getObject("workflow_run_id", UUID.class),
                    rs.getInt("attempt_number"),
                    rs.getLong("fencing_token"),
                    rs.getString("worker_id"),
                    AttemptStatus.valueOf(rs.getString("status")),
                    rs.getObject("retryable", Boolean.class),
                    rs.getString("error_code"),
                    rs.getString("error_message"),
                    rs.getString("error_details"),
                    rs.getObject("scheduled_delay_ms", Long.class),
                    rs.getObject("started_at", OffsetDateTime.class),
                    rs.getObject("finished_at", OffsetDateTime.class)
            );

    private static final RowMapper<LockedTaskState> LOCKED_TASK_ROW_MAPPER = (rs, rowNum) ->
            new LockedTaskState(
                    rs.getObject("id", UUID.class),
                    rs.getObject("workflow_run_id", UUID.class),
                    TaskState.valueOf(rs.getString("state")),
                    rs.getLong("fencing_token"),
                    rs.getString("lease_owner"),
                    rs.getObject("lease_expires_at", OffsetDateTime.class),
                    rs.getObject("attempt_deadline_at", OffsetDateTime.class),
                    rs.getInt("attempt_count"),
                    rs.getInt("max_attempts"),
                    rs.getLong("base_delay_ms"),
                    rs.getLong("max_delay_ms"),
                    rs.getString("output_payload"),
                    rs.getBoolean("lease_expired"),
                    rs.getBoolean("deadline_expired")
            );

    private static final RowMapper<TaskHeader> TASK_HEADER_ROW_MAPPER = (rs, rowNum) ->
            new TaskHeader(
                    rs.getObject("id", UUID.class),
                    rs.getObject("workflow_run_id", UUID.class),
                    rs.getObject("workflow_definition_id", UUID.class),
                    rs.getString("task_key"),
                    rs.getString("task_type")
            );

    private final JdbcClient jdbcClient;

    public TaskExecutionRepository(JdbcClient jdbcClient) {
        this.jdbcClient = jdbcClient;
    }

    /**
     * Atomically claims up to {@code batchSize} READY tasks matching {@code supportedTaskTypes}
     * using non-blocking {@code FOR UPDATE SKIP LOCKED} and inserts the corresponding
     * {@code task_attempts} rows in the same SQL statement.
     */
    public List<ClaimedTask> claimBatch(
            String workerId,
            List<String> supportedTaskTypes,
            int batchSize,
            long leaseDurationMs
    ) {
        return jdbcClient.sql("""
                WITH candidates AS (
                    SELECT id
                    FROM task_instances
                    WHERE state = 'READY'
                      AND task_type = ANY(:supportedTypes)
                    ORDER BY ready_at ASC, id ASC
                    LIMIT :batchSize
                    FOR UPDATE SKIP LOCKED
                ),
                claimed AS (
                    UPDATE task_instances t
                    SET state = 'RUNNING',
                        lease_owner = :workerId,
                        fencing_token = t.fencing_token + 1,
                        attempt_count = t.attempt_count + 1,
                        claimed_at = statement_timestamp(),
                        attempt_deadline_at = statement_timestamp() + (t.timeout_ms * INTERVAL '1 millisecond'),
                        lease_expires_at = LEAST(
                            statement_timestamp() + (:leaseDurationMs * INTERVAL '1 millisecond'),
                            statement_timestamp() + (t.timeout_ms * INTERVAL '1 millisecond')
                        ),
                        updated_at = statement_timestamp()
                    FROM candidates c
                    WHERE t.id = c.id
                      AND t.state = 'READY'
                    RETURNING
                        t.id AS task_id,
                        t.workflow_run_id,
                        t.task_key,
                        t.task_type,
                        t.idempotency_key,
                        t.replay_epoch,
                        t.input_payload::text AS input_payload,
                        t.attempt_count,
                        t.max_attempts,
                        t.timeout_ms,
                        t.fencing_token,
                        t.lease_owner,
                        GREATEST(0, LEAST(CAST(:leaseDurationMs AS bigint), t.timeout_ms)) AS granted_lease_ms,
                        t.lease_expires_at,
                        t.attempt_deadline_at,
                        t.claimed_at
                ),
                inserted_attempts AS (
                    INSERT INTO task_attempts (
                        id, task_instance_id, workflow_run_id, attempt_number,
                        fencing_token, worker_id, status, started_at
                    )
                    SELECT
                        gen_random_uuid(),
                        cl.task_id,
                        cl.workflow_run_id,
                        cl.attempt_count,
                        cl.fencing_token,
                        cl.lease_owner,
                        'RUNNING',
                        cl.claimed_at
                    FROM claimed cl
                    RETURNING id AS attempt_id, task_instance_id
                )
                SELECT
                    cl.task_id,
                    ia.attempt_id,
                    cl.workflow_run_id,
                    cl.task_key,
                    cl.task_type,
                    cl.idempotency_key,
                    cl.replay_epoch,
                    cl.input_payload,
                    cl.attempt_count,
                    cl.max_attempts,
                    cl.timeout_ms,
                    cl.fencing_token,
                    cl.lease_owner,
                    cl.granted_lease_ms,
                    cl.lease_expires_at,
                    cl.attempt_deadline_at,
                    cl.claimed_at
                FROM claimed cl
                JOIN inserted_attempts ia ON ia.task_instance_id = cl.task_id
                ORDER BY cl.claimed_at ASC, cl.task_id ASC
                """)
                .param("supportedTypes", varcharArray(supportedTaskTypes))
                .param("batchSize", batchSize)
                .param("workerId", workerId)
                .param("leaseDurationMs", leaseDurationMs)
                .query(CLAIMED_TASK_ROW_MAPPER)
                .list();
    }

    public Optional<TaskHeader> findTaskHeader(UUID taskId) {
        return jdbcClient.sql("""
                SELECT ti.id, ti.workflow_run_id, wr.workflow_definition_id, ti.task_key, ti.task_type
                FROM task_instances ti
                JOIN workflow_runs wr ON wr.id = ti.workflow_run_id
                WHERE ti.id = :taskId
                """)
                .param("taskId", taskId)
                .query(TASK_HEADER_ROW_MAPPER)
                .optional();
    }

    public List<UUID> findChildTaskIds(UUID parentTaskId) {
        return jdbcClient.sql("""
                SELECT child_task_id
                FROM task_instance_dependencies
                WHERE parent_task_id = :parentTaskId
                ORDER BY child_task_id ASC
                """)
                .param("parentTaskId", parentTaskId)
                .query(UUID.class)
                .list();
    }

    public List<UUID> findTransitiveDescendantIds(UUID rootTaskId) {
        return jdbcClient.sql("""
                WITH RECURSIVE descendants AS (
                    SELECT child_task_id
                    FROM task_instance_dependencies
                    WHERE parent_task_id = :rootTaskId
                    UNION
                    SELECT d.child_task_id
                    FROM task_instance_dependencies d
                    JOIN descendants ds ON ds.child_task_id = d.parent_task_id
                )
                SELECT child_task_id
                FROM descendants
                ORDER BY child_task_id ASC
                """)
                .param("rootTaskId", rootTaskId)
                .query(UUID.class)
                .list();
    }

    /**
     * Acquires {@code FOR UPDATE} row locks on all provided task instances in strict
     * ascending UUID order to guarantee global lock-order consistency.
     */
    public Map<UUID, LockedTaskState> lockTasksInOrder(Collection<UUID> taskIds) {
        if (taskIds.isEmpty()) {
            return Map.of();
        }
        TreeSet<UUID> sorted = new TreeSet<>(taskIds);
        List<LockedTaskState> rows = jdbcClient.sql("""
                SELECT id,
                       workflow_run_id,
                       state,
                       fencing_token,
                       lease_owner,
                       lease_expires_at,
                       attempt_deadline_at,
                       attempt_count,
                       max_attempts,
                       base_delay_ms,
                       max_delay_ms,
                       output_payload::text AS output_payload,
                       (lease_expires_at IS NOT NULL AND lease_expires_at <= statement_timestamp()) AS lease_expired,
                       (attempt_deadline_at IS NOT NULL AND attempt_deadline_at <= statement_timestamp()) AS deadline_expired
                FROM task_instances
                WHERE id = ANY(:ids)
                ORDER BY id ASC
                FOR UPDATE
                """)
                .param("ids", uuidArray(sorted))
                .query(LOCKED_TASK_ROW_MAPPER)
                .list();

        Map<UUID, LockedTaskState> byId = new LinkedHashMap<>(rows.size() * 2);
        for (LockedTaskState row : rows) {
            byId.put(row.id(), row);
        }
        return byId;
    }

    public Optional<UUID> transitionRunningToSucceeded(
            UUID taskId,
            String workerId,
            long fencingToken,
            String canonicalOutputJson
    ) {
        return jdbcClient.sql("""
                UPDATE task_instances
                SET state = 'SUCCEEDED',
                    output_payload = CAST(:outputPayload AS jsonb),
                    lease_owner = NULL,
                    lease_expires_at = NULL,
                    attempt_deadline_at = NULL,
                    completed_at = statement_timestamp(),
                    updated_at = statement_timestamp()
                WHERE id = :taskId
                  AND state = 'RUNNING'
                  AND lease_owner = :workerId
                  AND fencing_token = :fencingToken
                  AND lease_expires_at > statement_timestamp()
                  AND attempt_deadline_at > statement_timestamp()
                RETURNING workflow_run_id
                """)
                .param("taskId", taskId)
                .param("workerId", workerId)
                .param("fencingToken", fencingToken)
                .param("outputPayload", canonicalOutputJson)
                .query(UUID.class)
                .optional();
    }

    public Optional<OffsetDateTime> transitionRunningToRetryWait(
            UUID taskId,
            String workerId,
            long fencingToken,
            long delayMs,
            String errorCode,
            String errorMessage
    ) {
        return jdbcClient.sql("""
                UPDATE task_instances
                SET state = 'RETRY_WAIT',
                    fencing_token = fencing_token + 1,
                    lease_owner = NULL,
                    lease_expires_at = NULL,
                    attempt_deadline_at = NULL,
                    next_retry_at = date_trunc('milliseconds', statement_timestamp() + (:delayMs * INTERVAL '1 millisecond')),
                    last_error_code = :errorCode,
                    last_error_message = :errorMessage,
                    updated_at = statement_timestamp()
                WHERE id = :taskId
                  AND state = 'RUNNING'
                  AND lease_owner = :workerId
                  AND fencing_token = :fencingToken
                  AND lease_expires_at > statement_timestamp()
                  AND attempt_deadline_at > statement_timestamp()
                RETURNING next_retry_at
                """)
                .param("taskId", taskId)
                .param("workerId", workerId)
                .param("fencingToken", fencingToken)
                .param("delayMs", delayMs)
                .param("errorCode", errorCode)
                .param("errorMessage", errorMessage)
                .query(OffsetDateTime.class)
                .optional();
    }

    public Optional<UUID> transitionRunningToDead(
            UUID taskId,
            String workerId,
            long fencingToken,
            String errorCode,
            String errorMessage
    ) {
        return jdbcClient.sql("""
                UPDATE task_instances
                SET state = 'DEAD',
                    fencing_token = fencing_token + 1,
                    lease_owner = NULL,
                    lease_expires_at = NULL,
                    attempt_deadline_at = NULL,
                    next_retry_at = NULL,
                    last_error_code = :errorCode,
                    last_error_message = :errorMessage,
                    completed_at = statement_timestamp(),
                    updated_at = statement_timestamp()
                WHERE id = :taskId
                  AND state = 'RUNNING'
                  AND lease_owner = :workerId
                  AND fencing_token = :fencingToken
                  AND lease_expires_at > statement_timestamp()
                  AND attempt_deadline_at > statement_timestamp()
                RETURNING workflow_run_id
                """)
                .param("taskId", taskId)
                .param("workerId", workerId)
                .param("fencingToken", fencingToken)
                .param("errorCode", errorCode)
                .param("errorMessage", errorMessage)
                .query(UUID.class)
                .optional();
    }

    public int finishAttempt(
            UUID taskId,
            long fencingToken,
            AttemptStatus status,
            Boolean retryable,
            String errorCode,
            String errorMessage,
            String errorDetailsJson,
            Long scheduledDelayMs
    ) {
        return jdbcClient.sql("""
                UPDATE task_attempts
                SET status = :status,
                    retryable = :retryable,
                    error_code = :errorCode,
                    error_message = :errorMessage,
                    error_details = CAST(:errorDetails AS jsonb),
                    scheduled_delay_ms = :scheduledDelayMs,
                    finished_at = statement_timestamp()
                WHERE task_instance_id = :taskId
                  AND fencing_token = :fencingToken
                  AND finished_at IS NULL
                """)
                .param("status", status.name())
                .param("retryable", retryable)
                .param("errorCode", errorCode)
                .param("errorMessage", errorMessage)
                .param("errorDetails", errorDetailsJson)
                .param("scheduledDelayMs", scheduledDelayMs)
                .param("taskId", taskId)
                .param("fencingToken", fencingToken)
                .update();
    }

    public Optional<TaskAttempt> findAttemptByTaskAndToken(UUID taskId, long fencingToken) {
        return jdbcClient.sql("""
                SELECT id, task_instance_id, workflow_run_id, attempt_number, fencing_token,
                       worker_id, status, retryable, error_code, error_message,
                       error_details::text AS error_details, scheduled_delay_ms, started_at, finished_at
                FROM task_attempts
                WHERE task_instance_id = :taskId
                  AND fencing_token = :fencingToken
                """)
                .param("taskId", taskId)
                .param("fencingToken", fencingToken)
                .query(TASK_ATTEMPT_ROW_MAPPER)
                .optional();
    }

    public List<TaskAttempt> findAttemptsByTaskId(UUID taskId) {
        return jdbcClient.sql("""
                SELECT id, task_instance_id, workflow_run_id, attempt_number, fencing_token,
                       worker_id, status, retryable, error_code, error_message,
                       error_details::text AS error_details, scheduled_delay_ms, started_at, finished_at
                FROM task_attempts
                WHERE task_instance_id = :taskId
                ORDER BY attempt_number ASC
                """)
                .param("taskId", taskId)
                .query(TASK_ATTEMPT_ROW_MAPPER)
                .list();
    }

    public UUID insertDeadLetterRecord(
            UUID taskInstanceId,
            UUID workflowRunId,
            UUID workflowDefinitionId,
            String taskKey,
            String taskType,
            int finalAttemptNumber,
            DeadLetterFailureReason failureReason,
            String lastErrorCode,
            String lastErrorMessage,
            String attemptHistorySnapshotJson
    ) {
        UUID dlqId = UUID.randomUUID();
        jdbcClient.sql("""
                INSERT INTO dead_letter_records (
                    id, task_instance_id, workflow_run_id, workflow_definition_id,
                    task_key, task_type, final_attempt_number, failure_reason,
                    last_error_code, last_error_message, attempt_history_snapshot, status
                )
                VALUES (
                    :id, :taskInstanceId, :workflowRunId, :workflowDefinitionId,
                    :taskKey, :taskType, :finalAttemptNumber, :failureReason,
                    :lastErrorCode, :lastErrorMessage, CAST(:attemptHistorySnapshot AS jsonb), 'PENDING'
                )
                """)
                .param("id", dlqId)
                .param("taskInstanceId", taskInstanceId)
                .param("workflowRunId", workflowRunId)
                .param("workflowDefinitionId", workflowDefinitionId)
                .param("taskKey", taskKey)
                .param("taskType", taskType)
                .param("finalAttemptNumber", finalAttemptNumber)
                .param("failureReason", failureReason.name())
                .param("lastErrorCode", lastErrorCode)
                .param("lastErrorMessage", lastErrorMessage)
                .param("attemptHistorySnapshot", attemptHistorySnapshotJson)
                .update();
        return dlqId;
    }

    public List<UUID> markDependenciesSatisfied(UUID parentTaskId) {
        return jdbcClient.sql("""
                UPDATE task_instance_dependencies
                SET satisfied = TRUE,
                    satisfied_at = statement_timestamp()
                WHERE parent_task_id = :parentTaskId
                  AND satisfied = FALSE
                RETURNING child_task_id
                """)
                .param("parentTaskId", parentTaskId)
                .query(UUID.class)
                .list();
    }

    public List<UUID> decrementChildrenPendingDeps(List<UUID> childIds) {
        if (childIds.isEmpty()) {
            return List.of();
        }
        return jdbcClient.sql("""
                WITH updated AS (
                    UPDATE task_instances
                    SET pending_deps = pending_deps - 1,
                        state = CASE
                            WHEN pending_deps - 1 = 0 AND state = 'BLOCKED' THEN 'READY'
                            ELSE state
                        END,
                        ready_at = CASE
                            WHEN pending_deps - 1 = 0 AND state = 'BLOCKED' THEN statement_timestamp()
                            ELSE ready_at
                        END,
                        updated_at = statement_timestamp()
                    WHERE id = ANY(:childIds)
                      AND pending_deps > 0
                    RETURNING id, state
                )
                SELECT id
                FROM updated
                WHERE state = 'READY'
                ORDER BY id ASC
                """)
                .param("childIds", uuidArray(childIds))
                .query(UUID.class)
                .list();
    }

    public List<UUID> cascadeBlockedDescendantsToCancelled(List<UUID> descendantIds) {
        if (descendantIds.isEmpty()) {
            return List.of();
        }
        return jdbcClient.sql("""
                UPDATE task_instances
                SET state = 'CANCELLED',
                    cancel_reason = 'UPSTREAM_FAILED',
                    completed_at = statement_timestamp(),
                    updated_at = statement_timestamp()
                WHERE id = ANY(:descendantIds)
                  AND state = 'BLOCKED'
                RETURNING id
                """)
                .param("descendantIds", uuidArray(descendantIds))
                .query(UUID.class)
                .list();
    }

    /**
     * Updates {@code workflow_runs} counters and terminal state atomically in one statement
     * using ONLY counters stored directly on the locked {@code workflow_runs} row (never
     * querying {@code task_instances} in a subquery so {@code EvalPlanQual} sees latest committed counts).
     */
    public RunState recordRunTaskSucceeded(UUID runId) {
        String state = jdbcClient.sql("""
                UPDATE workflow_runs
                SET non_terminal_task_count = non_terminal_task_count - 1,
                    succeeded_task_count = succeeded_task_count + 1,
                    state = CASE
                        WHEN non_terminal_task_count - 1 = 0 THEN
                            CASE WHEN dead_task_count > 0 THEN 'FAILED' ELSE 'SUCCEEDED' END
                        ELSE state
                    END,
                    completed_at = CASE
                        WHEN non_terminal_task_count - 1 = 0 THEN statement_timestamp()
                        ELSE completed_at
                    END,
                    updated_at = statement_timestamp()
                WHERE id = :runId
                  AND state = 'RUNNING'
                RETURNING state
                """)
                .param("runId", runId)
                .query(String.class)
                .single();
        return RunState.valueOf(state);
    }

    /**
     * Atomically updates {@code workflow_runs} when a task becomes {@code DEAD} together with
     * any {@code BLOCKED} descendants cancelled in the same transaction.
     */
    public RunState recordRunTaskDead(UUID runId, int cancelledDescendantCount) {
        int totalDelta = 1 + cancelledDescendantCount;
        String state = jdbcClient.sql("""
                UPDATE workflow_runs
                SET non_terminal_task_count = non_terminal_task_count - :totalDelta,
                    dead_task_count = dead_task_count + 1,
                    cancelled_task_count = cancelled_task_count + :cancelledCount,
                    state = CASE
                        WHEN non_terminal_task_count - :totalDelta = 0 THEN 'FAILED'
                        ELSE state
                    END,
                    completed_at = CASE
                        WHEN non_terminal_task_count - :totalDelta = 0 THEN statement_timestamp()
                        ELSE completed_at
                    END,
                    updated_at = statement_timestamp()
                WHERE id = :runId
                  AND state = 'RUNNING'
                RETURNING state
                """)
                .param("runId", runId)
                .param("totalDelta", totalDelta)
                .param("cancelledCount", cancelledDescendantCount)
                .query(String.class)
                .single();
        return RunState.valueOf(state);
    }

    public List<UUID> promoteDueRetries(int batchSize) {
        return jdbcClient.sql("""
                WITH due AS (
                    SELECT id
                    FROM task_instances
                    WHERE state = 'RETRY_WAIT'
                      AND next_retry_at <= statement_timestamp()
                    ORDER BY next_retry_at ASC, id ASC
                    LIMIT :batchSize
                    FOR UPDATE SKIP LOCKED
                )
                UPDATE task_instances t
                SET state = 'READY',
                    next_retry_at = NULL,
                    ready_at = statement_timestamp(),
                    updated_at = statement_timestamp()
                FROM due d
                WHERE t.id = d.id
                  AND t.state = 'RETRY_WAIT'
                  AND t.next_retry_at <= statement_timestamp()
                RETURNING t.id
                """)
                .param("batchSize", batchSize)
                .query(UUID.class)
                .list();
    }

    public List<UUID> lockNonTerminalRunTasks(UUID runId) {
        return jdbcClient.sql("""
                SELECT id
                FROM task_instances
                WHERE workflow_run_id = :runId
                  AND state IN ('BLOCKED', 'READY', 'RETRY_WAIT', 'RUNNING')
                ORDER BY id ASC
                FOR UPDATE
                """)
                .param("runId", runId)
                .query(UUID.class)
                .list();
    }

    public int cancelOpenAttemptsForTasks(UUID runId, List<UUID> taskIds) {
        if (taskIds.isEmpty()) {
            return 0;
        }
        return jdbcClient.sql("""
                UPDATE task_attempts
                SET status = 'CANCELLED',
                    finished_at = statement_timestamp()
                WHERE workflow_run_id = :runId
                  AND task_instance_id = ANY(:taskIds)
                  AND finished_at IS NULL
                """)
                .param("runId", runId)
                .param("taskIds", uuidArray(taskIds))
                .update();
    }

    public int cancelLockedTasks(List<UUID> taskIds) {
        if (taskIds.isEmpty()) {
            return 0;
        }
        return jdbcClient.sql("""
                UPDATE task_instances
                SET state = 'CANCELLED',
                    cancel_reason = 'USER_CANCELLED',
                    fencing_token = fencing_token + 1,
                    lease_owner = NULL,
                    lease_expires_at = NULL,
                    attempt_deadline_at = NULL,
                    next_retry_at = NULL,
                    completed_at = statement_timestamp(),
                    updated_at = statement_timestamp()
                WHERE id = ANY(:taskIds)
                  AND state IN ('BLOCKED', 'READY', 'RETRY_WAIT', 'RUNNING')
                """)
                .param("taskIds", uuidArray(taskIds))
                .update();
    }

    public int discardPendingDeadLettersForRun(UUID runId) {
        return jdbcClient.sql("""
                UPDATE dead_letter_records
                SET status = 'DISCARDED'
                WHERE workflow_run_id = :runId
                  AND status = 'PENDING'
                """)
                .param("runId", runId)
                .update();
    }

    public int markRunCancelled(UUID runId, int cancelledCount) {
        return jdbcClient.sql("""
                UPDATE workflow_runs
                SET state = 'CANCELLED',
                    non_terminal_task_count = non_terminal_task_count - :cancelledCount,
                    cancelled_task_count = cancelled_task_count + :cancelledCount,
                    completed_at = statement_timestamp(),
                    updated_at = statement_timestamp()
                WHERE id = :runId
                  AND state = 'RUNNING'
                """)
                .param("runId", runId)
                .param("cancelledCount", cancelledCount)
                .update();
    }

    private static SqlParameterValue varcharArray(Collection<String> values) {
        String[] array = values.toArray(String[]::new);
        SqlTypeValue sqlTypeValue = (ps, paramIndex, sqlType, typeName) -> {
            Array pgArray = ps.getConnection().createArrayOf("varchar", array);
            ps.setArray(paramIndex, pgArray);
        };
        return new SqlParameterValue(Types.ARRAY, sqlTypeValue);
    }

    private static SqlParameterValue uuidArray(Collection<UUID> values) {
        UUID[] array = values.toArray(UUID[]::new);
        SqlTypeValue sqlTypeValue = (ps, paramIndex, sqlType, typeName) -> {
            Array pgArray = ps.getConnection().createArrayOf("uuid", array);
            ps.setArray(paramIndex, pgArray);
        };
        return new SqlParameterValue(Types.ARRAY, sqlTypeValue);
    }

    public Optional<RenewedLeaseRow> renewLease(
            UUID taskId,
            String workerId,
            long fencingToken,
            long leaseDurationMs
    ) {
        return jdbcClient.sql("""
                UPDATE task_instances
                SET lease_expires_at = LEAST(
                        statement_timestamp() + (:leaseDurationMs * INTERVAL '1 millisecond'),
                        attempt_deadline_at
                    ),
                    updated_at = statement_timestamp()
                WHERE id = :taskId
                  AND state = 'RUNNING'
                  AND lease_owner = :workerId
                  AND fencing_token = :fencingToken
                  AND lease_expires_at > statement_timestamp()
                  AND attempt_deadline_at > statement_timestamp()
                RETURNING
                    id AS task_id,
                    fencing_token,
                    GREATEST(0, FLOOR(EXTRACT(EPOCH FROM (lease_expires_at - statement_timestamp())) * 1000))::bigint AS granted_lease_ms,
                    lease_expires_at,
                    attempt_deadline_at
                """)
                .param("taskId", taskId)
                .param("workerId", workerId)
                .param("fencingToken", fencingToken)
                .param("leaseDurationMs", leaseDurationMs)
                .query((rs, rowNum) -> new RenewedLeaseRow(
                        rs.getObject("task_id", UUID.class),
                        rs.getLong("fencing_token"),
                        Math.max(0L, rs.getLong("granted_lease_ms")),
                        rs.getObject("lease_expires_at", OffsetDateTime.class),
                        rs.getObject("attempt_deadline_at", OffsetDateTime.class)
                ))
                .optional();
    }

    public List<UUID> findExpiredRunningTaskIds(int batchSize) {
        return jdbcClient.sql("""
                SELECT id
                FROM task_instances
                WHERE state = 'RUNNING'
                  AND (lease_expires_at <= statement_timestamp()
                       OR attempt_deadline_at <= statement_timestamp())
                ORDER BY lease_expires_at ASC, id ASC
                LIMIT :batchSize
                """)
                .param("batchSize", batchSize)
                .query(UUID.class)
                .list();
    }

    public Optional<Long> reapRunningToReady(
            UUID taskId,
            long expectedFencingToken,
            String errorCode,
            String errorMessage
    ) {
        return jdbcClient.sql("""
                UPDATE task_instances
                SET state = 'READY',
                    fencing_token = fencing_token + 1,
                    lease_owner = NULL,
                    lease_expires_at = NULL,
                    attempt_deadline_at = NULL,
                    next_retry_at = NULL,
                    ready_at = statement_timestamp(),
                    last_error_code = :errorCode,
                    last_error_message = :errorMessage,
                    updated_at = statement_timestamp()
                WHERE id = :taskId
                  AND state = 'RUNNING'
                  AND fencing_token = :expectedFencingToken
                  AND (lease_expires_at <= statement_timestamp()
                       OR attempt_deadline_at <= statement_timestamp())
                RETURNING fencing_token
                """)
                .param("taskId", taskId)
                .param("expectedFencingToken", expectedFencingToken)
                .param("errorCode", errorCode)
                .param("errorMessage", errorMessage)
                .query(Long.class)
                .optional();
    }

    public Optional<ReapedRetryWaitRow> reapRunningToRetryWait(
            UUID taskId,
            long expectedFencingToken,
            long delayMs,
            String errorCode,
            String errorMessage
    ) {
        return jdbcClient.sql("""
                UPDATE task_instances
                SET state = 'RETRY_WAIT',
                    fencing_token = fencing_token + 1,
                    lease_owner = NULL,
                    lease_expires_at = NULL,
                    attempt_deadline_at = NULL,
                    next_retry_at = date_trunc('milliseconds', statement_timestamp() + (:delayMs * INTERVAL '1 millisecond')),
                    last_error_code = :errorCode,
                    last_error_message = :errorMessage,
                    updated_at = statement_timestamp()
                WHERE id = :taskId
                  AND state = 'RUNNING'
                  AND fencing_token = :expectedFencingToken
                  AND (lease_expires_at <= statement_timestamp()
                       OR attempt_deadline_at <= statement_timestamp())
                RETURNING fencing_token, next_retry_at
                """)
                .param("taskId", taskId)
                .param("expectedFencingToken", expectedFencingToken)
                .param("delayMs", delayMs)
                .param("errorCode", errorCode)
                .param("errorMessage", errorMessage)
                .query((rs, rowNum) -> new ReapedRetryWaitRow(
                        rs.getLong("fencing_token"),
                        rs.getObject("next_retry_at", OffsetDateTime.class)
                ))
                .optional();
    }

    public Optional<UUID> reapRunningToDead(
            UUID taskId,
            long expectedFencingToken,
            String errorCode,
            String errorMessage
    ) {
        return jdbcClient.sql("""
                UPDATE task_instances
                SET state = 'DEAD',
                    fencing_token = fencing_token + 1,
                    lease_owner = NULL,
                    lease_expires_at = NULL,
                    attempt_deadline_at = NULL,
                    next_retry_at = NULL,
                    last_error_code = :errorCode,
                    last_error_message = :errorMessage,
                    completed_at = statement_timestamp(),
                    updated_at = statement_timestamp()
                WHERE id = :taskId
                  AND state = 'RUNNING'
                  AND fencing_token = :expectedFencingToken
                  AND (lease_expires_at <= statement_timestamp()
                       OR attempt_deadline_at <= statement_timestamp())
                RETURNING workflow_run_id
                """)
                .param("taskId", taskId)
                .param("expectedFencingToken", expectedFencingToken)
                .param("errorCode", errorCode)
                .param("errorMessage", errorMessage)
                .query(UUID.class)
                .optional();
    }

    public Optional<TaskStateSnapshot> findTaskStateSnapshot(UUID taskId) {
        return jdbcClient.sql("""
                SELECT ti.state AS task_state, ti.fencing_token, wr.state AS run_state
                FROM task_instances ti
                JOIN workflow_runs wr ON wr.id = ti.workflow_run_id
                WHERE ti.id = :taskId
                """)
                .param("taskId", taskId)
                .query((rs, rowNum) -> new TaskStateSnapshot(
                        TaskState.valueOf(rs.getString("task_state")),
                        rs.getLong("fencing_token"),
                        RunState.valueOf(rs.getString("run_state"))
                ))
                .optional();
    }

    public record RenewedLeaseRow(
            UUID taskId,
            long fencingToken,
            long grantedLeaseMs,
            OffsetDateTime leaseExpiresAt,
            OffsetDateTime attemptDeadlineAt
    ) {
    }

    public record ReapedRetryWaitRow(
            long newFencingToken,
            OffsetDateTime nextRetryAt
    ) {
    }

    public record TaskStateSnapshot(
            TaskState taskState,
            long fencingToken,
            RunState runState
    ) {
    }

    public record TaskHeader(
            UUID id,
            UUID workflowRunId,
            UUID workflowDefinitionId,
            String taskKey,
            String taskType
    ) {
    }

    public record LockedTaskState(
            UUID id,
            UUID workflowRunId,
            TaskState state,
            long fencingToken,
            String leaseOwner,
            OffsetDateTime leaseExpiresAt,
            OffsetDateTime attemptDeadlineAt,
            int attemptCount,
            int maxAttempts,
            long baseDelayMs,
            long maxDelayMs,
            String outputPayloadJson,
            boolean leaseExpired,
            boolean deadlineExpired
    ) {
    }
}
