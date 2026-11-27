package com.hasse.server.persistence;

import com.hasse.server.domain.CancelReason;
import com.hasse.server.domain.RunState;
import com.hasse.server.domain.TaskInstance;
import com.hasse.server.domain.TaskState;
import com.hasse.server.domain.WorkflowRun;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.BatchPreparedStatementSetter;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class WorkflowRunRepository {

    private static final RowMapper<WorkflowRun> RUN_ROW_MAPPER = (rs, rowNum) ->
            new WorkflowRun(
                    rs.getObject("id", UUID.class),
                    rs.getObject("root_run_id", UUID.class),
                    rs.getObject("replayed_from_run_id", UUID.class),
                    rs.getInt("replay_epoch"),
                    rs.getObject("workflow_definition_id", UUID.class),
                    RunState.valueOf(rs.getString("state")),
                    rs.getString("idempotency_key"),
                    rs.getString("request_fingerprint"),
                    rs.getString("input_payload"),
                    rs.getInt("total_task_count"),
                    rs.getInt("non_terminal_task_count"),
                    rs.getInt("succeeded_task_count"),
                    rs.getInt("dead_task_count"),
                    rs.getInt("cancelled_task_count"),
                    rs.getObject("created_at", OffsetDateTime.class),
                    rs.getObject("started_at", OffsetDateTime.class),
                    rs.getObject("completed_at", OffsetDateTime.class),
                    rs.getObject("updated_at", OffsetDateTime.class)
            );

    private static final RowMapper<TaskInstance> TASK_INSTANCE_ROW_MAPPER = (rs, rowNum) -> {
        String cancelReason = rs.getString("cancel_reason");
        return new TaskInstance(
                rs.getObject("id", UUID.class),
                rs.getObject("workflow_run_id", UUID.class),
                rs.getString("task_key"),
                rs.getString("task_type"),
                TaskState.valueOf(rs.getString("state")),
                rs.getInt("pending_deps"),
                rs.getString("idempotency_key"),
                rs.getInt("replay_epoch"),
                rs.getString("input_payload"),
                rs.getString("output_payload"),
                rs.getInt("attempt_count"),
                rs.getInt("max_attempts"),
                rs.getLong("base_delay_ms"),
                rs.getLong("max_delay_ms"),
                rs.getLong("timeout_ms"),
                rs.getLong("fencing_token"),
                rs.getString("lease_owner"),
                rs.getObject("lease_expires_at", OffsetDateTime.class),
                rs.getObject("attempt_deadline_at", OffsetDateTime.class),
                rs.getObject("next_retry_at", OffsetDateTime.class),
                cancelReason == null ? null : CancelReason.valueOf(cancelReason),
                rs.getString("last_error_code"),
                rs.getString("last_error_message"),
                rs.getObject("ready_at", OffsetDateTime.class),
                rs.getObject("claimed_at", OffsetDateTime.class),
                rs.getObject("completed_at", OffsetDateTime.class),
                rs.getObject("created_at", OffsetDateTime.class),
                rs.getObject("updated_at", OffsetDateTime.class)
        );
    };

    private final JdbcClient jdbcClient;
    private final JdbcTemplate jdbcTemplate;

    public WorkflowRunRepository(JdbcClient jdbcClient, JdbcTemplate jdbcTemplate) {
        this.jdbcClient = jdbcClient;
        this.jdbcTemplate = jdbcTemplate;
    }

    /**
     * Inserts a new initial workflow run without aborting the PostgreSQL transaction on
     * idempotency key conflict.
     *
     * @return the inserted run ID, or empty if {@code idempotency_key} already exists.
     */
    public Optional<UUID> insertRunIfAbsent(
            UUID runId,
            UUID workflowDefinitionId,
            String idempotencyKey,
            String requestFingerprint,
            String inputPayloadJson,
            int totalTaskCount
    ) {
        return jdbcClient.sql("""
                INSERT INTO workflow_runs (
                    id, root_run_id, replayed_from_run_id, replay_epoch, workflow_definition_id,
                    state, idempotency_key, request_fingerprint, input_payload,
                    total_task_count, non_terminal_task_count,
                    succeeded_task_count, dead_task_count, cancelled_task_count
                )
                VALUES (
                    :id, :id, NULL, 0, :workflowDefinitionId,
                    'RUNNING', :idempotencyKey, :requestFingerprint, CAST(:inputPayload AS jsonb),
                    :totalTaskCount, :totalTaskCount,
                    0, 0, 0
                )
                ON CONFLICT (idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
                RETURNING id
                """)
                .param("id", runId)
                .param("workflowDefinitionId", workflowDefinitionId)
                .param("idempotencyKey", idempotencyKey)
                .param("requestFingerprint", requestFingerprint)
                .param("inputPayload", inputPayloadJson)
                .param("totalTaskCount", totalTaskCount)
                .query(UUID.class)
                .optional();
    }

    public Optional<WorkflowRun> findById(UUID runId) {
        return jdbcClient.sql("""
                SELECT id, root_run_id, replayed_from_run_id, replay_epoch, workflow_definition_id,
                       state, idempotency_key, request_fingerprint, input_payload::text AS input_payload,
                       total_task_count, non_terminal_task_count,
                       succeeded_task_count, dead_task_count, cancelled_task_count,
                       created_at, started_at, completed_at, updated_at
                FROM workflow_runs
                WHERE id = :id
                """)
                .param("id", runId)
                .query(RUN_ROW_MAPPER)
                .optional();
    }

    public Optional<WorkflowRun> findByIdempotencyKey(String idempotencyKey) {
        return jdbcClient.sql("""
                SELECT id, root_run_id, replayed_from_run_id, replay_epoch, workflow_definition_id,
                       state, idempotency_key, request_fingerprint, input_payload::text AS input_payload,
                       total_task_count, non_terminal_task_count,
                       succeeded_task_count, dead_task_count, cancelled_task_count,
                       created_at, started_at, completed_at, updated_at
                FROM workflow_runs
                WHERE idempotency_key = :idempotencyKey
                """)
                .param("idempotencyKey", idempotencyKey)
                .query(RUN_ROW_MAPPER)
                .optional();
    }

    public List<TaskInstance> findTaskInstancesByRunId(UUID runId) {
        return jdbcClient.sql("""
                SELECT id, workflow_run_id, task_key, task_type, state, pending_deps,
                       idempotency_key, replay_epoch,
                       input_payload::text AS input_payload, output_payload::text AS output_payload,
                       attempt_count, max_attempts, base_delay_ms, max_delay_ms, timeout_ms,
                       fencing_token, lease_owner, lease_expires_at, attempt_deadline_at,
                       next_retry_at, cancel_reason, last_error_code, last_error_message,
                       ready_at, claimed_at, completed_at, created_at, updated_at
                FROM task_instances
                WHERE workflow_run_id = :runId
                ORDER BY task_key ASC
                """)
                .param("runId", runId)
                .query(TASK_INSTANCE_ROW_MAPPER)
                .list();
    }

    public void insertTaskInstances(List<TaskInstanceSeed> seeds) {
        if (seeds.isEmpty()) {
            return;
        }
        jdbcTemplate.batchUpdate("""
                INSERT INTO task_instances (
                    id, workflow_run_id, task_key, task_type, state, pending_deps,
                    idempotency_key, replay_epoch, input_payload,
                    max_attempts, base_delay_ms, max_delay_ms, timeout_ms,
                    ready_at
                )
                VALUES (
                    ?, ?, ?, ?, ?, ?,
                    ?, ?, CAST(? AS jsonb),
                    ?, ?, ?, ?,
                    CASE WHEN ? = 'READY' THEN statement_timestamp() ELSE NULL END
                )
                """,
                new BatchPreparedStatementSetter() {
                    @Override
                    public void setValues(PreparedStatement ps, int i) throws SQLException {
                        TaskInstanceSeed seed = seeds.get(i);
                        ps.setObject(1, seed.id());
                        ps.setObject(2, seed.workflowRunId());
                        ps.setString(3, seed.taskKey());
                        ps.setString(4, seed.taskType());
                        ps.setString(5, seed.initialState().name());
                        ps.setInt(6, seed.pendingDeps());
                        ps.setString(7, seed.idempotencyKey());
                        ps.setInt(8, seed.replayEpoch());
                        ps.setString(9, seed.inputPayloadJson());
                        ps.setInt(10, seed.maxAttempts());
                        ps.setLong(11, seed.baseDelayMs());
                        ps.setLong(12, seed.maxDelayMs());
                        ps.setLong(13, seed.timeoutMs());
                        ps.setString(14, seed.initialState().name());
                    }

                    @Override
                    public int getBatchSize() {
                        return seeds.size();
                    }
                });
    }

    public void insertTaskInstanceDependencies(List<TaskInstanceDependencySeed> deps) {
        if (deps.isEmpty()) {
            return;
        }
        jdbcTemplate.batchUpdate("""
                INSERT INTO task_instance_dependencies (workflow_run_id, parent_task_id, child_task_id, satisfied)
                VALUES (?, ?, ?, FALSE)
                """,
                new BatchPreparedStatementSetter() {
                    @Override
                    public void setValues(PreparedStatement ps, int i) throws SQLException {
                        TaskInstanceDependencySeed dep = deps.get(i);
                        ps.setObject(1, dep.workflowRunId());
                        ps.setObject(2, dep.parentTaskId());
                        ps.setObject(3, dep.childTaskId());
                    }

                    @Override
                    public int getBatchSize() {
                        return deps.size();
                    }
                });
    }

    public record TaskInstanceSeed(
            UUID id,
            UUID workflowRunId,
            String taskKey,
            String taskType,
            TaskState initialState,
            int pendingDeps,
            String idempotencyKey,
            int replayEpoch,
            String inputPayloadJson,
            int maxAttempts,
            long baseDelayMs,
            long maxDelayMs,
            long timeoutMs
    ) {
    }

    public record TaskInstanceDependencySeed(
            UUID workflowRunId,
            UUID parentTaskId,
            UUID childTaskId
    ) {
    }
}
