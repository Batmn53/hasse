package com.hasse.server.persistence;

import com.hasse.server.domain.TaskDefinition;
import com.hasse.server.domain.TaskDependencyEdge;
import com.hasse.server.domain.WorkflowDefinition;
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
public class WorkflowDefinitionRepository {

    private static final int WORKFLOW_DEF_ADVISORY_LOCK_NS = 1041;

    private static final RowMapper<WorkflowDefinitionHeader> HEADER_ROW_MAPPER = (rs, rowNum) ->
            new WorkflowDefinitionHeader(
                    rs.getObject("id", UUID.class),
                    rs.getString("name"),
                    rs.getInt("version"),
                    rs.getString("description"),
                    rs.getString("definition_json"),
                    rs.getString("checksum"),
                    rs.getObject("created_at", OffsetDateTime.class)
            );

    private static final RowMapper<TaskDefinition> TASK_DEF_ROW_MAPPER = (rs, rowNum) ->
            new TaskDefinition(
                    rs.getObject("id", UUID.class),
                    rs.getObject("workflow_definition_id", UUID.class),
                    rs.getString("task_key"),
                    rs.getString("task_type"),
                    rs.getString("default_payload"),
                    rs.getInt("max_attempts"),
                    rs.getLong("base_delay_ms"),
                    rs.getLong("max_delay_ms"),
                    rs.getLong("timeout_ms")
            );

    private static final RowMapper<TaskDependencyEdge> DEP_EDGE_ROW_MAPPER = (rs, rowNum) ->
            new TaskDependencyEdge(
                    rs.getObject("workflow_definition_id", UUID.class),
                    rs.getString("parent_task_key"),
                    rs.getString("child_task_key")
            );

    private final JdbcClient jdbcClient;
    private final JdbcTemplate jdbcTemplate;

    public WorkflowDefinitionRepository(JdbcClient jdbcClient, JdbcTemplate jdbcTemplate) {
        this.jdbcClient = jdbcClient;
        this.jdbcTemplate = jdbcTemplate;
    }

    public void acquireNameLock(String workflowName) {
        jdbcClient.sql("SELECT 1 FROM (SELECT pg_advisory_xact_lock(:ns, hashtext(:name))) AS lock_acquired")
                .param("ns", WORKFLOW_DEF_ADVISORY_LOCK_NS)
                .param("name", workflowName)
                .query(Integer.class)
                .single();
    }

    public Optional<WorkflowDefinition> findLatestByName(String name) {
        Optional<WorkflowDefinitionHeader> header = jdbcClient.sql("""
                SELECT id, name, version, description, definition_json::text AS definition_json, checksum, created_at
                FROM workflow_definitions
                WHERE name = :name
                ORDER BY version DESC
                LIMIT 1
                """)
                .param("name", name)
                .query(HEADER_ROW_MAPPER)
                .optional();

        return header.map(this::hydrate);
    }

    public Optional<WorkflowDefinition> findByNameAndVersion(String name, int version) {
        Optional<WorkflowDefinitionHeader> header = jdbcClient.sql("""
                SELECT id, name, version, description, definition_json::text AS definition_json, checksum, created_at
                FROM workflow_definitions
                WHERE name = :name AND version = :version
                """)
                .param("name", name)
                .param("version", version)
                .query(HEADER_ROW_MAPPER)
                .optional();

        return header.map(this::hydrate);
    }

    public Optional<WorkflowDefinition> findById(UUID id) {
        Optional<WorkflowDefinitionHeader> header = jdbcClient.sql("""
                SELECT id, name, version, description, definition_json::text AS definition_json, checksum, created_at
                FROM workflow_definitions
                WHERE id = :id
                """)
                .param("id", id)
                .query(HEADER_ROW_MAPPER)
                .optional();

        return header.map(this::hydrate);
    }

    public List<TaskDefinition> findTaskDefinitions(UUID workflowDefinitionId) {
        return jdbcClient.sql("""
                SELECT id, workflow_definition_id, task_key, task_type, default_payload::text AS default_payload,
                       max_attempts, base_delay_ms, max_delay_ms, timeout_ms
                FROM workflow_task_definitions
                WHERE workflow_definition_id = :wfId
                ORDER BY task_key ASC
                """)
                .param("wfId", workflowDefinitionId)
                .query(TASK_DEF_ROW_MAPPER)
                .list();
    }

    public List<TaskDependencyEdge> findDependencies(UUID workflowDefinitionId) {
        return jdbcClient.sql("""
                SELECT workflow_definition_id, parent_task_key, child_task_key
                FROM workflow_task_dependencies
                WHERE workflow_definition_id = :wfId
                ORDER BY parent_task_key ASC, child_task_key ASC
                """)
                .param("wfId", workflowDefinitionId)
                .query(DEP_EDGE_ROW_MAPPER)
                .list();
    }

    public void insertDefinitionHeader(
            UUID id,
            String name,
            int version,
            String description,
            String definitionJson,
            String checksum
    ) {
        jdbcClient.sql("""
                INSERT INTO workflow_definitions (id, name, version, description, definition_json, checksum)
                VALUES (:id, :name, :version, :description, CAST(:definitionJson AS jsonb), :checksum)
                """)
                .param("id", id)
                .param("name", name)
                .param("version", version)
                .param("description", description)
                .param("definitionJson", definitionJson)
                .param("checksum", checksum)
                .update();
    }

    public void insertTaskDefinitions(List<TaskDefinition> tasks) {
        if (tasks.isEmpty()) {
            return;
        }
        jdbcTemplate.batchUpdate("""
                INSERT INTO workflow_task_definitions (
                    id, workflow_definition_id, task_key, task_type, default_payload,
                    max_attempts, base_delay_ms, max_delay_ms, timeout_ms
                )
                VALUES (?, ?, ?, ?, CAST(? AS jsonb), ?, ?, ?, ?)
                """,
                new BatchPreparedStatementSetter() {
                    @Override
                    public void setValues(PreparedStatement ps, int i) throws SQLException {
                        TaskDefinition task = tasks.get(i);
                        ps.setObject(1, task.id());
                        ps.setObject(2, task.workflowDefinitionId());
                        ps.setString(3, task.taskKey());
                        ps.setString(4, task.taskType());
                        ps.setString(5, task.defaultPayloadJson());
                        ps.setInt(6, task.maxAttempts());
                        ps.setLong(7, task.baseDelayMs());
                        ps.setLong(8, task.maxDelayMs());
                        ps.setLong(9, task.timeoutMs());
                    }

                    @Override
                    public int getBatchSize() {
                        return tasks.size();
                    }
                });
    }

    public void insertTaskDependencies(List<TaskDependencyEdge> edges) {
        if (edges.isEmpty()) {
            return;
        }
        jdbcTemplate.batchUpdate("""
                INSERT INTO workflow_task_dependencies (workflow_definition_id, parent_task_key, child_task_key)
                VALUES (?, ?, ?)
                """,
                new BatchPreparedStatementSetter() {
                    @Override
                    public void setValues(PreparedStatement ps, int i) throws SQLException {
                        TaskDependencyEdge edge = edges.get(i);
                        ps.setObject(1, edge.workflowDefinitionId());
                        ps.setString(2, edge.parentTaskKey());
                        ps.setString(3, edge.childTaskKey());
                    }

                    @Override
                    public int getBatchSize() {
                        return edges.size();
                    }
                });
    }

    private WorkflowDefinition hydrate(WorkflowDefinitionHeader header) {
        List<TaskDefinition> tasks = findTaskDefinitions(header.id());
        List<TaskDependencyEdge> deps = findDependencies(header.id());
        return new WorkflowDefinition(
                header.id(),
                header.name(),
                header.version(),
                header.description(),
                header.definitionJson(),
                header.checksum(),
                header.createdAt(),
                tasks,
                deps
        );
    }

    private record WorkflowDefinitionHeader(
            UUID id,
            String name,
            int version,
            String description,
            String definitionJson,
            String checksum,
            OffsetDateTime createdAt
    ) {
    }
}
