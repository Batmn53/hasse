package com.hasse.server;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.hasse.server.api.dto.CreateWorkflowRequest;
import com.hasse.server.api.dto.CreateWorkflowRequest.TaskSpec;
import com.hasse.server.api.dto.SubmitWorkflowRunRequest;
import com.hasse.server.service.WorkflowDefinitionService;
import com.hasse.server.service.WorkflowRunService;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;

@SpringBootTest
class SchemaConstraintIntegrationTest extends IntegrationTestBase {

    @Autowired
    private JdbcClient jdbcClient;

    @Autowired
    private WorkflowDefinitionService definitionService;

    @Autowired
    private WorkflowRunService runService;

    @Autowired
    private StringRedisTemplate redisTemplate;

    @Test
    void flywayV1AppliedAndRedisPingSucceeds() {
        Integer appliedMigrations = jdbcClient.sql(
                        "SELECT COUNT(*) FROM flyway_schema_history WHERE version = '1' AND success = TRUE")
                .query(Integer.class)
                .single();
        assertThat(appliedMigrations).isEqualTo(1);

        String pong = redisTemplate.getConnectionFactory().getConnection().ping();
        assertThat(pong).isEqualTo("PONG");
    }

    @Test
    void enforcesTaskAndRunCheckConstraintsAndCrossRunCompositeForeignKeys() {
        String wfName = "schema-check-" + UUID.randomUUID();
        definitionService.register(new CreateWorkflowRequest(
                wfName,
                "Constraint verification DAG",
                List.of(
                        new TaskSpec("parent", "noop", null, List.of(), null, null),
                        new TaskSpec("child", "noop", null, List.of("parent"), null, null)
                )
        ));

        var runA = runService.submitRun(new SubmitWorkflowRunRequest(wfName, 1, null, null), null);
        var runB = runService.submitRun(new SubmitWorkflowRunRequest(wfName, 1, null, null), null);

        UUID runAParentId = runA.tasks().stream()
                .filter(t -> t.taskKey().equals("parent")).findFirst().orElseThrow().id();
        UUID runAChildId = runA.tasks().stream()
                .filter(t -> t.taskKey().equals("child")).findFirst().orElseThrow().id();
        UUID runBChildId = runB.tasks().stream()
                .filter(t -> t.taskKey().equals("child")).findFirst().orElseThrow().id();

        // 1. BLOCKED task cannot have pending_deps = 0
        assertThatThrownBy(() -> jdbcClient.sql("UPDATE task_instances SET pending_deps = 0 WHERE id = :id")
                .param("id", runAChildId)
                .update())
                .isInstanceOf(DataIntegrityViolationException.class);

        // 2. READY task cannot have pending_deps > 0
        assertThatThrownBy(() -> jdbcClient.sql("UPDATE task_instances SET pending_deps = 1 WHERE id = :id")
                .param("id", runAParentId)
                .update())
                .isInstanceOf(DataIntegrityViolationException.class);

        // 3. RUNNING task cannot have lease_expires_at > attempt_deadline_at
        assertThatThrownBy(() -> jdbcClient.sql("""
                UPDATE task_instances
                SET state = 'RUNNING',
                    lease_owner = 'w-1',
                    fencing_token = 1,
                    attempt_count = 1,
                    attempt_deadline_at = statement_timestamp() + interval '5 seconds',
                    lease_expires_at = statement_timestamp() + interval '10 seconds'
                WHERE id = :id
                """)
                .param("id", runAParentId)
                .update())
                .isInstanceOf(DataIntegrityViolationException.class);

        // 4. RETRY_WAIT requires non-null next_retry_at
        assertThatThrownBy(() -> jdbcClient.sql("""
                UPDATE task_instances
                SET state = 'RETRY_WAIT', next_retry_at = NULL
                WHERE id = :id
                """)
                .param("id", runAParentId)
                .update())
                .isInstanceOf(DataIntegrityViolationException.class);

        // 5. workflow_runs partition-of-unity check rejects inconsistent counts
        assertThatThrownBy(() -> jdbcClient.sql("""
                UPDATE workflow_runs
                SET non_terminal_task_count = total_task_count - 1
                WHERE id = :id
                """)
                .param("id", runA.run().id())
                .update())
                .isInstanceOf(DataIntegrityViolationException.class);

        // 6. Composite FK on task_instance_dependencies blocks cross-run edges
        assertThatThrownBy(() -> jdbcClient.sql("""
                INSERT INTO task_instance_dependencies (workflow_run_id, parent_task_id, child_task_id, satisfied)
                VALUES (:runId, :parentId, :childId, FALSE)
                """)
                .param("runId", runA.run().id())
                .param("parentId", runAParentId)
                .param("childId", runBChildId)
                .update())
                .isInstanceOf(DataIntegrityViolationException.class);
    }
}
