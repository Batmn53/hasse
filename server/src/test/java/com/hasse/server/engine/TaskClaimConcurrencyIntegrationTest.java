package com.hasse.server.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.hasse.server.IntegrationTestBase;
import com.hasse.server.api.dto.CreateWorkflowRequest;
import com.hasse.server.api.dto.CreateWorkflowRequest.TaskSpec;
import com.hasse.server.api.dto.SubmitWorkflowRunRequest;
import com.hasse.server.domain.AttemptStatus;
import com.hasse.server.domain.TaskAttempt;
import com.hasse.server.domain.TaskState;
import com.hasse.server.service.WorkflowDefinitionService;
import com.hasse.server.service.WorkflowRunService;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Collectors;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;

@SpringBootTest
class TaskClaimConcurrencyIntegrationTest extends IntegrationTestBase {

    @Autowired
    private WorkflowDefinitionService definitionService;

    @Autowired
    private WorkflowRunService runService;

    @Autowired
    private TaskExecutionService executionService;

    @Autowired
    private DeadlockRetryExecutor deadlockRetryExecutor;

    @Autowired
    private JdbcClient jdbcClient;

    @BeforeEach
    void resetDeadlockCounter() {
        deadlockRetryExecutor.resetDeadlockCountForTesting();
    }

    @Test
    void rejectsEmptyOrBlankSupportedTaskTypes() {
        assertThatThrownBy(() -> executionService.claimTasks("worker-1", List.of(), 5))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("supportedTaskTypes");

        assertThatThrownBy(() -> executionService.claimTasks("worker-1", List.of("  ", ""), 5))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("supportedTaskTypes");
    }

    @Test
    void concurrentClaimersAcquireDistinctTasksWithAtomicTaskAttemptCreation() throws Exception {
        String wfName = "fanout-claim-" + UUID.randomUUID();
        int taskCount = 50;
        List<TaskSpec> specs = new ArrayList<>(taskCount);
        for (int i = 0; i < taskCount; i++) {
            specs.add(new TaskSpec("task-" + i, "claim-test-type-" + wfName, null, List.of(), null, 30_000L));
        }
        definitionService.register(new CreateWorkflowRequest(wfName, "50 parallel tasks", specs));
        var run = runService.submitRun(new SubmitWorkflowRunRequest(wfName, 1, null, null), null);
        String uniqueType = "claim-test-type-" + wfName;

        int workerThreads = 16;
        CountDownLatch ready = new CountDownLatch(workerThreads);
        CountDownLatch start = new CountDownLatch(1);
        List<ClaimedTask> allClaimed = Collections.synchronizedList(new ArrayList<>());

        try (ExecutorService pool = Executors.newFixedThreadPool(workerThreads)) {
            List<Future<?>> futures = new ArrayList<>();
            for (int w = 0; w < workerThreads; w++) {
                final String workerId = "worker-" + w;
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    start.await();
                    while (true) {
                        List<ClaimedTask> batch = executionService.claimTasks(workerId, List.of(uniqueType), 4);
                        if (batch.isEmpty()) {
                            break;
                        }
                        allClaimed.addAll(batch);
                    }
                    return null;
                }));
            }
            ready.await();
            start.countDown();
            for (Future<?> f : futures) {
                f.get();
            }
        }

        assertThat(allClaimed).hasSize(taskCount);
        Set<UUID> claimedTaskIds = allClaimed.stream().map(ClaimedTask::taskId).collect(Collectors.toSet());
        assertThat(claimedTaskIds).hasSize(taskCount);
        assertThat(allClaimed).allSatisfy(c -> {
            assertThat(c.attemptNumber()).isEqualTo(1);
            assertThat(c.fencingToken()).isEqualTo(1L);
            assertThat(c.attemptId()).isNotNull();
            assertThat(c.leaseExpiresAt()).isBeforeOrEqualTo(c.attemptDeadlineAt());
        });

        Integer runningTasksInDb = jdbcClient.sql(
                        "SELECT COUNT(*) FROM task_instances WHERE workflow_run_id = :runId AND state = 'RUNNING'")
                .param("runId", run.run().id())
                .query(Integer.class)
                .single();
        assertThat(runningTasksInDb).isEqualTo(taskCount);

        List<TaskAttempt> attempts = jdbcClient.sql("""
                SELECT id, task_instance_id, workflow_run_id, attempt_number, fencing_token,
                       worker_id, status, retryable, error_code, error_message,
                       error_details::text AS error_details, scheduled_delay_ms, started_at, finished_at
                FROM task_attempts
                WHERE workflow_run_id = :runId
                """)
                .param("runId", run.run().id())
                .query((rs, rowNum) -> new TaskAttempt(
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
                        rs.getObject("started_at", java.time.OffsetDateTime.class),
                        rs.getObject("finished_at", java.time.OffsetDateTime.class)
                ))
                .list();

        assertThat(attempts).hasSize(taskCount);
        assertThat(attempts).allSatisfy(a -> {
            assertThat(a.status()).isEqualTo(AttemptStatus.RUNNING);
            assertThat(a.attemptNumber()).isEqualTo(1);
            assertThat(a.fencingToken()).isEqualTo(1L);
            assertThat(a.finishedAt()).isNull();
        });
        assertThat(deadlockRetryExecutor.deadlockCount()).isZero();
    }

    @Test
    void enforcesTaskTypeRoutingAndCapsLeaseAtShortTimeout() {
        String suffix = UUID.randomUUID().toString();
        String gpuType = "gpu-" + suffix;
        String cpuType = "cpu-" + suffix;

        String wfName = "routing-cap-" + suffix;
        definitionService.register(new CreateWorkflowRequest(
                wfName,
                "Routing and timeout cap",
                List.of(
                        new TaskSpec("gpu-job", gpuType, null, List.of(), null, 1_500L),
                        new TaskSpec("cpu-job", cpuType, null, List.of(), null, 30_000L)
                )
        ));
        var run = runService.submitRun(new SubmitWorkflowRunRequest(wfName, 1, null, null), null);

        List<ClaimedTask> gpuClaims = executionService.claimTasks("gpu-worker", List.of(gpuType), 10);
        assertThat(gpuClaims).hasSize(1);
        ClaimedTask gpuTask = gpuClaims.getFirst();
        assertThat(gpuTask.taskKey()).isEqualTo("gpu-job");
        assertThat(gpuTask.leaseExpiresAt()).isEqualTo(gpuTask.attemptDeadlineAt());

        var cpuRowState = runService.getRun(run.run().id()).tasks().stream()
                .filter(t -> t.taskKey().equals("cpu-job"))
                .findFirst()
                .orElseThrow();
        assertThat(cpuRowState.state()).isEqualTo(TaskState.READY);

        List<ClaimedTask> cpuClaims = executionService.claimTasks("cpu-worker", List.of(cpuType), 10);
        assertThat(cpuClaims).hasSize(1);
        assertThat(cpuClaims.getFirst().taskKey()).isEqualTo("cpu-job");
        assertThat(cpuClaims.getFirst().leaseExpiresAt()).isBefore(cpuClaims.getFirst().attemptDeadlineAt());
        assertThat(deadlockRetryExecutor.deadlockCount()).isZero();
    }
}
