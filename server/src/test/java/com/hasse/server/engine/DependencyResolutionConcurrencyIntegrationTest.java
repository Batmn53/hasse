package com.hasse.server.engine;

import static org.assertj.core.api.Assertions.assertThat;

import com.hasse.server.IntegrationTestBase;
import com.hasse.server.api.dto.CreateWorkflowRequest;
import com.hasse.server.api.dto.CreateWorkflowRequest.RetryPolicySpec;
import com.hasse.server.api.dto.CreateWorkflowRequest.TaskSpec;
import com.hasse.server.api.dto.SubmitWorkflowRunRequest;
import com.hasse.server.domain.RunState;
import com.hasse.server.domain.TaskInstance;
import com.hasse.server.domain.TaskState;
import com.hasse.server.domain.WorkflowRun;
import com.hasse.server.service.WorkflowDefinitionService;
import com.hasse.server.service.WorkflowRunService;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import tools.jackson.databind.ObjectMapper;

@SpringBootTest
class DependencyResolutionConcurrencyIntegrationTest extends IntegrationTestBase {

    @Autowired
    private WorkflowDefinitionService definitionService;

    @Autowired
    private WorkflowRunService runService;

    @Autowired
    private TaskExecutionService executionService;

    @Autowired
    private DeadlockRetryExecutor deadlockRetryExecutor;

    @Autowired
    private DataSource dataSource;

    @Autowired
    private JdbcClient jdbcClient;

    @Autowired
    private ObjectMapper objectMapper;

    @BeforeEach
    void resetDeadlockCounter() {
        deadlockRetryExecutor.resetDeadlockCountForTesting();
    }

    @Test
    void simultaneousSixteenParentCompletionsResolveSingleFanInChildExactlyOnce() throws Exception {
        String suffix = UUID.randomUUID().toString();
        String type = "fanin-" + suffix;
        int parentCount = 16;

        List<TaskSpec> tasks = new ArrayList<>(parentCount + 1);
        List<String> parentKeys = new ArrayList<>(parentCount);
        for (int i = 0; i < parentCount; i++) {
            String key = "p-" + i;
            parentKeys.add(key);
            tasks.add(new TaskSpec(key, type, null, List.of(), null, 30_000L));
        }
        tasks.add(new TaskSpec("join", type, null, parentKeys, null, 30_000L));

        String wfName = "wide-fanin-" + suffix;
        definitionService.register(new CreateWorkflowRequest(wfName, "16-way fan-in", tasks));
        var run = runService.submitRun(new SubmitWorkflowRunRequest(wfName, 1, null, null), null);

        List<ClaimedTask> claimed = executionService.claimTasks("w-fanin", List.of(type), 20);
        assertThat(claimed).hasSize(parentCount);

        CountDownLatch ready = new CountDownLatch(parentCount);
        CountDownLatch start = new CountDownLatch(1);
        List<CompletionResult.Applied> appliedResults = new ArrayList<>();

        try (ExecutorService pool = Executors.newFixedThreadPool(parentCount)) {
            List<Future<CompletionResult>> futures = new ArrayList<>();
            for (ClaimedTask task : claimed) {
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    start.await();
                    return executionService.completeTask(
                            task.taskId(),
                            task.leaseOwner(),
                            task.fencingToken(),
                            objectMapper.createObjectNode().put("parent", task.taskKey())
                    );
                }));
            }
            ready.await();
            start.countDown();
            for (Future<CompletionResult> f : futures) {
                CompletionResult r = f.get();
                assertThat(r).isInstanceOf(CompletionResult.Applied.class);
                appliedResults.add((CompletionResult.Applied) r);
            }
        }

        // Only the final parent completion unblocks 'join'
        long unlockCount = appliedResults.stream()
                .filter(a -> !a.newlyReadyChildIds().isEmpty())
                .count();
        assertThat(unlockCount).isEqualTo(1L);

        var runDetails = runService.getRun(run.run().id());
        assertThat(runDetails.run().state()).isEqualTo(RunState.RUNNING);
        assertThat(runDetails.run().nonTerminalTaskCount()).isEqualTo(1);
        assertThat(runDetails.run().succeededTaskCount()).isEqualTo(parentCount);

        TaskInstance joinTask = runDetails.tasks().stream()
                .filter(t -> t.taskKey().equals("join"))
                .findFirst()
                .orElseThrow();
        assertThat(joinTask.state()).isEqualTo(TaskState.READY);
        assertThat(joinTask.pendingDeps()).isZero();
        assertThat(joinTask.readyAt()).isNotNull();

        Integer unsatisfiedEdges = jdbcClient.sql(
                        "SELECT COUNT(*) FROM task_instance_dependencies WHERE workflow_run_id = :runId AND NOT satisfied")
                .param("runId", run.run().id())
                .query(Integer.class)
                .single();
        assertThat(unsatisfiedEdges).isZero();
        assertThat(deadlockRetryExecutor.deadlockCount()).isZero();
    }

    @Test
    void bipartiteSharedChildrenCompleteConcurrentlyWithZeroDeadlocks() throws Exception {
        String suffix = UUID.randomUUID().toString();
        String type = "bipartite-" + suffix;
        int parents = 8;
        int children = 4;

        List<TaskSpec> tasks = new ArrayList<>(parents + children);
        List<String> parentKeys = new ArrayList<>(parents);
        for (int p = 0; p < parents; p++) {
            String key = "parent-" + p;
            parentKeys.add(key);
            tasks.add(new TaskSpec(key, type, null, List.of(), null, 30_000L));
        }
        // Reverse dependency listing order across children to stress lock ordering
        for (int c = 0; c < children; c++) {
            List<String> deps = new ArrayList<>(parentKeys);
            if (c % 2 == 1) {
                java.util.Collections.reverse(deps);
            }
            tasks.add(new TaskSpec("child-" + c, type, null, deps, null, 30_000L));
        }

        String wfName = "bipartite-" + suffix;
        definitionService.register(new CreateWorkflowRequest(wfName, "8x4 bipartite", tasks));
        var run = runService.submitRun(new SubmitWorkflowRunRequest(wfName, 1, null, null), null);

        List<ClaimedTask> claimed = executionService.claimTasks("w-bip", List.of(type), 20);
        assertThat(claimed).hasSize(parents);

        CountDownLatch ready = new CountDownLatch(parents);
        CountDownLatch start = new CountDownLatch(1);
        try (ExecutorService pool = Executors.newFixedThreadPool(parents)) {
            List<Future<CompletionResult>> futures = new ArrayList<>();
            for (ClaimedTask task : claimed) {
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    start.await();
                    return executionService.completeTask(task.taskId(), task.leaseOwner(), task.fencingToken(), null);
                }));
            }
            ready.await();
            start.countDown();
            for (Future<CompletionResult> f : futures) {
                assertThat(f.get()).isInstanceOf(CompletionResult.Applied.class);
            }
        }

        var details = runService.getRun(run.run().id());
        assertThat(details.run().state()).isEqualTo(RunState.RUNNING);
        assertThat(details.run().succeededTaskCount()).isEqualTo(parents);
        assertThat(details.run().nonTerminalTaskCount()).isEqualTo(children);
        for (int c = 0; c < children; c++) {
            String childKey = "child-" + c;
            TaskInstance child = details.tasks().stream()
                    .filter(t -> t.taskKey().equals(childKey))
                    .findFirst()
                    .orElseThrow();
            assertThat(child.state()).isEqualTo(TaskState.READY);
            assertThat(child.pendingDeps()).isZero();
        }
        assertThat(deadlockRetryExecutor.deadlockCount()).isZero();
    }

    @Test
    void parallelLeafTasksReachSucceededOnceAndConcurrentSuccessPlusDeadAlwaysEndsFailedInBothOrders()
            throws Exception {
        // 1. Two parallel leaves both succeed simultaneously -> SUCCEEDED
        String s1 = UUID.randomUUID().toString();
        String type1 = "leaf-ok-" + s1;
        definitionService.register(new CreateWorkflowRequest(
                "parallel-ok-" + s1,
                null,
                List.of(
                        new TaskSpec("a", type1, null, List.of(), null, 30_000L),
                        new TaskSpec("b", type1, null, List.of(), null, 30_000L)
                )
        ));
        var okRun = runService.submitRun(new SubmitWorkflowRunRequest("parallel-ok-" + s1, 1, null, null), null);
        List<ClaimedTask> okClaims = executionService.claimTasks("w-ok", List.of(type1), 10);
        assertThat(okClaims).hasSize(2);

        CountDownLatch okReady = new CountDownLatch(2);
        CountDownLatch okStart = new CountDownLatch(1);
        try (ExecutorService pool = Executors.newFixedThreadPool(2)) {
            Future<CompletionResult> f1 = pool.submit(() -> {
                okReady.countDown();
                okStart.await();
                return executionService.completeTask(okClaims.get(0).taskId(), "w-ok", okClaims.get(0).fencingToken(), null);
            });
            Future<CompletionResult> f2 = pool.submit(() -> {
                okReady.countDown();
                okStart.await();
                return executionService.completeTask(okClaims.get(1).taskId(), "w-ok", okClaims.get(1).fencingToken(), null);
            });
            okReady.await();
            okStart.countDown();
            assertThat(f1.get()).isInstanceOf(CompletionResult.Applied.class);
            assertThat(f2.get()).isInstanceOf(CompletionResult.Applied.class);
        }

        WorkflowRun finalOkRun = runService.getRun(okRun.run().id()).run();
        assertThat(finalOkRun.state()).isEqualTo(RunState.SUCCEEDED);
        assertThat(finalOkRun.succeededTaskCount()).isEqualTo(2);
        assertThat(finalOkRun.nonTerminalTaskCount()).isZero();
        assertThat(finalOkRun.completedAt()).isNotNull();

        // 2. Deterministic Order A: completeTask(T1) transaction is already open when failTask(T2 -> DEAD) commits;
        //    completeTask(T1) then unblocks and finalizes the run -> MUST end FAILED.
        verifySuccessPlusDeadOrder(true);

        // 3. Deterministic Order B: failTask(T2 -> DEAD) transaction is already open when completeTask(T1) commits;
        //    failTask(T2) then unblocks and finalizes the run -> MUST end FAILED.
        verifySuccessPlusDeadOrder(false);

        // 4. 20 concurrent barrier trials of SUCCEEDED vs DEAD racing on the same run
        for (int trial = 0; trial < 20; trial++) {
            String ts = UUID.randomUUID().toString();
            String type = "race-sd-" + ts;
            definitionService.register(new CreateWorkflowRequest(
                    "race-sd-" + ts,
                    null,
                    List.of(
                            new TaskSpec("win", type, null, List.of(), new RetryPolicySpec(1, 100L, 100L), 30_000L),
                            new TaskSpec("die", type, null, List.of(), new RetryPolicySpec(1, 100L, 100L), 30_000L)
                    )
            ));
            var run = runService.submitRun(new SubmitWorkflowRunRequest("race-sd-" + ts, 1, null, null), null);
            Map<String, ClaimedTask> claimsByKey = executionService.claimTasks("w-race", List.of(type), 10)
                    .stream().collect(Collectors.toMap(ClaimedTask::taskKey, c -> c));
            ClaimedTask win = claimsByKey.get("win");
            ClaimedTask die = claimsByKey.get("die");

            CountDownLatch ready = new CountDownLatch(2);
            CountDownLatch start = new CountDownLatch(1);
            try (ExecutorService pool = Executors.newFixedThreadPool(2)) {
                Future<CompletionResult> fw = pool.submit(() -> {
                    ready.countDown();
                    start.await();
                    return executionService.completeTask(win.taskId(), "w-race", win.fencingToken(), null);
                });
                Future<FailureResult> fd = pool.submit(() -> {
                    ready.countDown();
                    start.await();
                    return executionService.failTask(die.taskId(), "w-race", die.fencingToken(), false, "BOOM", "fatal", null);
                });
                ready.await();
                start.countDown();
                assertThat(fw.get()).isInstanceOf(CompletionResult.Applied.class);
                assertThat(fd.get()).isInstanceOf(FailureResult.DeadLettered.class);
            }

            WorkflowRun settled = runService.getRun(run.run().id()).run();
            assertThat(settled.state()).isEqualTo(RunState.FAILED);
            assertThat(settled.nonTerminalTaskCount()).isZero();
            assertThat(settled.succeededTaskCount()).isEqualTo(1);
            assertThat(settled.deadTaskCount()).isEqualTo(1);
            assertThat(settled.completedAt()).isNotNull();
        }
        assertThat(deadlockRetryExecutor.deadlockCount()).isZero();
    }

    private void verifySuccessPlusDeadOrder(boolean successStartsFirst) throws Exception {
        String s = UUID.randomUUID().toString();
        String type = "det-sd-" + s;
        definitionService.register(new CreateWorkflowRequest(
                "det-sd-" + s,
                null,
                List.of(
                        new TaskSpec("succ", type, null, List.of(), new RetryPolicySpec(1, 100L, 100L), 30_000L),
                        new TaskSpec("dead", type, null, List.of(), new RetryPolicySpec(1, 100L, 100L), 30_000L)
                )
        ));
        var run = runService.submitRun(new SubmitWorkflowRunRequest("det-sd-" + s, 1, null, null), null);
        Map<String, ClaimedTask> claims = executionService.claimTasks("w-det", List.of(type), 10)
                .stream().collect(Collectors.toMap(ClaimedTask::taskKey, c -> c));
        ClaimedTask succ = claims.get("succ");
        ClaimedTask dead = claims.get("dead");

        UUID blockedTaskId = successStartsFirst ? succ.taskId() : dead.taskId();

        try (Connection blockerConn = dataSource.getConnection()) {
            blockerConn.setAutoCommit(false);
            try (PreparedStatement ps = blockerConn.prepareStatement(
                    "SELECT id FROM task_instances WHERE id = ? FOR UPDATE")) {
                ps.setObject(1, blockedTaskId);
                ps.executeQuery().close();
            }

            try (ExecutorService pool = Executors.newSingleThreadExecutor()) {
                Future<?> blockedTxFuture = pool.submit(() -> {
                    if (successStartsFirst) {
                        return executionService.completeTask(succ.taskId(), "w-det", succ.fencingToken(), null);
                    }
                    return executionService.failTask(
                            dead.taskId(), "w-det", dead.fencingToken(), false, "FATAL", "fatal error", null);
                });

                // Give blocked thread time to BEGIN its transaction, acquire its snapshot, and wait on the row lock
                waitForBlockedLockInPgStat(blockedTaskId);

                // Now execute & commit the OTHER task completely while the blocked transaction is still open
                if (successStartsFirst) {
                    FailureResult deadRes = executionService.failTask(
                            dead.taskId(), "w-det", dead.fencingToken(), false, "FATAL", "fatal error", null);
                    assertThat(deadRes).isInstanceOf(FailureResult.DeadLettered.class);
                    assertThat(((FailureResult.DeadLettered) deadRes).resultingRunState()).isEqualTo(RunState.RUNNING);
                } else {
                    CompletionResult succRes = executionService.completeTask(
                            succ.taskId(), "w-det", succ.fencingToken(), null);
                    assertThat(succRes).isInstanceOf(CompletionResult.Applied.class);
                    assertThat(((CompletionResult.Applied) succRes).resultingRunState()).isEqualTo(RunState.RUNNING);
                }

                // Release row lock so the waiting transaction unblocks and finalizes the run
                blockerConn.commit();
                Object unblockedResult = blockedTxFuture.get(10, TimeUnit.SECONDS);
                if (successStartsFirst) {
                    assertThat(((CompletionResult.Applied) unblockedResult).resultingRunState())
                            .isEqualTo(RunState.FAILED);
                } else {
                    assertThat(((FailureResult.DeadLettered) unblockedResult).resultingRunState())
                            .isEqualTo(RunState.FAILED);
                }
            }
        }

        WorkflowRun finalRun = runService.getRun(run.run().id()).run();
        assertThat(finalRun.state()).isEqualTo(RunState.FAILED);
        assertThat(finalRun.succeededTaskCount()).isEqualTo(1);
        assertThat(finalRun.deadTaskCount()).isEqualTo(1);
        assertThat(finalRun.nonTerminalTaskCount()).isZero();
        assertThat(finalRun.completedAt()).isNotNull();
    }

    private void waitForBlockedLockInPgStat(UUID taskId) throws InterruptedException {
        for (int i = 0; i < 50; i++) {
            Integer waiting = jdbcClient.sql("""
                    SELECT COUNT(*)
                    FROM pg_stat_activity
                    WHERE state = 'active'
                      AND wait_event_type = 'Lock'
                      AND query LIKE '%task_instances%'
                    """)
                    .query(Integer.class)
                    .single();
            if (waiting != null && waiting > 0) {
                return;
            }
            Thread.sleep(20);
        }
        throw new IllegalStateException("Timed out waiting for transaction to block on task " + taskId);
    }
}
