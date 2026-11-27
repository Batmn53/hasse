package com.hasse.server.engine;

import static org.assertj.core.api.Assertions.assertThat;

import com.hasse.server.IntegrationTestBase;
import com.hasse.server.api.dto.CreateWorkflowRequest;
import com.hasse.server.api.dto.CreateWorkflowRequest.RetryPolicySpec;
import com.hasse.server.api.dto.CreateWorkflowRequest.TaskSpec;
import com.hasse.server.api.dto.SubmitWorkflowRunRequest;
import com.hasse.server.api.dto.WorkflowRunResponse;
import com.hasse.server.domain.CancelReason;
import com.hasse.server.domain.RunState;
import com.hasse.server.domain.TaskInstance;
import com.hasse.server.domain.TaskState;
import com.hasse.server.service.WorkflowDefinitionService;
import com.hasse.server.service.WorkflowRunService;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.Map;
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
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.simple.JdbcClient;
import tools.jackson.databind.ObjectMapper;

@SpringBootTest(webEnvironment = WebEnvironment.RANDOM_PORT)
class StateMachineAndCancellationRaceIntegrationTest extends IntegrationTestBase {

    @LocalServerPort
    private int port;

    @Autowired
    private WorkflowDefinitionService definitionService;

    @Autowired
    private WorkflowRunService runService;

    @Autowired
    private TaskExecutionService executionService;

    @Autowired
    private WorkflowCancellationService cancellationService;

    @Autowired
    private DeadlockRetryExecutor deadlockRetryExecutor;

    @Autowired
    private JdbcClient jdbcClient;

    @Autowired
    private ObjectMapper objectMapper;

    private final HttpClient http = HttpClient.newHttpClient();

    @BeforeEach
    void resetDeadlockCounter() {
        deadlockRetryExecutor.resetDeadlockCountForTesting();
    }

    @Test
    void duplicateOperationsCheckTaskAttemptsAndRejectCrossOperationRetriesEvenAfterRetryPromotion() {
        String s = UUID.randomUUID().toString();
        String type = "dup-check-" + s;
        definitionService.register(new CreateWorkflowRequest(
                "dup-check-" + s,
                null,
                List.of(
                        new TaskSpec("t-succ", type, null, List.of(), new RetryPolicySpec(3, 100L, 1000L), 30_000L),
                        new TaskSpec("t-fail", type, null, List.of(), new RetryPolicySpec(3, 100L, 1000L), 30_000L),
                        new TaskSpec("t-anchor", type, null, List.of(), null, 30_000L)
                )
        ));
        var run = runService.submitRun(new SubmitWorkflowRunRequest("dup-check-" + s, 1, null, null), null);
        Map<String, ClaimedTask> claims = executionService.claimTasks("w-1", List.of(type), 10)
                .stream().collect(Collectors.toMap(ClaimedTask::taskKey, c -> c));

        ClaimedTask succClaim = claims.get("t-succ");
        ClaimedTask failClaim = claims.get("t-fail");
        var outPayload = objectMapper.createObjectNode().put("ok", true);

        // 1. Complete t-succ, then retry completeTask with identical output -> DuplicateAcknowledged
        assertThat(executionService.completeTask(succClaim.taskId(), "w-1", succClaim.fencingToken(), outPayload))
                .isInstanceOf(CompletionResult.Applied.class);
        assertThat(executionService.completeTask(succClaim.taskId(), "w-1", succClaim.fencingToken(), outPayload))
                .isInstanceOf(CompletionResult.DuplicateAcknowledged.class);

        // 2. Retry completeTask with different output -> Rejected(CONFLICTING_DUPLICATE_OPERATION)
        CompletionResult diffOutput = executionService.completeTask(
                succClaim.taskId(), "w-1", succClaim.fencingToken(), objectMapper.createObjectNode().put("ok", false));
        assertThat(diffOutput).isInstanceOf(CompletionResult.Rejected.class);
        assertThat(((CompletionResult.Rejected) diffOutput).reason())
                .isEqualTo(RejectionReason.CONFLICTING_DUPLICATE_OPERATION);

        // 3. Call failTask with t-succ's token AFTER it succeeded -> Rejected(CONFLICTING_DUPLICATE_OPERATION)
        FailureResult failAfterSucc = executionService.failTask(
                succClaim.taskId(), "w-1", succClaim.fencingToken(), true, "ERR", "late fail", null);
        assertThat(failAfterSucc).isInstanceOf(FailureResult.Rejected.class);
        assertThat(((FailureResult.Rejected) failAfterSucc).reason())
                .isEqualTo(RejectionReason.CONFLICTING_DUPLICATE_OPERATION);

        // 4. Fail t-fail with retryable=true, errorCode="NET_ERR" -> RetryScheduled
        FailureResult firstFail = executionService.failTask(
                failClaim.taskId(), "w-1", failClaim.fencingToken(), true, "NET_ERR", "timeout", null);
        assertThat(firstFail).isInstanceOf(FailureResult.RetryScheduled.class);

        // 5. Calling completeTask with token=1 AFTER failTask -> Rejected(CONFLICTING_DUPLICATE_OPERATION)
        CompletionResult compAfterFail = executionService.completeTask(
                failClaim.taskId(), "w-1", failClaim.fencingToken(), outPayload);
        assertThat(compAfterFail).isInstanceOf(CompletionResult.Rejected.class);
        assertThat(((CompletionResult.Rejected) compAfterFail).reason())
                .isEqualTo(RejectionReason.CONFLICTING_DUPLICATE_OPERATION);

        // 6. Calling failTask with retryable=false (different parameters!) -> Rejected(CONFLICTING_DUPLICATE_OPERATION)
        FailureResult mismatchFail = executionService.failTask(
                failClaim.taskId(), "w-1", failClaim.fencingToken(), false, "NET_ERR", "timeout", null);
        assertThat(mismatchFail).isInstanceOf(FailureResult.Rejected.class);
        assertThat(((FailureResult.Rejected) mismatchFail).reason())
                .isEqualTo(RejectionReason.CONFLICTING_DUPLICATE_OPERATION);

        // 7. Deterministically expire retry wait time in PG and promote RETRY_WAIT -> READY
        jdbcClient.sql("""
                UPDATE task_instances
                SET next_retry_at = statement_timestamp() - interval '1 second'
                WHERE id = :id
                """)
                .param("id", failClaim.taskId())
                .update();
        List<UUID> promoted = executionService.promoteDueRetries(10);
        assertThat(promoted).contains(failClaim.taskId());

        // 8. Exact duplicate retry of failTask(token=1) arriving AFTER RETRY_WAIT became READY -> DuplicateAcknowledged
        FailureResult lateRetryOnReady = executionService.failTask(
                failClaim.taskId(), "w-1", failClaim.fencingToken(), true, "NET_ERR", "timeout", null);
        assertThat(lateRetryOnReady).isInstanceOf(FailureResult.DuplicateAcknowledged.class);
        assertThat(((FailureResult.DuplicateAcknowledged) lateRetryOnReady).wasRetryScheduled()).isTrue();

        // 9. Claim attempt 2 (token=2), then verify late failTask(token=1) STILL acknowledges without disrupting attempt 2!
        List<ClaimedTask> attempt2Claims = executionService.claimTasks("w-2", List.of(type), 10);
        assertThat(attempt2Claims).extracting(ClaimedTask::taskId).contains(failClaim.taskId());
        ClaimedTask attempt2 = attempt2Claims.stream()
                .filter(c -> c.taskId().equals(failClaim.taskId()))
                .findFirst().orElseThrow();
        assertThat(attempt2.attemptNumber()).isEqualTo(2);
        assertThat(attempt2.fencingToken()).isEqualTo(3L);

        FailureResult lateRetryDuringAttempt2 = executionService.failTask(
                failClaim.taskId(), "w-1", failClaim.fencingToken(), true, "NET_ERR", "timeout", null);
        assertThat(lateRetryDuringAttempt2).isInstanceOf(FailureResult.DuplicateAcknowledged.class);

        // Stale token=1 completeTask is still rejected while attempt 2 (token=3) remains RUNNING!
        CompletionResult staleComplete = executionService.completeTask(
                failClaim.taskId(), "w-1", failClaim.fencingToken(), outPayload);
        assertThat(staleComplete).isInstanceOf(CompletionResult.Rejected.class);

        TaskInstance currentTask = runService.getRun(run.run().id()).tasks().stream()
                .filter(t -> t.id().equals(failClaim.taskId()))
                .findFirst().orElseThrow();
        assertThat(currentTask.state()).isEqualTo(TaskState.RUNNING);
        assertThat(currentTask.fencingToken()).isEqualTo(3L);
        assertThat(currentTask.leaseOwner()).isEqualTo("w-2");
        assertThat(deadlockRetryExecutor.deadlockCount()).isZero();
    }

    @Test
    void deterministicPastTimestampExpiryAndInvalidStateRejections() {
        String s = UUID.randomUUID().toString();
        String type = "expiry-" + s;
        definitionService.register(new CreateWorkflowRequest(
                "expiry-" + s,
                null,
                List.of(
                        new TaskSpec("t-lease", type, null, List.of(), null, 30_000L),
                        new TaskSpec("t-timeout", type, null, List.of(), null, 30_000L),
                        new TaskSpec("t-ready", type, null, List.of(), null, 30_000L),
                        new TaskSpec("t-blocked", type, null, List.of("t-ready"), null, 30_000L)
                )
        ));
        var run = runService.submitRun(new SubmitWorkflowRunRequest("expiry-" + s, 1, null, null), null);
        Map<String, TaskInstance> tasksByKey = run.tasks().stream()
                .collect(Collectors.toMap(TaskInstance::taskKey, t -> t));

        // Reject invalid states (READY and BLOCKED)
        CompletionResult readyComplete = executionService.completeTask(tasksByKey.get("t-ready").id(), "w-1", 1L, null);
        assertThat(((CompletionResult.Rejected) readyComplete).reason()).isEqualTo(RejectionReason.INVALID_TASK_STATE);

        CompletionResult blockedComplete = executionService.completeTask(tasksByKey.get("t-blocked").id(), "w-1", 1L, null);
        assertThat(((CompletionResult.Rejected) blockedComplete).reason()).isEqualTo(RejectionReason.INVALID_TASK_STATE);

        List<ClaimedTask> claims = executionService.claimTasks("w-exp", List.of(type), 2);
        assertThat(claims).hasSize(2);
        ClaimedTask leaseTask = claims.get(0);
        ClaimedTask timeoutTask = claims.get(1);

        // Wrong worker rejected
        CompletionResult wrongWorker = executionService.completeTask(leaseTask.taskId(), "other-worker", leaseTask.fencingToken(), null);
        assertThat(((CompletionResult.Rejected) wrongWorker).reason()).isEqualTo(RejectionReason.WORKER_MISMATCH);

        // Deterministically move lease_expires_at into the past (attempt_deadline_at still future)
        jdbcClient.sql("""
                UPDATE task_instances
                SET lease_expires_at = statement_timestamp() - interval '1 second'
                WHERE id = :id
                """)
                .param("id", leaseTask.taskId())
                .update();

        CompletionResult expiredComp = executionService.completeTask(leaseTask.taskId(), "w-exp", leaseTask.fencingToken(), null);
        assertThat(((CompletionResult.Rejected) expiredComp).reason()).isEqualTo(RejectionReason.LEASE_EXPIRED);

        FailureResult expiredFail = executionService.failTask(
                leaseTask.taskId(), "w-exp", leaseTask.fencingToken(), false, "E", "m", null);
        assertThat(((FailureResult.Rejected) expiredFail).reason()).isEqualTo(RejectionReason.LEASE_EXPIRED);

        // Deterministically move both lease_expires_at and attempt_deadline_at into the past
        jdbcClient.sql("""
                UPDATE task_instances
                SET lease_expires_at = statement_timestamp() - interval '2 seconds',
                    attempt_deadline_at = statement_timestamp() - interval '1 second'
                WHERE id = :id
                """)
                .param("id", timeoutTask.taskId())
                .update();

        CompletionResult timedOutComp = executionService.completeTask(timeoutTask.taskId(), "w-exp", timeoutTask.fencingToken(), null);
        assertThat(((CompletionResult.Rejected) timedOutComp).reason()).isEqualTo(RejectionReason.TASK_TIMED_OUT);
        assertThat(deadlockRetryExecutor.deadlockCount()).isZero();
    }

    @Test
    void deadLetterExhaustionCascadesUpToTransitiveBlockedDescendants() {
        String s = UUID.randomUUID().toString();
        String type = "dlq-" + s;
        definitionService.register(new CreateWorkflowRequest(
                "dlq-cascade-" + s,
                null,
                List.of(
                        new TaskSpec("root", type, null, List.of(), new RetryPolicySpec(2, 10L, 50L), 30_000L),
                        new TaskSpec("child", type, null, List.of("root"), null, 30_000L),
                        new TaskSpec("grandchild", type, null, List.of("child"), null, 30_000L)
                )
        ));
        var run = runService.submitRun(new SubmitWorkflowRunRequest("dlq-cascade-" + s, 1, null, null), null);

        ClaimedTask attempt1 = executionService.claimTasks("w-dlq", List.of(type), 5).getFirst();
        FailureResult retry1 = executionService.failTask(
                attempt1.taskId(), "w-dlq", attempt1.fencingToken(), true, "E1", "first error", null);
        assertThat(retry1).isInstanceOf(FailureResult.RetryScheduled.class);

        jdbcClient.sql("UPDATE task_instances SET next_retry_at = statement_timestamp() - interval '1 second' WHERE id = :id")
                .param("id", attempt1.taskId())
                .update();
        executionService.promoteDueRetries(5);

        ClaimedTask attempt2 = executionService.claimTasks("w-dlq", List.of(type), 5).getFirst();
        assertThat(attempt2.attemptNumber()).isEqualTo(2);

        FailureResult dead = executionService.failTask(
                attempt2.taskId(), "w-dlq", attempt2.fencingToken(), true, "E2", "exhausted", null);
        assertThat(dead).isInstanceOf(FailureResult.DeadLettered.class);
        FailureResult.DeadLettered dl = (FailureResult.DeadLettered) dead;
        assertThat(dl.cancelledDescendantIds()).hasSize(2);
        assertThat(dl.resultingRunState()).isEqualTo(RunState.FAILED);

        var finalDetails = runService.getRun(run.run().id());
        assertThat(finalDetails.run().state()).isEqualTo(RunState.FAILED);
        assertThat(finalDetails.run().deadTaskCount()).isEqualTo(1);
        assertThat(finalDetails.run().cancelledTaskCount()).isEqualTo(2);
        assertThat(finalDetails.run().nonTerminalTaskCount()).isZero();
        for (TaskInstance task : finalDetails.tasks()) {
            if (!task.taskKey().equals("root")) {
                assertThat(task.state()).isEqualTo(TaskState.CANCELLED);
                assertThat(task.cancelReason()).isEqualTo(CancelReason.UPSTREAM_FAILED);
            }
        }

        String snapshot = jdbcClient.sql(
                        "SELECT attempt_history_snapshot::text FROM dead_letter_records WHERE id = :id")
                .param("id", dl.deadLetterId())
                .query(String.class)
                .single();
        assertThat(snapshot).contains("first error").contains("exhausted");

        // Cancelling an already FAILED run must not change it
        var failedBeforeCancel = runService.getRun(run.run().id()).run();
        var afterCancelFailed = cancellationService.cancelRun(run.run().id()).run();
        assertThat(afterCancelFailed.state()).isEqualTo(RunState.FAILED);
        assertThat(afterCancelFailed.completedAt()).isEqualTo(failedBeforeCancel.completedAt());
        assertThat(afterCancelFailed.deadTaskCount()).isEqualTo(1);
        assertThat(afterCancelFailed.cancelledTaskCount()).isEqualTo(2);
        assertThat(deadlockRetryExecutor.deadlockCount()).isZero();
    }

    @Test
    void hardCooperativeCancellationEndpointFencesWorkersDiscardsDlqAndIsIdempotentOnTerminalRuns() throws Exception {
        String s = UUID.randomUUID().toString();
        String type = "cancel-" + s;
        definitionService.register(new CreateWorkflowRequest(
                "cancel-wf-" + s,
                null,
                List.of(
                        new TaskSpec("t-done", type, null, List.of(), null, 30_000L),
                        new TaskSpec("t-dead", type, null, List.of(), new RetryPolicySpec(1, 10L, 10L), 30_000L),
                        new TaskSpec("t-running", type, null, List.of(), null, 30_000L),
                        new TaskSpec("t-retry", type, null, List.of(), new RetryPolicySpec(3, 60_000L, 60_000L), 30_000L),
                        new TaskSpec("t-ready", type, null, List.of("t-done"), null, 30_000L),
                        new TaskSpec("t-blocked", type, null, List.of("t-running"), null, 30_000L)
                )
        ));
        var run = runService.submitRun(new SubmitWorkflowRunRequest("cancel-wf-" + s, 1, null, null), null);
        Map<String, ClaimedTask> claims = executionService.claimTasks("w-can", List.of(type), 10)
                .stream().collect(Collectors.toMap(ClaimedTask::taskKey, c -> c));

        // Transition t-done -> SUCCEEDED (unblocks t-ready -> READY), t-dead -> DEAD, t-retry -> RETRY_WAIT
        executionService.completeTask(claims.get("t-done").taskId(), "w-can", claims.get("t-done").fencingToken(), null);
        executionService.failTask(claims.get("t-dead").taskId(), "w-can", claims.get("t-dead").fencingToken(), false, "ERR", "dead", null);
        executionService.failTask(claims.get("t-retry").taskId(), "w-can", claims.get("t-retry").fencingToken(), true, "RETRY", "wait", null);

        ClaimedTask runningClaim = claims.get("t-running");

        // Cancel via HTTP endpoint POST /api/v1/runs/{runId}/cancel
        HttpResponse<String> cancelResp = postEmpty("/api/v1/runs/" + run.run().id() + "/cancel");
        assertThat(cancelResp.statusCode()).isEqualTo(200);
        WorkflowRunResponse cancelledBody = objectMapper.readValue(cancelResp.body(), WorkflowRunResponse.class);
        assertThat(cancelledBody.state()).isEqualTo(RunState.CANCELLED);
        assertThat(cancelledBody.nonTerminalTaskCount()).isZero();
        assertThat(cancelledBody.succeededTaskCount()).isEqualTo(1);
        assertThat(cancelledBody.deadTaskCount()).isEqualTo(1);
        assertThat(cancelledBody.cancelledTaskCount()).isEqualTo(4);
        assertThat(cancelledBody.completedAt()).isNotNull();

        // Worker attempting late complete/fail with pre-cancel fencing token is immediately blocked
        CompletionResult fencedComplete = executionService.completeTask(
                runningClaim.taskId(), "w-can", runningClaim.fencingToken(), null);
        assertThat(((CompletionResult.Rejected) fencedComplete).reason()).isEqualTo(RejectionReason.TASK_CANCELLED);

        FailureResult fencedFail = executionService.failTask(
                runningClaim.taskId(), "w-can", runningClaim.fencingToken(), true, "X", "Y", null);
        assertThat(((FailureResult.Rejected) fencedFail).reason()).isEqualTo(RejectionReason.TASK_CANCELLED);

        // PENDING DLQ record on cancelled run was marked DISCARDED
        String dlqStatus = jdbcClient.sql(
                        "SELECT status FROM dead_letter_records WHERE workflow_run_id = :runId")
                .param("runId", run.run().id())
                .query(String.class)
                .single();
        assertThat(dlqStatus).isEqualTo("DISCARDED");

        // Re-cancelling an already CANCELLED run is an idempotent no-op
        HttpResponse<String> cancelAgain = postEmpty("/api/v1/runs/" + run.run().id() + "/cancel");
        assertThat(cancelAgain.statusCode()).isEqualTo(200);
        WorkflowRunResponse repeatBody = objectMapper.readValue(cancelAgain.body(), WorkflowRunResponse.class);
        assertThat(repeatBody.state()).isEqualTo(RunState.CANCELLED);
        assertThat(repeatBody.completedAt()).isEqualTo(cancelledBody.completedAt());

        // Cancelling an already SUCCEEDED run does not alter it
        String s2 = UUID.randomUUID().toString();
        definitionService.register(new CreateWorkflowRequest(
                "succ-no-cancel-" + s2, null, List.of(new TaskSpec("only", "t-" + s2, null, List.of(), null, 30_000L))));
        var succRun = runService.submitRun(new SubmitWorkflowRunRequest("succ-no-cancel-" + s2, 1, null, null), null);
        ClaimedTask onlyClaim = executionService.claimTasks("w-only", List.of("t-" + s2), 1).getFirst();
        executionService.completeTask(onlyClaim.taskId(), "w-only", onlyClaim.fencingToken(), null);
        var beforeCancel = runService.getRun(succRun.run().id()).run();

        HttpResponse<String> cancelSucceededResp = postEmpty("/api/v1/runs/" + succRun.run().id() + "/cancel");
        assertThat(cancelSucceededResp.statusCode()).isEqualTo(200);
        WorkflowRunResponse afterCancel = objectMapper.readValue(cancelSucceededResp.body(), WorkflowRunResponse.class);
        assertThat(afterCancel.state()).isEqualTo(RunState.SUCCEEDED);
        assertThat(afterCancel.completedAt()).isEqualTo(beforeCancel.completedAt());
        assertThat(deadlockRetryExecutor.deadlockCount()).isZero();
    }

    @Test
    void concurrentCancellationRacesAgainstCompletionAndFailureWithZeroDeadlocks() throws Exception {
        for (int trial = 0; trial < 25; trial++) {
            String s = UUID.randomUUID().toString();
            String type = "race-cancel-" + s;
            definitionService.register(new CreateWorkflowRequest(
                    "race-cancel-" + s,
                    null,
                    List.of(
                            new TaskSpec("a", type, null, List.of(), new RetryPolicySpec(1, 10L, 10L), 30_000L),
                            new TaskSpec("b", type, null, List.of(), new RetryPolicySpec(1, 10L, 10L), 30_000L),
                            new TaskSpec("c", type, null, List.of("a", "b"), null, 30_000L)
                    )
            ));
            var run = runService.submitRun(new SubmitWorkflowRunRequest("race-cancel-" + s, 1, null, null), null);
            Map<String, ClaimedTask> claims = executionService.claimTasks("w-race-c", List.of(type), 5)
                    .stream().collect(Collectors.toMap(ClaimedTask::taskKey, c -> c));

            CountDownLatch ready = new CountDownLatch(3);
            CountDownLatch start = new CountDownLatch(1);
            try (ExecutorService pool = Executors.newFixedThreadPool(3)) {
                Future<?> f1 = pool.submit(() -> {
                    ready.countDown();
                    start.await();
                    return executionService.completeTask(claims.get("a").taskId(), "w-race-c", claims.get("a").fencingToken(), null);
                });
                Future<?> f2 = pool.submit(() -> {
                    ready.countDown();
                    start.await();
                    return executionService.failTask(claims.get("b").taskId(), "w-race-c", claims.get("b").fencingToken(), false, "E", "err", null);
                });
                Future<?> f3 = pool.submit(() -> {
                    ready.countDown();
                    start.await();
                    return cancellationService.cancelRun(run.run().id());
                });
                ready.await();
                start.countDown();
                f1.get();
                f2.get();
                f3.get();
            }

            var settled = runService.getRun(run.run().id());
            assertThat(settled.run().state()).isIn(RunState.CANCELLED, RunState.FAILED);
            assertThat(settled.run().nonTerminalTaskCount()).isZero();
            assertThat(settled.run().succeededTaskCount()
                    + settled.run().deadTaskCount()
                    + settled.run().cancelledTaskCount()).isEqualTo(3);
        }
        assertThat(deadlockRetryExecutor.deadlockCount()).isZero();
    }

    private HttpResponse<String> postEmpty(String path) throws Exception {
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + port + path))
                .POST(HttpRequest.BodyPublishers.noBody())
                .build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }
}
