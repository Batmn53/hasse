package com.hasse.server.grpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.hasse.proto.v1.ClaimTasksResponse;
import com.hasse.proto.v1.ClaimedTaskProto;
import com.hasse.proto.v1.CompleteTaskRequest;
import com.hasse.proto.v1.CompleteTaskResponse;
import com.hasse.proto.v1.FailTaskRequest;
import com.hasse.proto.v1.FailTaskResponse;
import com.hasse.proto.v1.HeartbeatTaskRequest;
import com.hasse.proto.v1.HeartbeatTaskResponse;
import com.hasse.proto.v1.MutationOutcomeProto;
import com.hasse.proto.v1.RejectionReasonProto;
import com.hasse.proto.v1.WorkerCoordinatorServiceGrpc;
import com.hasse.server.IntegrationTestBase;
import com.hasse.server.api.dto.CreateWorkflowRequest;
import com.hasse.server.api.dto.CreateWorkflowRequest.RetryPolicySpec;
import com.hasse.server.api.dto.CreateWorkflowRequest.TaskSpec;
import com.hasse.server.api.dto.SubmitWorkflowRunRequest;
import com.hasse.server.domain.AttemptStatus;
import com.hasse.server.domain.DeadLetterFailureReason;
import com.hasse.server.domain.RunState;
import com.hasse.server.domain.TaskState;
import com.hasse.server.engine.DeadlockRetryExecutor;
import com.hasse.server.engine.LeaseReaperService;
import com.hasse.server.engine.ReapOutcome;
import com.hasse.server.engine.TaskExecutionRepository;
import com.hasse.server.service.WorkflowDefinitionService;
import com.hasse.server.service.WorkflowRunService;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.grpc.test.autoconfigure.LocalGrpcServerPort;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.jdbc.core.simple.JdbcClient;

@SpringBootTest(webEnvironment = WebEnvironment.RANDOM_PORT)
class ZombieWorkerAndReaperRaceIntegrationTest extends IntegrationTestBase {

    @LocalGrpcServerPort
    private int grpcPort;

    @Autowired
    private WorkflowDefinitionService definitionService;

    @Autowired
    private WorkflowRunService runService;

    @Autowired
    private LeaseReaperService leaseReaperService;

    @Autowired
    private TaskExecutionRepository executionRepository;

    @Autowired
    private DeadlockRetryExecutor deadlockRetryExecutor;

    @Autowired
    private JdbcClient jdbcClient;

    private ManagedChannel channel;
    private WorkerCoordinatorServiceGrpc.WorkerCoordinatorServiceBlockingStub stub;

    @BeforeEach
    void setUp() {
        deadlockRetryExecutor.resetDeadlockCountForTesting();
        channel = ManagedChannelBuilder.forAddress("localhost", grpcPort).usePlaintext().build();
        stub = WorkerCoordinatorServiceGrpc.newBlockingStub(channel);
    }

    @AfterEach
    void tearDown() throws InterruptedException {
        if (channel != null) {
            channel.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
        }
    }

    @Test
    void pausedZombieWorkerIsFencedAfterReaperAndRecoveryCompletion() {
        String s = UUID.randomUUID().toString();
        String taskType = "zombie-" + s;
        definitionService.register(new CreateWorkflowRequest(
                "zombie-wf-" + s,
                null,
                List.of(new TaskSpec("t1", taskType, null, List.of(), new RetryPolicySpec(3, 100L, 1000L), 30_000L))
        ));
        var run = runService.submitRun(new SubmitWorkflowRunRequest("zombie-wf-" + s, 1, null, null), null);
        UUID runId = run.run().id();
        UUID taskId = run.tasks().get(0).id();

        // Worker 1 claims task (token=1, attempt=1).
        ClaimTasksResponse claim1 = stub.claimTasks(
                com.hasse.proto.v1.ClaimTasksRequest.newBuilder()
                        .setWorkerId("zombie-w1-" + s)
                        .addSupportedTaskTypes(taskType)
                        .setMaxTasks(1)
                        .build()
        );
        assertThat(claim1.getTasksCount()).isEqualTo(1);
        ClaimedTaskProto t1 = claim1.getTasks(0);
        assertThat(t1.getFencingToken()).isEqualTo(1L);
        assertThat(t1.getGrantedLeaseMs()).isEqualTo(10_000L);

        // Pause Worker 1 and advance lease expiry into the past deterministically.
        jdbcClient.sql("UPDATE task_instances SET lease_expires_at = statement_timestamp() - interval '1 second' WHERE id = :id")
                .param("id", taskId)
                .update();

        List<ReapOutcome> reaped = leaseReaperService.reapExpiredTasks();
        assertThat(reaped).anySatisfy(o -> {
            assertThat(o).isInstanceOf(ReapOutcome.ReclaimedToReady.class);
            assertThat(o.taskId()).isEqualTo(taskId);
        });

        // Worker 2 claims recovered READY task (token=3, attempt=2) and completes it.
        ClaimTasksResponse claim2 = stub.claimTasks(
                com.hasse.proto.v1.ClaimTasksRequest.newBuilder()
                        .setWorkerId("healthy-w2-" + s)
                        .addSupportedTaskTypes(taskType)
                        .setMaxTasks(1)
                        .build()
        );
        assertThat(claim2.getTasksCount()).isEqualTo(1);
        ClaimedTaskProto t2 = claim2.getTasks(0);
        assertThat(t2.getAttemptNumber()).isEqualTo(2);
        assertThat(t2.getFencingToken()).isEqualTo(3L);

        CompleteTaskResponse healthyComplete = stub.completeTask(CompleteTaskRequest.newBuilder()
                .setWorkerId("healthy-w2-" + s)
                .setTaskId(taskId.toString())
                .setFencingToken(t2.getFencingToken())
                .setOutputPayloadJson("{\"owner\":\"w2\"}")
                .build());
        assertThat(healthyComplete.getOutcome()).isEqualTo(MutationOutcomeProto.APPLIED);
        assertThat(healthyComplete.getWorkflowRunState()).isEqualTo("SUCCEEDED");

        // Paused Worker 1 wakes up and tries late heartbeat, complete, and fail using stale token=1.
        HeartbeatTaskResponse staleHeartbeat = stub.heartbeatTask(HeartbeatTaskRequest.newBuilder()
                .setWorkerId("zombie-w1-" + s)
                .setTaskId(taskId.toString())
                .setFencingToken(1L)
                .build());
        assertThat(staleHeartbeat.getOutcome()).isEqualTo(MutationOutcomeProto.REJECTED);
        assertThat(staleHeartbeat.getRejectionReason()).isEqualTo(RejectionReasonProto.LEASE_EXPIRED);

        CompleteTaskResponse staleComplete = stub.completeTask(CompleteTaskRequest.newBuilder()
                .setWorkerId("zombie-w1-" + s)
                .setTaskId(taskId.toString())
                .setFencingToken(1L)
                .setOutputPayloadJson("{\"owner\":\"zombie\"}")
                .build());
        assertThat(staleComplete.getOutcome()).isEqualTo(MutationOutcomeProto.REJECTED);
        assertThat(staleComplete.getRejectionReason()).isEqualTo(RejectionReasonProto.LEASE_EXPIRED);

        FailTaskResponse staleFail = stub.failTask(FailTaskRequest.newBuilder()
                .setWorkerId("zombie-w1-" + s)
                .setTaskId(taskId.toString())
                .setFencingToken(1L)
                .setRetryable(false)
                .setErrorCode("ZOMBIE_FAIL")
                .build());
        assertThat(staleFail.getOutcome()).isEqualTo(MutationOutcomeProto.REJECTED);
        assertThat(staleFail.getRejectionReason()).isEqualTo(RejectionReasonProto.LEASE_EXPIRED);

        var finalRun = runService.getRun(runId);
        assertThat(finalRun.run().state()).isEqualTo(RunState.SUCCEEDED);
        assertThat(finalRun.tasks().get(0).outputPayloadJson()).contains("w2");
        assertThat(executionRepository.findAttemptsByTaskId(taskId))
                .extracting(a -> a.status())
                .containsExactly(AttemptStatus.LEASE_EXPIRED, AttemptStatus.SUCCEEDED);
    }

    @Test
    void recoversLostClaimTasksResponseViaLeaseReaperAndConsumesAttempt() {
        String s = UUID.randomUUID().toString();
        String taskType = "lost-claim-" + s;
        definitionService.register(new CreateWorkflowRequest(
                "lost-claim-wf-" + s,
                null,
                List.of(new TaskSpec("t1", taskType, null, List.of(), new RetryPolicySpec(2, 50L, 500L), 30_000L))
        ));
        var run = runService.submitRun(new SubmitWorkflowRunRequest("lost-claim-wf-" + s, 1, null, null), null);
        UUID runId = run.run().id();
        UUID taskId = run.tasks().get(0).id();

        // Worker invokes ClaimTasks, server commits RUNNING + attempt 1, then caller drops response.
        ClaimTasksResponse discardedResponse = stub.claimTasks(
                com.hasse.proto.v1.ClaimTasksRequest.newBuilder()
                        .setWorkerId("ghost-w1-" + s)
                        .addSupportedTaskTypes(taskType)
                        .setMaxTasks(1)
                        .build()
        );
        assertThat(discardedResponse.getTasksCount()).isEqualTo(1);
        assertThat(runService.getRun(runId).tasks().get(0).state()).isEqualTo(TaskState.RUNNING);

        jdbcClient.sql("UPDATE task_instances SET lease_expires_at = statement_timestamp() - interval '1 second' WHERE id = :id")
                .param("id", taskId)
                .update();

        leaseReaperService.reapExpiredTasks();
        assertThat(runService.getRun(runId).tasks().get(0).state()).isEqualTo(TaskState.READY);

        ClaimTasksResponse reclaimed = stub.claimTasks(
                com.hasse.proto.v1.ClaimTasksRequest.newBuilder()
                        .setWorkerId("live-w2-" + s)
                        .addSupportedTaskTypes(taskType)
                        .setMaxTasks(1)
                        .build()
        );
        assertThat(reclaimed.getTasksCount()).isEqualTo(1);
        assertThat(reclaimed.getTasks(0).getAttemptNumber()).isEqualTo(2);

        CompleteTaskResponse done = stub.completeTask(CompleteTaskRequest.newBuilder()
                .setWorkerId("live-w2-" + s)
                .setTaskId(taskId.toString())
                .setFencingToken(reclaimed.getTasks(0).getFencingToken())
                .setOutputPayloadJson("{\"recovered\":true}")
                .build());
        assertThat(done.getOutcome()).isEqualTo(MutationOutcomeProto.APPLIED);
        assertThat(executionRepository.findAttemptsByTaskId(taskId))
                .extracting(a -> a.status())
                .containsExactly(AttemptStatus.LEASE_EXPIRED, AttemptStatus.SUCCEEDED);
    }

    @Test
    void repeatedWorkerCrashesExhaustBudgetAndDeadLetterWithDescendantCascade() {
        String s = UUID.randomUUID().toString();
        String taskType = "crash-budget-" + s;
        definitionService.register(new CreateWorkflowRequest(
                "crash-budget-wf-" + s,
                null,
                List.of(
                        new TaskSpec("t1", taskType, null, List.of(), new RetryPolicySpec(2, 50L, 500L), 30_000L),
                        new TaskSpec("t2", taskType, null, List.of("t1"), new RetryPolicySpec(2, 50L, 500L), 30_000L)
                )
        ));
        var run = runService.submitRun(new SubmitWorkflowRunRequest("crash-budget-wf-" + s, 1, null, null), null);
        UUID runId = run.run().id();
        UUID t1Id = run.tasks().stream().filter(t -> t.taskKey().equals("t1")).findFirst().orElseThrow().id();

        // Attempt 1 crashes -> LEASE_EXPIRED -> READY
        stub.claimTasks(com.hasse.proto.v1.ClaimTasksRequest.newBuilder()
                .setWorkerId("w-a-" + s).addSupportedTaskTypes(taskType).setMaxTasks(1).build());
        jdbcClient.sql("UPDATE task_instances SET lease_expires_at = statement_timestamp() - interval '1 second' WHERE id = :id")
                .param("id", t1Id).update();
        leaseReaperService.reapExpiredTasks();

        // Attempt 2 crashes -> DEAD + DLQ + t2 CANCELLED + run FAILED
        stub.claimTasks(com.hasse.proto.v1.ClaimTasksRequest.newBuilder()
                .setWorkerId("w-b-" + s).addSupportedTaskTypes(taskType).setMaxTasks(1).build());
        jdbcClient.sql("UPDATE task_instances SET lease_expires_at = statement_timestamp() - interval '1 second' WHERE id = :id")
                .param("id", t1Id).update();
        leaseReaperService.reapExpiredTasks();

        var after = runService.getRun(runId);
        assertThat(after.run().state()).isEqualTo(RunState.FAILED);
        assertThat(after.run().deadTaskCount()).isEqualTo(1);
        assertThat(after.run().cancelledTaskCount()).isEqualTo(1);
        assertThat(after.tasks().stream().filter(t -> t.taskKey().equals("t1")).findFirst().orElseThrow().state())
                .isEqualTo(TaskState.DEAD);
        assertThat(after.tasks().stream().filter(t -> t.taskKey().equals("t2")).findFirst().orElseThrow().state())
                .isEqualTo(TaskState.CANCELLED);

        String dlqReason = jdbcClient.sql("SELECT failure_reason FROM dead_letter_records WHERE task_instance_id = :id")
                .param("id", t1Id)
                .query(String.class)
                .single();
        assertThat(dlqReason).isEqualTo(DeadLetterFailureReason.MAX_ATTEMPTS_EXCEEDED.name());
    }

    @Test
    void enforcesNonEmptyTaskTypesAnd64KiBOutputLimitOverGrpc() {
        String s = UUID.randomUUID().toString();
        assertThatThrownBy(() -> stub.claimTasks(
                com.hasse.proto.v1.ClaimTasksRequest.newBuilder().setWorkerId("w-" + s).setMaxTasks(1).build()
        ))
                .isInstanceOf(StatusRuntimeException.class)
                .satisfies(ex -> assertThat(((StatusRuntimeException) ex).getStatus().getCode())
                        .isEqualTo(Status.Code.INVALID_ARGUMENT));

        String taskType = "limit-" + s;
        definitionService.register(new CreateWorkflowRequest(
                "limit-wf-" + s,
                null,
                List.of(new TaskSpec("t1", taskType, null, List.of(), null, 30_000L))
        ));
        runService.submitRun(new SubmitWorkflowRunRequest("limit-wf-" + s, 1, null, null), null);
        ClaimedTaskProto claimed = stub.claimTasks(com.hasse.proto.v1.ClaimTasksRequest.newBuilder()
                        .setWorkerId("w-" + s).addSupportedTaskTypes(taskType).setMaxTasks(1).build())
                .getTasks(0);

        String hugeJson = "{\"big\":\"" + "x".repeat(70_000) + "\"}";
        assertThatThrownBy(() -> stub.completeTask(CompleteTaskRequest.newBuilder()
                .setWorkerId("w-" + s)
                .setTaskId(claimed.getTaskId())
                .setFencingToken(claimed.getFencingToken())
                .setOutputPayloadJson(hugeJson)
                .build()))
                .isInstanceOf(StatusRuntimeException.class)
                .satisfies(ex -> assertThat(((StatusRuntimeException) ex).getStatus().getCode())
                        .isEqualTo(Status.Code.RESOURCE_EXHAUSTED));
    }

    @Test
    void reaperCompleteFailAndHeartbeatRacesProduceZeroDeadlocksAcross25Trials() throws Exception {
        int trials = 25;
        ExecutorService pool = Executors.newFixedThreadPool(4);
        try {
            for (int i = 0; i < trials; i++) {
                String s = i + "-" + UUID.randomUUID();
                String taskType = "reaper-race-" + s;
                String workerId = "race-w-" + s;
                definitionService.register(new CreateWorkflowRequest(
                        "reaper-race-wf-" + s,
                        null,
                        List.of(
                                new TaskSpec("a", taskType, null, List.of(), new RetryPolicySpec(2, 100L, 1000L), 30_000L),
                                new TaskSpec("b", taskType, null, List.of("a"), new RetryPolicySpec(2, 100L, 1000L), 30_000L)
                        )
                ));
                var run = runService.submitRun(
                        new SubmitWorkflowRunRequest("reaper-race-wf-" + s, 1, null, null), null
                );
                UUID runId = run.run().id();
                ClaimedTaskProto claimed = stub.claimTasks(com.hasse.proto.v1.ClaimTasksRequest.newBuilder()
                                .setWorkerId(workerId).addSupportedTaskTypes(taskType).setMaxTasks(1).build())
                        .getTasks(0);
                UUID taskId = UUID.fromString(claimed.getTaskId());
                long token = claimed.getFencingToken();

                // Alternate expired lease vs expired deadline so reaper actively races in every trial.
                if (i % 2 == 0) {
                    jdbcClient.sql("UPDATE task_instances SET lease_expires_at = statement_timestamp() - interval '1 millisecond' WHERE id = :id")
                            .param("id", taskId).update();
                } else {
                    jdbcClient.sql("UPDATE task_instances SET lease_expires_at = statement_timestamp() - interval '2 milliseconds', attempt_deadline_at = statement_timestamp() - interval '1 millisecond' WHERE id = :id")
                            .param("id", taskId).update();
                }

                CountDownLatch barrier = new CountDownLatch(1);
                Future<?> f1 = pool.submit(() -> {
                    barrier.await();
                    return leaseReaperService.reapSingleTask(taskId);
                });
                Future<?> f2 = pool.submit(() -> {
                    barrier.await();
                    return stub.completeTask(CompleteTaskRequest.newBuilder()
                            .setWorkerId(workerId)
                            .setTaskId(taskId.toString())
                            .setFencingToken(token)
                            .setOutputPayloadJson("{\"ok\":true}")
                            .build());
                });
                Future<?> f3 = pool.submit(() -> {
                    barrier.await();
                    return stub.heartbeatTask(HeartbeatTaskRequest.newBuilder()
                            .setWorkerId(workerId)
                            .setTaskId(taskId.toString())
                            .setFencingToken(token)
                            .build());
                });
                Future<?> f4 = pool.submit(() -> {
                    barrier.await();
                    return stub.failTask(FailTaskRequest.newBuilder()
                            .setWorkerId(workerId)
                            .setTaskId(taskId.toString())
                            .setFencingToken(token)
                            .setRetryable(true)
                            .setErrorCode("RACE_FAIL")
                            .build());
                });

                barrier.countDown();
                f1.get(5, TimeUnit.SECONDS);
                f2.get(5, TimeUnit.SECONDS);
                f3.get(5, TimeUnit.SECONDS);
                f4.get(5, TimeUnit.SECONDS);

                var currentRun = runService.getRun(runId).run();
                assertThat(currentRun.nonTerminalTaskCount()
                        + currentRun.succeededTaskCount()
                        + currentRun.deadTaskCount()
                        + currentRun.cancelledTaskCount()).isEqualTo(currentRun.totalTaskCount());
            }
        } finally {
            pool.shutdownNow();
        }
        assertThat(deadlockRetryExecutor.deadlockCount()).isZero();
    }
}
