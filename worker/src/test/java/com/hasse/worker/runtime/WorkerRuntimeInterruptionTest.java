package com.hasse.worker.runtime;

import static org.assertj.core.api.Assertions.assertThat;

import com.hasse.proto.v1.ClaimTasksRequest;
import com.hasse.proto.v1.ClaimTasksResponse;
import com.hasse.proto.v1.ClaimedTaskProto;
import com.hasse.proto.v1.CompleteTaskRequest;
import com.hasse.proto.v1.CompleteTaskResponse;
import com.hasse.proto.v1.HeartbeatTaskRequest;
import com.hasse.proto.v1.HeartbeatTaskResponse;
import com.hasse.proto.v1.MutationOutcomeProto;
import com.hasse.proto.v1.PingRequest;
import com.hasse.proto.v1.PingResponse;
import com.hasse.proto.v1.RejectionReasonProto;
import com.hasse.proto.v1.WorkerCoordinatorServiceGrpc;
import com.hasse.worker.config.WorkerProperties;
import com.hasse.worker.handler.AbortReason;
import com.hasse.worker.handler.TaskExecutionContext;
import com.hasse.worker.handler.TaskHandler;
import com.hasse.worker.handler.TaskHandlerResult;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class WorkerRuntimeInterruptionTest {

    @BeforeAll
    static void warmUpGrpcTransport() throws Exception {
        Server warmupServer = startServer(new WorkerCoordinatorServiceGrpc.WorkerCoordinatorServiceImplBase() {
            @Override
            public void ping(PingRequest request, StreamObserver<PingResponse> responseObserver) {
                responseObserver.onNext(PingResponse.newBuilder()
                        .setServerId("warmup")
                        .setServerEpochMs(System.currentTimeMillis())
                        .build());
                responseObserver.onCompleted();
            }
        });
        try (var warmupClient = new WorkerGrpcClient("127.0.0.1", warmupServer.getPort(), 10_000L)) {
            warmupClient.ping("warmup-worker", List.of("noop"));
        } finally {
            warmupServer.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
        }
    }

    @Test
    void generatesUniqueWorkerIdsPerRuntimeStart() {
        WorkerProperties props = testProperties(9099, 2, 2, 100L, 200L, 1_000L, 50L, 200L, 500L, 100L);
        try (var c1 = new WorkerGrpcClient("127.0.0.1", 9099, 500);
             var c2 = new WorkerGrpcClient("127.0.0.1", 9099, 500);
             var c3 = new WorkerGrpcClient("127.0.0.1", 9099, 500);
             var r1 = new WorkerRuntime(props, c1, List.of());
             var r2 = new WorkerRuntime(props, c2, List.of());
             var r3 = new WorkerRuntime(props, c3, List.of())) {
            Set<String> ids = new HashSet<>(List.of(r1.workerId(), r2.workerId(), r3.workerId()));
            assertThat(ids).hasSize(3);
            assertThat(ids).allSatisfy(id -> assertThat(id).startsWith("test-worker-"));
        }
    }

    @Test
    void abortsPartitionedTaskUsingConservativeMonotonicLocalLeaseWhenServerUnreachable() throws Exception {
        UUID taskId = UUID.randomUUID();
        AtomicBoolean claimedOnce = new AtomicBoolean(false);
        AtomicInteger completeCalls = new AtomicInteger(0);
        CountDownLatch startedLatch = new CountDownLatch(1);
        CountDownLatch interruptedLatch = new CountDownLatch(1);
        AtomicReference<AbortReason> observedReason = new AtomicReference<>();

        Server server = startServer(new WorkerCoordinatorServiceGrpc.WorkerCoordinatorServiceImplBase() {
            @Override
            public void ping(PingRequest request, StreamObserver<PingResponse> responseObserver) {
                responseObserver.onNext(PingResponse.newBuilder()
                        .setServerId("test-server")
                        .setServerEpochMs(System.currentTimeMillis())
                        .build());
                responseObserver.onCompleted();
            }

            @Override
            public void claimTasks(ClaimTasksRequest request, StreamObserver<ClaimTasksResponse> responseObserver) {
                ClaimTasksResponse.Builder builder = ClaimTasksResponse.newBuilder()
                        .setServerEpochMs(System.currentTimeMillis());
                if (claimedOnce.compareAndSet(false, true)) {
                    builder.addTasks(sampleTask(taskId, "blocking", 550L));
                }
                responseObserver.onNext(builder.build());
                responseObserver.onCompleted();
            }

            @Override
            public void completeTask(CompleteTaskRequest request, StreamObserver<CompleteTaskResponse> responseObserver) {
                completeCalls.incrementAndGet();
                responseObserver.onNext(CompleteTaskResponse.newBuilder()
                        .setOutcome(MutationOutcomeProto.APPLIED)
                        .build());
                responseObserver.onCompleted();
            }
        });

        TaskHandler blockingHandler = new TaskHandler() {
            @Override
            public String taskType() {
                return "blocking";
            }

            @Override
            public TaskHandlerResult execute(TaskExecutionContext context) {
                startedLatch.countDown();
                try {
                    Thread.sleep(10_000L);
                } catch (InterruptedException ex) {
                    observedReason.set(context.abortReason());
                    Thread.currentThread().interrupt();
                } finally {
                    interruptedLatch.countDown();
                }
                return new TaskHandlerResult.Success("{}");
            }
        };

        WorkerProperties props = testProperties(
                server.getPort(), 1, 1, 25L, 50L, 5_000L, 20L, 150L, 2_000L, 50L
        );
        try (var client = new WorkerGrpcClient("127.0.0.1", server.getPort(), props.rpcDeadlineMs());
             var runtime = new WorkerRuntime(props, client, List.of(blockingHandler))) {
            // Warm up Netty channel before starting worker poll loop so first ClaimTasks isn't delayed by JIT/TCP init.
            client.ping(runtime.workerId(), props.supportedTaskTypes());
            runtime.start();

            assertThat(startedLatch.await(3, TimeUnit.SECONDS)).isTrue();
            // Simulate abrupt network partition / coordinator crash right after claiming.
            server.shutdownNow();
            server.awaitTermination(2, TimeUnit.SECONDS);

            // Conservative local lease (550 - 150 = 400ms) must abort task promptly without server response.
            assertThat(interruptedLatch.await(3, TimeUnit.SECONDS)).isTrue();
            awaitCondition(() -> runtime.availableSlots() == 1, 2_000L);

            assertThat(observedReason.get()).isEqualTo(AbortReason.LOCAL_LEASE_EXPIRED);
            assertThat(runtime.localLeaseAbortedCount()).isEqualTo(1L);
            assertThat(completeCalls.get()).isZero();
        }
    }

    @Test
    void holdsSemaphoreSlotPermitUntilHandlerThreadPhysicallyExitsEvenWhenInterruptIgnored() throws Exception {
        UUID taskId = UUID.randomUUID();
        AtomicBoolean claimedOnce = new AtomicBoolean(false);
        AtomicInteger claimsAfterStart = new AtomicInteger(0);
        AtomicInteger completeCalls = new AtomicInteger(0);
        AtomicInteger interruptCount = new AtomicInteger(0);
        CountDownLatch startedLatch = new CountDownLatch(1);
        CountDownLatch releaseHandlerLatch = new CountDownLatch(1);
        CountDownLatch exitedLatch = new CountDownLatch(1);

        Server server = startServer(new WorkerCoordinatorServiceGrpc.WorkerCoordinatorServiceImplBase() {
            @Override
            public void claimTasks(ClaimTasksRequest request, StreamObserver<ClaimTasksResponse> responseObserver) {
                ClaimTasksResponse.Builder builder = ClaimTasksResponse.newBuilder()
                        .setServerEpochMs(System.currentTimeMillis());
                if (claimedOnce.compareAndSet(false, true)) {
                    builder.addTasks(sampleTask(taskId, "stubborn", 10_000L));
                } else if (startedLatch.getCount() == 0 && releaseHandlerLatch.getCount() > 0) {
                    claimsAfterStart.incrementAndGet();
                }
                responseObserver.onNext(builder.build());
                responseObserver.onCompleted();
            }

            @Override
            public void heartbeatTask(HeartbeatTaskRequest request, StreamObserver<HeartbeatTaskResponse> responseObserver) {
                responseObserver.onNext(HeartbeatTaskResponse.newBuilder()
                        .setOutcome(MutationOutcomeProto.REJECTED)
                        .setRejectionReason(RejectionReasonProto.TASK_CANCELLED)
                        .setCancelRequested(true)
                        .setCurrentTaskState("CANCELLED")
                        .build());
                responseObserver.onCompleted();
            }

            @Override
            public void completeTask(CompleteTaskRequest request, StreamObserver<CompleteTaskResponse> responseObserver) {
                completeCalls.incrementAndGet();
                responseObserver.onNext(CompleteTaskResponse.newBuilder()
                        .setOutcome(MutationOutcomeProto.APPLIED)
                        .build());
                responseObserver.onCompleted();
            }
        });

        TaskHandler stubbornHandler = new TaskHandler() {
            @Override
            public String taskType() {
                return "stubborn";
            }

            @Override
            public TaskHandlerResult execute(TaskExecutionContext context) {
                startedLatch.countDown();
                while (releaseHandlerLatch.getCount() > 0) {
                    try {
                        releaseHandlerLatch.await(100, TimeUnit.MILLISECONDS);
                    } catch (InterruptedException ignored) {
                        interruptCount.incrementAndGet();
                        // Intentionally swallow interruption to verify Semaphore permit stays held.
                    }
                }
                exitedLatch.countDown();
                return new TaskHandlerResult.Success("{}");
            }
        };

        WorkerProperties props = testProperties(
                server.getPort(), 1, 1, 30L, 40L, 50L, 25L, 2_000L, 500L, 100L
        );
        try (var client = new WorkerGrpcClient("127.0.0.1", server.getPort(), props.rpcDeadlineMs());
             var runtime = new WorkerRuntime(props, client, List.of(stubbornHandler))) {
            runtime.start();

            assertThat(startedLatch.await(3, TimeUnit.SECONDS)).isTrue();
            // Heartbeat receives TASK_CANCELLED -> Future.cancel(true) interrupts the handler thread.
            awaitCondition(() -> interruptCount.get() >= 1, 2_000L);

            // Even though Future.cancel(true) already ran, the handler code has NOT exited yet.
            assertThat(runtime.cancelledAbortCount()).isEqualTo(1L);
            assertThat(runtime.availableSlots()).isZero();
            assertThat(runtime.activeTaskCount()).isEqualTo(1);
            Thread.sleep(150L);
            assertThat(claimsAfterStart.get()).isZero();

            // Unblock the stubborn handler and verify the slot permit releases once execution actually exits.
            releaseHandlerLatch.countDown();
            assertThat(exitedLatch.await(3, TimeUnit.SECONDS)).isTrue();
            awaitCondition(() -> runtime.availableSlots() == 1 && runtime.activeTaskCount() == 0, 2_000L);
            assertThat(completeCalls.get()).isZero();
        } finally {
            server.shutdownNow();
        }
    }

    @Test
    void keepsHeartbeatingWhileCompleteTaskRetriesTransientUnavailableErrors() throws Exception {
        UUID taskId = UUID.randomUUID();
        AtomicBoolean claimedOnce = new AtomicBoolean(false);
        AtomicInteger completeAttempts = new AtomicInteger(0);
        AtomicInteger heartbeatsDuringRetry = new AtomicInteger(0);
        AtomicBoolean completeApplied = new AtomicBoolean(false);
        CountDownLatch finishedLatch = new CountDownLatch(1);

        Server server = startServer(new WorkerCoordinatorServiceGrpc.WorkerCoordinatorServiceImplBase() {
            @Override
            public void claimTasks(ClaimTasksRequest request, StreamObserver<ClaimTasksResponse> responseObserver) {
                ClaimTasksResponse.Builder builder = ClaimTasksResponse.newBuilder()
                        .setServerEpochMs(System.currentTimeMillis());
                if (claimedOnce.compareAndSet(false, true)) {
                    builder.addTasks(sampleTask(taskId, "fast", 500L));
                }
                responseObserver.onNext(builder.build());
                responseObserver.onCompleted();
            }

            @Override
            public void heartbeatTask(HeartbeatTaskRequest request, StreamObserver<HeartbeatTaskResponse> responseObserver) {
                if (completeAttempts.get() >= 1 && !completeApplied.get()) {
                    heartbeatsDuringRetry.incrementAndGet();
                }
                responseObserver.onNext(HeartbeatTaskResponse.newBuilder()
                        .setOutcome(MutationOutcomeProto.APPLIED)
                        .setCurrentFencingToken(1L)
                        .setCurrentTaskState("RUNNING")
                        .setGrantedLeaseMs(500L)
                        .build());
                responseObserver.onCompleted();
            }

            @Override
            public void completeTask(CompleteTaskRequest request, StreamObserver<CompleteTaskResponse> responseObserver) {
                int attempt = completeAttempts.incrementAndGet();
                if (attempt <= 2) {
                    responseObserver.onError(
                            Status.UNAVAILABLE.withDescription("Transient error #" + attempt).asRuntimeException()
                    );
                    return;
                }
                completeApplied.set(true);
                finishedLatch.countDown();
                responseObserver.onNext(CompleteTaskResponse.newBuilder()
                        .setOutcome(MutationOutcomeProto.APPLIED)
                        .setCurrentFencingToken(1L)
                        .setCurrentTaskState("SUCCEEDED")
                        .setWorkflowRunState("SUCCEEDED")
                        .build());
                responseObserver.onCompleted();
            }
        });

        TaskHandler fastHandler = new TaskHandler() {
            @Override
            public String taskType() {
                return "fast";
            }

            @Override
            public TaskHandlerResult execute(TaskExecutionContext context) {
                return new TaskHandlerResult.Success("{\"fast\":true}");
            }
        };

        WorkerProperties props = testProperties(
                server.getPort(), 1, 1, 25L, 40L, 80L, 20L, 100L, 500L, 220L
        );
        try (var client = new WorkerGrpcClient("127.0.0.1", server.getPort(), props.rpcDeadlineMs());
             var runtime = new WorkerRuntime(props, client, List.of(fastHandler))) {
            runtime.start();

            assertThat(finishedLatch.await(5, TimeUnit.SECONDS)).isTrue();
            awaitCondition(() -> runtime.availableSlots() == 1 && runtime.activeTaskCount() == 0, 2_000L);

            assertThat(completeAttempts.get()).isEqualTo(3);
            assertThat(completeApplied.get()).isTrue();
            assertThat(heartbeatsDuringRetry.get()).isGreaterThanOrEqualTo(1);
            assertThat(runtime.localLeaseAbortedCount()).isZero();
        } finally {
            server.shutdownNow();
        }
    }

    @Test
    void idlePollingRespectsConfiguredJitteredBounds() throws Exception {
        Server server = startServer(new WorkerCoordinatorServiceGrpc.WorkerCoordinatorServiceImplBase() {
            @Override
            public void claimTasks(ClaimTasksRequest request, StreamObserver<ClaimTasksResponse> responseObserver) {
                responseObserver.onNext(ClaimTasksResponse.newBuilder()
                        .setServerEpochMs(System.currentTimeMillis())
                        .build());
                responseObserver.onCompleted();
            }
        });

        WorkerProperties props = testProperties(
                server.getPort(), 1, 1, 40L, 110L, 1_000L, 50L, 200L, 500L, 100L
        );
        try (var client = new WorkerGrpcClient("127.0.0.1", server.getPort(), props.rpcDeadlineMs());
             var runtime = new WorkerRuntime(props, client, List.of())) {
            runtime.start();

            awaitCondition(() -> runtime.recordedIdlePollDelaysMs().size() >= 6, 3_000L);
            List<Long> delays = runtime.recordedIdlePollDelaysMs();
            assertThat(delays).hasSizeGreaterThanOrEqualTo(6);
            assertThat(delays).allSatisfy(d -> assertThat(d).isBetween(40L, 110L));
        } finally {
            server.shutdownNow();
        }
    }

    private static Server startServer(WorkerCoordinatorServiceGrpc.WorkerCoordinatorServiceImplBase service)
            throws IOException {
        return ServerBuilder.forPort(0).addService(service).build().start();
    }

    private static ClaimedTaskProto sampleTask(UUID taskId, String taskType, long grantedLeaseMs) {
        long now = System.currentTimeMillis();
        return ClaimedTaskProto.newBuilder()
                .setTaskId(taskId.toString())
                .setAttemptId(UUID.randomUUID().toString())
                .setWorkflowRunId(UUID.randomUUID().toString())
                .setTaskKey("t-1")
                .setTaskType(taskType)
                .setIdempotencyKey("run:t-1")
                .setReplayEpoch(0)
                .setInputPayloadJson("{}")
                .setAttemptNumber(1)
                .setMaxAttempts(3)
                .setTimeoutMs(30_000L)
                .setFencingToken(1L)
                .setGrantedLeaseMs(grantedLeaseMs)
                .setLeaseExpiresAtEpochMs(now + grantedLeaseMs)
                .setAttemptDeadlineAtEpochMs(now + 30_000L)
                .setClaimedAtEpochMs(now)
                .build();
    }

    private static WorkerProperties testProperties(
            int port,
            int maxConcurrentTasks,
            int claimBatchSize,
            long pollMinMs,
            long pollMaxMs,
            long heartbeatMs,
            long watchdogMs,
            long safetyMarginMs,
            long rpcDeadlineMs,
            long reportRetryDelayMs
    ) {
        return new WorkerProperties(
                "127.0.0.1",
                port,
                "test-worker",
                List.of("blocking", "stubborn", "fast", "noop"),
                maxConcurrentTasks,
                claimBatchSize,
                pollMinMs,
                pollMaxMs,
                heartbeatMs,
                watchdogMs,
                safetyMarginMs,
                rpcDeadlineMs,
                5,
                reportRetryDelayMs,
                reportRetryDelayMs,
                false
        );
    }

    private static void awaitCondition(BooleanSupplier condition, long timeoutMs) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(20L);
        }
        assertThat(condition.getAsBoolean()).isTrue();
    }
}
