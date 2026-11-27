package com.hasse.server.grpc;

import static org.assertj.core.api.Assertions.assertThat;

import com.hasse.server.IntegrationTestBase;
import com.hasse.server.api.dto.CreateWorkflowRequest;
import com.hasse.server.api.dto.CreateWorkflowRequest.RetryPolicySpec;
import com.hasse.server.api.dto.CreateWorkflowRequest.TaskSpec;
import com.hasse.server.api.dto.SubmitWorkflowRunRequest;
import com.hasse.server.api.dto.WorkflowRunResponse;
import com.hasse.server.domain.AttemptStatus;
import com.hasse.server.domain.RunState;
import com.hasse.server.domain.TaskAttempt;
import com.hasse.server.domain.TaskState;
import com.hasse.server.engine.TaskExecutionRepository;
import com.hasse.worker.config.WorkerProperties;
import com.hasse.worker.handler.ConfigurableFailTaskHandler;
import com.hasse.worker.handler.EchoTaskHandler;
import com.hasse.worker.handler.NoopTaskHandler;
import com.hasse.worker.handler.SleepTaskHandler;
import com.hasse.worker.handler.TaskExecutionContext;
import com.hasse.worker.handler.TaskHandler;
import com.hasse.worker.handler.TaskHandlerResult;
import com.hasse.worker.runtime.WorkerGrpcClient;
import com.hasse.worker.runtime.WorkerRuntime;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.grpc.test.autoconfigure.LocalGrpcServerPort;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import tools.jackson.databind.ObjectMapper;

@SpringBootTest(webEnvironment = WebEnvironment.RANDOM_PORT)
class DistributedWorkerRecoveryIntegrationTest extends IntegrationTestBase {

    @LocalServerPort
    private int httpPort;

    @LocalGrpcServerPort
    private int grpcPort;

    @Autowired
    private TaskExecutionRepository executionRepository;

    @Autowired
    private ObjectMapper objectMapper;

    private final HttpClient http = HttpClient.newHttpClient();

    @DynamicPropertySource
    static void enableFastSchedulingProperties(DynamicPropertyRegistry registry) {
        registry.add("hasse.engine.scheduling-enabled", () -> "true");
        registry.add("hasse.engine.lease-duration-ms", () -> "1200");
        registry.add("hasse.engine.reaper-scan-interval-ms", () -> "150");
        registry.add("hasse.engine.retry-poll-interval-ms", () -> "150");
    }

    @Test
    void executesDiamondDagEndToEndAcrossScaledWorkersWithRetryPromotion() throws Exception {
        String s = UUID.randomUUID().toString();
        String wfName = "diamond-e2e-" + s;
        createWorkflow(new CreateWorkflowRequest(
                wfName,
                "Diamond E2E test",
                List.of(
                        new TaskSpec("a", "echo", objectMapper.createObjectNode().put("node", "a"), List.of(), null, 10_000L),
                        new TaskSpec(
                                "b",
                                "fail",
                                objectMapper.createObjectNode()
                                        .put("retryable", true)
                                        .put("failUntilAttempt", 2)
                                        .put("errorCode", "TRANSIENT_B"),
                                List.of("a"),
                                new RetryPolicySpec(3, 80L, 150L),
                                10_000L
                        ),
                        new TaskSpec("c", "noop", null, List.of("a"), null, 10_000L),
                        new TaskSpec("d", "echo", objectMapper.createObjectNode().put("node", "d"), List.of("b", "c"), null, 10_000L)
                )
        ));

        WorkerProperties props = workerProps(List.of("noop", "echo", "fail", "sleep"), 2, 200L);
        List<TaskHandler> handlers = List.of(
                new NoopTaskHandler(),
                new EchoTaskHandler(objectMapper),
                new SleepTaskHandler(objectMapper),
                new ConfigurableFailTaskHandler(objectMapper)
        );
        try (var w1 = new WorkerRuntime(props, new WorkerGrpcClient("localhost", grpcPort, 1000L), handlers);
             var w2 = new WorkerRuntime(props, new WorkerGrpcClient("localhost", grpcPort, 1000L), handlers)) {
            w1.start();
            w2.start();

            UUID runId = submitRun(wfName, "run-" + s);
            WorkflowRunResponse done = awaitTerminalRun(runId, 15_000L);
            assertThat(done.state()).isEqualTo(RunState.SUCCEEDED);
            assertThat(done.succeededTaskCount()).isEqualTo(4);
            assertThat(done.tasks()).allSatisfy(t -> assertThat(t.state()).isEqualTo(TaskState.SUCCEEDED));
            var bView = done.tasks().stream().filter(t -> t.taskKey().equals("b")).findFirst().orElseThrow();
            assertThat(bView.attemptCount()).isEqualTo(2);
        }
    }

    @Test
    void recoversAutomaticallyOverGrpcWhenOwningWorkerCrashesMidTask() throws Exception {
        String s = UUID.randomUUID().toString();
        String customType = "crash-sim-" + s;
        String wfName = "crash-recovery-" + s;
        createWorkflow(new CreateWorkflowRequest(
                wfName,
                "Mid-task worker crash recovery",
                List.of(new TaskSpec("recover-me", customType, null, List.of(), new RetryPolicySpec(3, 100L, 300L), 30_000L))
        ));

        AtomicReference<WorkerRuntime> crashingWorkerRef = new AtomicReference<>();
        CountDownLatch worker1ClaimedLatch = new CountDownLatch(1);
        TaskHandler crashingHandler = new TaskHandler() {
            @Override
            public String taskType() {
                return customType;
            }

            @Override
            public TaskHandlerResult execute(TaskExecutionContext context) {
                worker1ClaimedLatch.countDown();
                // Abruptly terminate worker 1 from an external thread (simulating SIGKILL).
                Thread killer = new Thread(() -> crashingWorkerRef.get().close(), "sim-sigkill");
                killer.setDaemon(true);
                killer.start();
                try {
                    Thread.sleep(20_000L);
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                }
                return new TaskHandlerResult.Success("{\"neverSent\":true}");
            }
        };
        TaskHandler survivingHandler = new TaskHandler() {
            @Override
            public String taskType() {
                return customType;
            }

            @Override
            public TaskHandlerResult execute(TaskExecutionContext context) {
                return new TaskHandlerResult.Success("{\"recovered\":true}");
            }
        };

        WorkerProperties props = workerProps(List.of(customType), 1, 150L);
        WorkerRuntime w1 = new WorkerRuntime(props, new WorkerGrpcClient("localhost", grpcPort, 800L), List.of(crashingHandler));
        crashingWorkerRef.set(w1);

        try (var w2 = new WorkerRuntime(props, new WorkerGrpcClient("localhost", grpcPort, 800L), List.of(survivingHandler))) {
            w1.start();
            UUID runId = submitRun(wfName, "crash-run-" + s);

            assertThat(worker1ClaimedLatch.await(5, TimeUnit.SECONDS)).isTrue();
            // Start worker 2 after worker 1 crashed on attempt 1.
            w2.start();

            WorkflowRunResponse done = awaitTerminalRun(runId, 15_000L);
            assertThat(done.state()).isEqualTo(RunState.SUCCEEDED);
            UUID taskId = done.tasks().get(0).id();

            List<TaskAttempt> attempts = executionRepository.findAttemptsByTaskId(taskId);
            assertThat(attempts).hasSize(2);
            assertThat(attempts.get(0).workerId()).isEqualTo(w1.workerId());
            assertThat(attempts.get(0).status()).isEqualTo(AttemptStatus.LEASE_EXPIRED);
            assertThat(attempts.get(1).workerId()).isEqualTo(w2.workerId());
            assertThat(attempts.get(1).status()).isEqualTo(AttemptStatus.SUCCEEDED);
        } finally {
            w1.close();
        }
    }

    @Test
    void cancelsRunningSleepTaskCooperativelyOverRestAndGrpcAndReleasesSlot() throws Exception {
        String s = UUID.randomUUID().toString();
        String wfName = "cancel-coop-" + s;
        createWorkflow(new CreateWorkflowRequest(
                wfName,
                "Cooperative cancellation",
                List.of(new TaskSpec(
                        "long-sleep",
                        "sleep",
                        objectMapper.createObjectNode().put("durationMs", 30_000),
                        List.of(),
                        null,
                        60_000L
                ))
        ));

        WorkerProperties props = workerProps(List.of("sleep"), 2, 150L);
        try (var worker = new WorkerRuntime(
                props,
                new WorkerGrpcClient("localhost", grpcPort, 800L),
                List.of(new SleepTaskHandler(objectMapper))
        )) {
            worker.start();
            UUID runId = submitRun(wfName, "cancel-run-" + s);

            awaitCondition(() -> fetchRun(runId).tasks().get(0).state() == TaskState.RUNNING, 5_000L);

            HttpRequest cancelReq = HttpRequest.newBuilder()
                    .uri(URI.create("http://localhost:%d/api/v1/runs/%s/cancel".formatted(httpPort, runId)))
                    .POST(HttpRequest.BodyPublishers.noBody())
                    .build();
            HttpResponse<String> cancelResp = http.send(cancelReq, HttpResponse.BodyHandlers.ofString());
            assertThat(cancelResp.statusCode()).isEqualTo(200);

            awaitCondition(
                    () -> worker.cancelledAbortCount() >= 1L
                            && worker.availableSlots() == 2
                            && worker.activeTaskCount() == 0,
                    5_000L
            );

            Thread.sleep(300L);
            WorkflowRunResponse after = fetchRun(runId);
            assertThat(after.state()).isEqualTo(RunState.CANCELLED);
            assertThat(after.tasks().get(0).state()).isEqualTo(TaskState.CANCELLED);
        }
    }

    private void createWorkflow(CreateWorkflowRequest req) throws Exception {
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:%d/api/v1/workflows".formatted(httpPort)))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(objectMapper.writeValueAsString(req)))
                .build();
        HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(201);
    }

    private UUID submitRun(String workflowName, String idempotencyKey) throws Exception {
        var req = new SubmitWorkflowRunRequest(workflowName, 1, idempotencyKey, null);
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:%d/api/v1/runs".formatted(httpPort)))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(objectMapper.writeValueAsString(req)))
                .build();
        HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(201);
        return objectMapper.readValue(response.body(), WorkflowRunResponse.class).id();
    }

    private WorkflowRunResponse fetchRun(UUID runId) {
        try {
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create("http://localhost:%d/api/v1/runs/%s".formatted(httpPort, runId)))
                    .GET()
                    .build();
            HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
            assertThat(response.statusCode()).isEqualTo(200);
            return objectMapper.readValue(response.body(), WorkflowRunResponse.class);
        } catch (Exception ex) {
            throw new RuntimeException(ex);
        }
    }

    private WorkflowRunResponse awaitTerminalRun(UUID runId, long timeoutMs) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        WorkflowRunResponse latest = null;
        while (System.nanoTime() < deadline) {
            latest = fetchRun(runId);
            if (latest.state() != RunState.RUNNING) {
                return latest;
            }
            Thread.sleep(100L);
        }
        assertThat(latest).isNotNull();
        assertThat(latest.state()).isNotEqualTo(RunState.RUNNING);
        return latest;
    }

    private WorkerProperties workerProps(List<String> types, int maxConcurrent, long heartbeatIntervalMs) {
        return new WorkerProperties(
                "localhost",
                grpcPort,
                "e2e-worker",
                types,
                maxConcurrent,
                2,
                50L,
                150L,
                heartbeatIntervalMs,
                50L,
                300L,
                800L,
                4,
                100L,
                400L,
                false
        );
    }

    private static void awaitCondition(BooleanSupplier condition, long timeoutMs) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(30L);
        }
        assertThat(condition.getAsBoolean()).isTrue();
    }
}
