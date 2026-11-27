package com.hasse.server;

import static org.assertj.core.api.Assertions.assertThat;

import com.hasse.server.api.dto.WorkflowDefinitionResponse;
import com.hasse.server.api.dto.WorkflowRunResponse;
import com.hasse.server.api.dto.WorkflowRunResponse.TaskInstanceSummaryView;
import com.hasse.server.domain.RunState;
import com.hasse.server.domain.TaskState;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.simple.JdbcClient;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

@SpringBootTest(webEnvironment = WebEnvironment.RANDOM_PORT)
class WorkflowApiIntegrationTest extends IntegrationTestBase {

    @LocalServerPort
    private int port;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private JdbcClient jdbcClient;

    private final HttpClient http = HttpClient.newHttpClient();

    @Test
    void registersVersionedWorkflowsIdempotentlyAndHandlesNotFound() throws Exception {
        String wfName = "etl-pipeline-" + UUID.randomUUID();
        String v1Body = """
                {
                  "name": "%s",
                  "description": "Initial version",
                  "tasks": [
                    { "taskKey": "extract", "taskType": "http", "dependsOn": [] },
                    { "taskKey": "load", "taskType": "sql", "dependsOn": ["extract"] }
                  ]
                }
                """.formatted(wfName);

        HttpResponse<String> created = post("/api/v1/workflows", v1Body, Map.of());
        assertThat(created.statusCode()).isEqualTo(201);
        WorkflowDefinitionResponse v1 = objectMapper.readValue(created.body(), WorkflowDefinitionResponse.class);
        assertThat(v1.version()).isEqualTo(1);
        assertThat(v1.tasks()).hasSize(2);

        // Identical workflow with reversed task list should return 200 OK on same version 1
        String v1EquivalentBody = """
                {
                  "name": "%s",
                  "description": "Initial version",
                  "tasks": [
                    { "taskKey": "load", "taskType": "sql", "dependsOn": ["extract"] },
                    { "taskKey": "extract", "taskType": "http", "dependsOn": [] }
                  ]
                }
                """.formatted(wfName);
        HttpResponse<String> idempotent = post("/api/v1/workflows", v1EquivalentBody, Map.of());
        assertThat(idempotent.statusCode()).isEqualTo(200);
        WorkflowDefinitionResponse v1Again = objectMapper.readValue(idempotent.body(), WorkflowDefinitionResponse.class);
        assertThat(v1Again.id()).isEqualTo(v1.id());
        assertThat(v1Again.version()).isEqualTo(1);

        // Modified DAG creates version 2
        String v2Body = """
                {
                  "name": "%s",
                  "description": "Added transform",
                  "tasks": [
                    { "taskKey": "extract", "taskType": "http", "dependsOn": [] },
                    { "taskKey": "transform", "taskType": "python", "dependsOn": ["extract"] },
                    { "taskKey": "load", "taskType": "sql", "dependsOn": ["transform"] }
                  ]
                }
                """.formatted(wfName);
        HttpResponse<String> createdV2 = post("/api/v1/workflows", v2Body, Map.of());
        assertThat(createdV2.statusCode()).isEqualTo(201);
        WorkflowDefinitionResponse v2 = objectMapper.readValue(createdV2.body(), WorkflowDefinitionResponse.class);
        assertThat(v2.version()).isEqualTo(2);

        HttpResponse<String> latestResp = get("/api/v1/workflows/" + wfName);
        assertThat(latestResp.statusCode()).isEqualTo(200);
        assertThat(objectMapper.readValue(latestResp.body(), WorkflowDefinitionResponse.class).version()).isEqualTo(2);

        HttpResponse<String> v1FetchResp = get("/api/v1/workflows/" + wfName + "/versions/1");
        assertThat(v1FetchResp.statusCode()).isEqualTo(200);
        assertThat(objectMapper.readValue(v1FetchResp.body(), WorkflowDefinitionResponse.class).version()).isEqualTo(1);

        HttpResponse<String> missingResp = get("/api/v1/workflows/nonexistent-" + UUID.randomUUID());
        assertThat(missingResp.statusCode()).isEqualTo(404);
    }

    @Test
    void concurrentVersionRegistrationSerializesCleanlyWithoutConflicts() throws Exception {
        String wfName = "concurrent-ver-" + UUID.randomUUID();
        int threads = 8;
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);

        try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
            List<Callable<Integer>> callables = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                final int idx = i;
                callables.add(() -> {
                    String payload = """
                            {
                              "name": "%s",
                              "description": "version variant %d",
                              "tasks": [
                                { "taskKey": "task_%d", "taskType": "noop", "dependsOn": [] }
                              ]
                            }
                            """.formatted(wfName, idx, idx);
                    ready.countDown();
                    start.await();
                    HttpResponse<String> resp = post("/api/v1/workflows", payload, Map.of());
                    assertThat(resp.statusCode()).isEqualTo(201);
                    return objectMapper.readValue(resp.body(), WorkflowDefinitionResponse.class).version();
                });
            }

            List<Future<Integer>> futures = new ArrayList<>();
            for (Callable<Integer> c : callables) {
                futures.add(pool.submit(c));
            }
            ready.await();
            start.countDown();

            Set<Integer> versions = futures.stream()
                    .map(f -> {
                        try {
                            return f.get();
                        } catch (Exception ex) {
                            throw new RuntimeException(ex);
                        }
                    })
                    .collect(Collectors.toSet());

            assertThat(versions).containsExactlyInAnyOrder(1, 2, 3, 4, 5, 6, 7, 8);
        }
    }

    @Test
    void rejectsCyclicDagAndOversizedWorkflowPayloadWithStructuredErrors() throws Exception {
        String cyclic = """
                {
                  "name": "cyclic-%s",
                  "tasks": [
                    { "taskKey": "a", "taskType": "noop", "dependsOn": ["b"] },
                    { "taskKey": "b", "taskType": "noop", "dependsOn": ["a"] }
                  ]
                }
                """.formatted(UUID.randomUUID());

        HttpResponse<String> cycleResp = post("/api/v1/workflows", cyclic, Map.of());
        assertThat(cycleResp.statusCode()).isEqualTo(400);
        JsonNode cycleJson = objectMapper.readTree(cycleResp.body());
        assertThat(cycleJson.path("title").asString()).isEqualTo("DAG Validation Failed");
        assertThat(cycleJson.path("detail").asString()).contains("Cycle detected");

        String padding = "x".repeat(270_000);
        String oversized = """
                {
                  "name": "oversized-%s",
                  "description": "%s",
                  "tasks": [
                    { "taskKey": "only", "taskType": "noop", "dependsOn": [] }
                  ]
                }
                """.formatted(UUID.randomUUID(), padding);

        HttpResponse<String> oversizedResp = post("/api/v1/workflows", oversized, Map.of());
        assertThat(oversizedResp.statusCode()).isEqualTo(413);
        JsonNode oversizedJson = objectMapper.readTree(oversizedResp.body());
        assertThat(oversizedJson.path("title").asString()).isEqualTo("Payload Limit Exceeded");
        assertThat(oversizedJson.path("maxBytes").asInt()).isEqualTo(262_144);
    }

    @Test
    void submitsDiamondRunAndMaterializesReadyAndBlockedTasks() throws Exception {
        String wfName = "diamond-run-" + UUID.randomUUID();
        String workflow = """
                {
                  "name": "%s",
                  "tasks": [
                    { "taskKey": "root", "taskType": "init", "dependsOn": [] },
                    { "taskKey": "left", "taskType": "compute", "dependsOn": ["root"] },
                    { "taskKey": "right", "taskType": "compute", "dependsOn": ["root"] },
                    { "taskKey": "join", "taskType": "reduce", "dependsOn": ["left", "right"] }
                  ]
                }
                """.formatted(wfName);

        assertThat(post("/api/v1/workflows", workflow, Map.of()).statusCode()).isEqualTo(201);

        String runRequest = """
                {
                  "workflowName": "%s",
                  "input": { "batchId": "b-42" }
                }
                """.formatted(wfName);

        HttpResponse<String> submitResp = post("/api/v1/runs", runRequest, Map.of());
        assertThat(submitResp.statusCode()).isEqualTo(201);
        WorkflowRunResponse run = objectMapper.readValue(submitResp.body(), WorkflowRunResponse.class);

        assertThat(run.state()).isEqualTo(RunState.RUNNING);
        assertThat(run.rootRunId()).isEqualTo(run.id());
        assertThat(run.totalTaskCount()).isEqualTo(4);
        assertThat(run.nonTerminalTaskCount()).isEqualTo(4);

        Map<String, TaskInstanceSummaryView> byKey = run.tasks().stream()
                .collect(Collectors.toMap(TaskInstanceSummaryView::taskKey, t -> t));

        assertThat(byKey.get("root").state()).isEqualTo(TaskState.READY);
        assertThat(byKey.get("root").pendingDeps()).isZero();
        assertThat(byKey.get("root").readyAt()).isNotNull();

        assertThat(byKey.get("left").state()).isEqualTo(TaskState.BLOCKED);
        assertThat(byKey.get("left").pendingDeps()).isEqualTo(1);
        assertThat(byKey.get("left").readyAt()).isNull();

        assertThat(byKey.get("right").state()).isEqualTo(TaskState.BLOCKED);
        assertThat(byKey.get("right").pendingDeps()).isEqualTo(1);

        assertThat(byKey.get("join").state()).isEqualTo(TaskState.BLOCKED);
        assertThat(byKey.get("join").pendingDeps()).isEqualTo(2);

        for (TaskInstanceSummaryView task : run.tasks()) {
            assertThat(task.idempotencyKey()).isEqualTo(run.rootRunId() + ":" + task.taskKey());
        }

        HttpResponse<String> getRunResp = get("/api/v1/runs/" + run.id());
        assertThat(getRunResp.statusCode()).isEqualTo(200);
    }

    @Test
    void concurrentDuplicateIdempotentRunSubmissionsCreateSingleRunAndRejectMismatch() throws Exception {
        String wfName = "idemp-run-" + UUID.randomUUID();
        String workflow = """
                {
                  "name": "%s",
                  "tasks": [
                    { "taskKey": "step1", "taskType": "noop", "dependsOn": [] }
                  ]
                }
                """.formatted(wfName);
        assertThat(post("/api/v1/workflows", workflow, Map.of()).statusCode()).isEqualTo(201);

        String idempKey = "idem-" + UUID.randomUUID();
        String body = """
                {
                  "workflowName": "%s",
                  "idempotencyKey": "%s",
                  "input": { "order": 100 }
                }
                """.formatted(wfName, idempKey);

        int threads = 8;
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);

        try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
            List<Future<HttpResponse<String>>> futures = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    start.await();
                    return post("/api/v1/runs", body, Map.of());
                }));
            }
            ready.await();
            start.countDown();

            List<UUID> returnedRunIds = new ArrayList<>();
            int createdCount = 0;
            int okCount = 0;
            for (Future<HttpResponse<String>> f : futures) {
                HttpResponse<String> resp = f.get();
                if (resp.statusCode() == 201) {
                    createdCount++;
                } else if (resp.statusCode() == 200) {
                    okCount++;
                } else {
                    throw new AssertionError("Unexpected status " + resp.statusCode() + ": " + resp.body());
                }
                returnedRunIds.add(objectMapper.readValue(resp.body(), WorkflowRunResponse.class).id());
            }

            assertThat(createdCount).isEqualTo(1);
            assertThat(okCount).isEqualTo(threads - 1);
            assertThat(Set.copyOf(returnedRunIds)).hasSize(1);
        }

        Integer persistedCount = jdbcClient.sql(
                        "SELECT COUNT(*) FROM workflow_runs WHERE idempotency_key = :key")
                .param("key", idempKey)
                .query(Integer.class)
                .single();
        assertThat(persistedCount).isEqualTo(1);

        // Reusing the same idempotencyKey with a different input must return 409 Conflict
        String mismatchedBody = """
                {
                  "workflowName": "%s",
                  "idempotencyKey": "%s",
                  "input": { "order": 999 }
                }
                """.formatted(wfName, idempKey);
        HttpResponse<String> conflictResp = post("/api/v1/runs", mismatchedBody, Map.of());
        assertThat(conflictResp.statusCode()).isEqualTo(409);
        JsonNode conflictJson = objectMapper.readTree(conflictResp.body());
        assertThat(conflictJson.path("title").asString()).isEqualTo("Idempotency Key Conflict");
    }

    private HttpResponse<String> post(String path, String jsonBody, Map<String, String> headers) throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + port + path))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(jsonBody));
        headers.forEach(builder::header);
        return http.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> get(String path) throws Exception {
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + port + path))
                .GET()
                .build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }
}
