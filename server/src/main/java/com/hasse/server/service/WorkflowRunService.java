package com.hasse.server.service;

import com.hasse.server.api.dto.SubmitWorkflowRunRequest;
import com.hasse.server.config.PayloadLimitValidator;
import com.hasse.server.domain.TaskDefinition;
import com.hasse.server.domain.TaskDependencyEdge;
import com.hasse.server.domain.TaskInstance;
import com.hasse.server.domain.TaskState;
import com.hasse.server.domain.WorkflowDefinition;
import com.hasse.server.domain.WorkflowRun;
import com.hasse.server.persistence.WorkflowDefinitionRepository;
import com.hasse.server.persistence.WorkflowRunRepository;
import com.hasse.server.persistence.WorkflowRunRepository.TaskInstanceDependencySeed;
import com.hasse.server.persistence.WorkflowRunRepository.TaskInstanceSeed;
import com.hasse.server.support.CanonicalJson;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

@Service
public class WorkflowRunService {

    private final WorkflowDefinitionRepository definitionRepository;
    private final WorkflowRunRepository runRepository;
    private final PayloadLimitValidator payloadLimitValidator;
    private final CanonicalJson canonicalJson;
    private final ObjectMapper objectMapper;

    public WorkflowRunService(
            WorkflowDefinitionRepository definitionRepository,
            WorkflowRunRepository runRepository,
            PayloadLimitValidator payloadLimitValidator,
            CanonicalJson canonicalJson,
            ObjectMapper objectMapper
    ) {
        this.definitionRepository = definitionRepository;
        this.runRepository = runRepository;
        this.payloadLimitValidator = payloadLimitValidator;
        this.canonicalJson = canonicalJson;
        this.objectMapper = objectMapper;
    }

    @Transactional
    public SubmissionResult submitRun(SubmitWorkflowRunRequest request, String headerIdempotencyKey) {
        String resolvedKey = resolveIdempotencyKey(request.idempotencyKey(), headerIdempotencyKey);

        JsonNode inputNode = request.input();
        if (inputNode != null && !inputNode.isNull() && !inputNode.isObject()) {
            throw new IllegalArgumentException("Run input must be a JSON object if provided");
        }
        String canonicalInputJson = canonicalJson.canonicalize(inputNode);
        payloadLimitValidator.validateRunInput(canonicalInputJson);

        String workflowName = request.workflowName().trim();
        WorkflowDefinition definition = request.version() != null
                ? definitionRepository.findByNameAndVersion(workflowName, request.version())
                .orElseThrow(() -> new ResourceNotFoundException(
                        "Workflow '%s' version %d not found".formatted(workflowName, request.version())))
                : definitionRepository.findLatestByName(workflowName)
                .orElseThrow(() -> new ResourceNotFoundException(
                        "Workflow '%s' not found".formatted(workflowName)));

        String requestFingerprint = resolvedKey == null
                ? null
                : canonicalJson.sha256Hex(definition.id() + ":" + canonicalInputJson);
        UUID candidateRunId = UUID.randomUUID();
        List<TaskDefinition> taskDefs = definition.tasks();

        Optional<UUID> insertedRunId = runRepository.insertRunIfAbsent(
                candidateRunId,
                definition.id(),
                resolvedKey,
                requestFingerprint,
                canonicalInputJson,
                taskDefs.size()
        );

        if (insertedRunId.isEmpty()) {
            WorkflowRun existing = runRepository.findByIdempotencyKey(resolvedKey)
                    .orElseThrow(() -> new IllegalStateException(
                            "Idempotency conflict detected but existing run missing for key " + resolvedKey
                    ));
            if (!requestFingerprint.equals(existing.requestFingerprint())) {
                throw new IdempotencyConflictException(
                        resolvedKey,
                        "Idempotency key '%s' was already used with a different workflow definition or input payload"
                                .formatted(resolvedKey)
                );
            }
            List<TaskInstance> existingTasks = runRepository.findTaskInstancesByRunId(existing.id());
            return new SubmissionResult(existing, existingTasks, false);
        }

        UUID runId = insertedRunId.get();
        // Root run ID equals initial run ID; recovery runs inherit rootRunId so
        // task idempotency keys stay stable across Option R2 replays.
        UUID rootRunId = runId;

        Map<String, Integer> inDegreeByKey = new HashMap<>();
        for (TaskDefinition taskDef : taskDefs) {
            inDegreeByKey.put(taskDef.taskKey(), 0);
        }
        for (TaskDependencyEdge edge : definition.dependencies()) {
            inDegreeByKey.compute(edge.childTaskKey(), (k, v) -> (v == null ? 0 : v) + 1);
        }

        Map<String, UUID> taskInstanceIdsByKey = new HashMap<>(taskDefs.size() * 2);
        List<TaskInstanceSeed> taskSeeds = new ArrayList<>(taskDefs.size());
        for (TaskDefinition taskDef : taskDefs) {
            UUID taskInstanceId = UUID.randomUUID();
            taskInstanceIdsByKey.put(taskDef.taskKey(), taskInstanceId);

            int pendingDeps = inDegreeByKey.getOrDefault(taskDef.taskKey(), 0);
            TaskState initialState = pendingDeps == 0 ? TaskState.READY : TaskState.BLOCKED;
            String taskIdempotencyKey = rootRunId + ":" + taskDef.taskKey();
            String mergedPayload = mergeTaskInput(taskDef.defaultPayloadJson(), canonicalInputJson);

            taskSeeds.add(new TaskInstanceSeed(
                    taskInstanceId,
                    runId,
                    taskDef.taskKey(),
                    taskDef.taskType(),
                    initialState,
                    pendingDeps,
                    taskIdempotencyKey,
                    0,
                    mergedPayload,
                    taskDef.maxAttempts(),
                    taskDef.baseDelayMs(),
                    taskDef.maxDelayMs(),
                    taskDef.timeoutMs()
            ));
        }

        List<TaskInstanceDependencySeed> depSeeds = new ArrayList<>(definition.dependencies().size());
        for (TaskDependencyEdge edge : definition.dependencies()) {
            UUID parentId = taskInstanceIdsByKey.get(edge.parentTaskKey());
            UUID childId = taskInstanceIdsByKey.get(edge.childTaskKey());
            depSeeds.add(new TaskInstanceDependencySeed(runId, parentId, childId));
        }

        runRepository.insertTaskInstances(taskSeeds);
        runRepository.insertTaskInstanceDependencies(depSeeds);

        WorkflowRun createdRun = runRepository.findById(runId)
                .orElseThrow(() -> new IllegalStateException("Inserted workflow run not found: " + runId));
        List<TaskInstance> createdTasks = runRepository.findTaskInstancesByRunId(runId);
        return new SubmissionResult(createdRun, createdTasks, true);
    }

    @Transactional(readOnly = true)
    public RunDetails getRun(UUID runId) {
        WorkflowRun run = runRepository.findById(runId)
                .orElseThrow(() -> new ResourceNotFoundException("Workflow run '%s' not found".formatted(runId)));
        List<TaskInstance> tasks = runRepository.findTaskInstancesByRunId(runId);
        return new RunDetails(run, tasks);
    }

    private String resolveIdempotencyKey(String bodyKey, String headerKey) {
        String trimmedBody = bodyKey == null || bodyKey.isBlank() ? null : bodyKey.trim();
        String trimmedHeader = headerKey == null || headerKey.isBlank() ? null : headerKey.trim();
        if (trimmedBody != null && trimmedHeader != null && !trimmedBody.equals(trimmedHeader)) {
            throw new IllegalArgumentException(
                    "Conflicting idempotency keys provided in request body and Idempotency-Key header"
            );
        }
        String chosen = trimmedBody != null ? trimmedBody : trimmedHeader;
        if (chosen != null && chosen.length() > 255) {
            throw new IllegalArgumentException("idempotencyKey must not exceed 255 characters");
        }
        return chosen;
    }

    private String mergeTaskInput(String defaultPayloadJson, String runInputJson) {
        JsonNode defaults = canonicalJson.parseTree(defaultPayloadJson);
        JsonNode runInput = canonicalJson.parseTree(runInputJson);
        ObjectNode merged = objectMapper.createObjectNode();
        if (defaults.isObject()) {
            for (var entry : defaults.properties()) {
                merged.set(entry.getKey(), entry.getValue());
            }
        }
        if (runInput.isObject()) {
            for (var entry : runInput.properties()) {
                merged.set(entry.getKey(), entry.getValue());
            }
        }
        return canonicalJson.canonicalize(merged);
    }

    public record SubmissionResult(WorkflowRun run, List<TaskInstance> tasks, boolean created) {
    }

    public record RunDetails(WorkflowRun run, List<TaskInstance> tasks) {
    }
}
