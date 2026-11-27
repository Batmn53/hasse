package com.hasse.server.api;

import com.hasse.server.api.dto.SubmitWorkflowRunRequest;
import com.hasse.server.api.dto.WorkflowRunResponse;
import com.hasse.server.api.dto.WorkflowRunResponse.TaskInstanceSummaryView;
import com.hasse.server.domain.TaskInstance;
import com.hasse.server.domain.WorkflowRun;
import com.hasse.server.engine.WorkflowCancellationService;
import com.hasse.server.service.WorkflowRunService;
import com.hasse.server.service.WorkflowRunService.RunDetails;
import com.hasse.server.service.WorkflowRunService.SubmissionResult;
import com.hasse.server.support.CanonicalJson;
import jakarta.validation.Valid;
import java.net.URI;
import java.util.List;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/runs")
public class WorkflowRunController {

    private final WorkflowRunService service;
    private final WorkflowCancellationService cancellationService;
    private final CanonicalJson canonicalJson;

    public WorkflowRunController(
            WorkflowRunService service,
            WorkflowCancellationService cancellationService,
            CanonicalJson canonicalJson
    ) {
        this.service = service;
        this.cancellationService = cancellationService;
        this.canonicalJson = canonicalJson;
    }

    @PostMapping
    public ResponseEntity<WorkflowRunResponse> submitRun(
            @Valid @RequestBody SubmitWorkflowRunRequest request,
            @RequestHeader(value = "Idempotency-Key", required = false) String headerIdempotencyKey
    ) {
        SubmissionResult result = service.submitRun(request, headerIdempotencyKey);
        WorkflowRunResponse response = toResponse(result.run(), result.tasks());
        if (result.created()) {
            return ResponseEntity.created(URI.create("/api/v1/runs/" + response.id())).body(response);
        }
        return ResponseEntity.ok(response);
    }

    @GetMapping("/{runId}")
    public WorkflowRunResponse getRun(@PathVariable UUID runId) {
        RunDetails details = service.getRun(runId);
        return toResponse(details.run(), details.tasks());
    }

    @PostMapping("/{runId}/cancel")
    public WorkflowRunResponse cancelRun(@PathVariable UUID runId) {
        RunDetails details = cancellationService.cancelRun(runId);
        return toResponse(details.run(), details.tasks());
    }

    private WorkflowRunResponse toResponse(WorkflowRun run, List<TaskInstance> tasks) {
        List<TaskInstanceSummaryView> taskViews = tasks.stream()
                .map(t -> new TaskInstanceSummaryView(
                        t.id(),
                        t.taskKey(),
                        t.taskType(),
                        t.state(),
                        t.pendingDeps(),
                        t.idempotencyKey(),
                        t.replayEpoch(),
                        t.attemptCount(),
                        t.maxAttempts(),
                        t.fencingToken(),
                        t.leaseOwner(),
                        t.cancelReason(),
                        t.readyAt(),
                        t.completedAt()
                ))
                .toList();

        return new WorkflowRunResponse(
                run.id(),
                run.rootRunId(),
                run.replayedFromRunId(),
                run.replayEpoch(),
                run.workflowDefinitionId(),
                run.state(),
                run.idempotencyKey(),
                canonicalJson.parseTree(run.inputPayloadJson()),
                run.totalTaskCount(),
                run.nonTerminalTaskCount(),
                run.succeededTaskCount(),
                run.deadTaskCount(),
                run.cancelledTaskCount(),
                run.createdAt(),
                run.startedAt(),
                run.completedAt(),
                taskViews
        );
    }
}
