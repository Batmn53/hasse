package com.hasse.server.api;

import com.hasse.server.api.dto.CreateWorkflowRequest;
import com.hasse.server.api.dto.WorkflowDefinitionResponse;
import com.hasse.server.api.dto.WorkflowDefinitionResponse.TaskDefinitionView;
import com.hasse.server.domain.TaskDefinition;
import com.hasse.server.domain.TaskDependencyEdge;
import com.hasse.server.domain.WorkflowDefinition;
import com.hasse.server.service.WorkflowDefinitionService;
import com.hasse.server.service.WorkflowDefinitionService.RegistrationResult;
import com.hasse.server.support.CanonicalJson;
import jakarta.validation.Valid;
import java.net.URI;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/workflows")
public class WorkflowController {

    private final WorkflowDefinitionService service;
    private final CanonicalJson canonicalJson;

    public WorkflowController(WorkflowDefinitionService service, CanonicalJson canonicalJson) {
        this.service = service;
        this.canonicalJson = canonicalJson;
    }

    @PostMapping
    public ResponseEntity<WorkflowDefinitionResponse> register(@Valid @RequestBody CreateWorkflowRequest request) {
        RegistrationResult result = service.register(request);
        WorkflowDefinitionResponse body = toResponse(result.definition());
        if (result.created()) {
            URI location = URI.create("/api/v1/workflows/%s/versions/%d".formatted(body.name(), body.version()));
            return ResponseEntity.created(location).body(body);
        }
        return ResponseEntity.status(HttpStatus.OK).body(body);
    }

    @GetMapping("/{name}")
    public WorkflowDefinitionResponse getLatest(@PathVariable String name) {
        return toResponse(service.getLatest(name));
    }

    @GetMapping("/{name}/versions/{version}")
    public WorkflowDefinitionResponse getVersion(@PathVariable String name, @PathVariable int version) {
        return toResponse(service.getByVersion(name, version));
    }

    private WorkflowDefinitionResponse toResponse(WorkflowDefinition def) {
        Map<String, List<String>> parentsByChild = new HashMap<>();
        for (TaskDependencyEdge edge : def.dependencies()) {
            parentsByChild.computeIfAbsent(edge.childTaskKey(), k -> new ArrayList<>()).add(edge.parentTaskKey());
        }

        List<TaskDefinitionView> taskViews = new ArrayList<>(def.tasks().size());
        for (TaskDefinition task : def.tasks()) {
            List<String> deps = parentsByChild.getOrDefault(task.taskKey(), List.of());
            taskViews.add(new TaskDefinitionView(
                    task.id(),
                    task.taskKey(),
                    task.taskType(),
                    canonicalJson.parseTree(task.defaultPayloadJson()),
                    List.copyOf(deps),
                    task.maxAttempts(),
                    task.baseDelayMs(),
                    task.maxDelayMs(),
                    task.timeoutMs()
            ));
        }

        return new WorkflowDefinitionResponse(
                def.id(),
                def.name(),
                def.version(),
                def.description(),
                def.checksum(),
                def.createdAt(),
                taskViews
        );
    }
}
