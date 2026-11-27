package com.hasse.server.service;

import com.hasse.server.api.dto.CreateWorkflowRequest;
import com.hasse.server.dag.DagValidator;
import com.hasse.server.dag.ValidatedDag;
import com.hasse.server.domain.TaskDefinition;
import com.hasse.server.domain.TaskDependencyEdge;
import com.hasse.server.domain.WorkflowDefinition;
import com.hasse.server.persistence.WorkflowDefinitionRepository;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class WorkflowDefinitionService {

    private final DagValidator dagValidator;
    private final WorkflowDefinitionRepository repository;

    public WorkflowDefinitionService(DagValidator dagValidator, WorkflowDefinitionRepository repository) {
        this.dagValidator = dagValidator;
        this.repository = repository;
    }

    @Transactional
    public RegistrationResult register(CreateWorkflowRequest request) {
        ValidatedDag validated = dagValidator.validate(request);

        repository.acquireNameLock(validated.name());

        Optional<WorkflowDefinition> latest = repository.findLatestByName(validated.name());
        if (latest.isPresent() && latest.get().checksum().equals(validated.checksum())) {
            return new RegistrationResult(latest.get(), false);
        }

        int nextVersion = latest.map(def -> def.version() + 1).orElse(1);
        UUID definitionId = UUID.randomUUID();

        repository.insertDefinitionHeader(
                definitionId,
                validated.name(),
                nextVersion,
                validated.description(),
                validated.canonicalDefinitionJson(),
                validated.checksum()
        );

        List<TaskDefinition> taskDefs = validated.tasks().stream()
                .map(t -> new TaskDefinition(
                        UUID.randomUUID(),
                        definitionId,
                        t.taskKey(),
                        t.taskType(),
                        t.defaultPayloadJson(),
                        t.maxAttempts(),
                        t.baseDelayMs(),
                        t.maxDelayMs(),
                        t.timeoutMs()
                ))
                .toList();
        repository.insertTaskDefinitions(taskDefs);

        List<TaskDependencyEdge> edges = validated.edges().stream()
                .map(e -> new TaskDependencyEdge(definitionId, e.parentTaskKey(), e.childTaskKey()))
                .toList();
        repository.insertTaskDependencies(edges);

        WorkflowDefinition created = repository.findById(definitionId)
                .orElseThrow(() -> new IllegalStateException("Inserted workflow definition not found: " + definitionId));
        return new RegistrationResult(created, true);
    }

    @Transactional(readOnly = true)
    public WorkflowDefinition getLatest(String name) {
        return repository.findLatestByName(name)
                .orElseThrow(() -> new ResourceNotFoundException("Workflow '%s' not found".formatted(name)));
    }

    @Transactional(readOnly = true)
    public WorkflowDefinition getByVersion(String name, int version) {
        return repository.findByNameAndVersion(name, version)
                .orElseThrow(() -> new ResourceNotFoundException(
                        "Workflow '%s' version %d not found".formatted(name, version)
                ));
    }

    public record RegistrationResult(WorkflowDefinition definition, boolean created) {
    }
}
