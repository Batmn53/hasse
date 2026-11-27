package com.hasse.server.domain;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;

public record WorkflowDefinition(
        UUID id,
        String name,
        int version,
        String description,
        String definitionJson,
        String checksum,
        OffsetDateTime createdAt,
        List<TaskDefinition> tasks,
        List<TaskDependencyEdge> dependencies
) {
}
