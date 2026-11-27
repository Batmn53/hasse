package com.hasse.server.domain;

import java.util.UUID;

public record TaskDependencyEdge(
        UUID workflowDefinitionId,
        String parentTaskKey,
        String childTaskKey
) {
}
