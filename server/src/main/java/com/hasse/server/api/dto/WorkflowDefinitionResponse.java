package com.hasse.server.api.dto;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;
import tools.jackson.databind.JsonNode;

public record WorkflowDefinitionResponse(
        UUID id,
        String name,
        int version,
        String description,
        String checksum,
        OffsetDateTime createdAt,
        List<TaskDefinitionView> tasks
) {

    public record TaskDefinitionView(
            UUID id,
            String taskKey,
            String taskType,
            JsonNode defaultPayload,
            List<String> dependsOn,
            int maxAttempts,
            long baseDelayMs,
            long maxDelayMs,
            long timeoutMs
    ) {
    }
}
