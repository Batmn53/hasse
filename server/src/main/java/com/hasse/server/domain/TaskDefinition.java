package com.hasse.server.domain;

import java.util.UUID;

public record TaskDefinition(
        UUID id,
        UUID workflowDefinitionId,
        String taskKey,
        String taskType,
        String defaultPayloadJson,
        int maxAttempts,
        long baseDelayMs,
        long maxDelayMs,
        long timeoutMs
) {
}
