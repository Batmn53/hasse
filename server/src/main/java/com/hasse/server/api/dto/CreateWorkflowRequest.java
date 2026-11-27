package com.hasse.server.api.dto;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.util.List;
import tools.jackson.databind.JsonNode;

public record CreateWorkflowRequest(
        @NotBlank(message = "workflow name must not be blank")
        String name,
        String description,
        @NotNull(message = "tasks list must not be null")
        List<@Valid TaskSpec> tasks
) {

    public record TaskSpec(
            String taskKey,
            String taskType,
            JsonNode defaultPayload,
            List<String> dependsOn,
            RetryPolicySpec retryPolicy,
            Long timeoutMs
    ) {
    }

    public record RetryPolicySpec(
            Integer maxAttempts,
            Long baseDelayMs,
            Long maxDelayMs
    ) {
    }
}
