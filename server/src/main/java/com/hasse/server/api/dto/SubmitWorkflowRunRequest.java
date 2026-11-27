package com.hasse.server.api.dto;

import jakarta.validation.constraints.NotBlank;
import tools.jackson.databind.JsonNode;

public record SubmitWorkflowRunRequest(
        @NotBlank(message = "workflowName must not be blank")
        String workflowName,
        Integer version,
        String idempotencyKey,
        JsonNode input
) {
}
