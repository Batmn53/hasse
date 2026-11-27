package com.hasse.server.api.dto;

import com.hasse.server.domain.CancelReason;
import com.hasse.server.domain.RunState;
import com.hasse.server.domain.TaskState;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;
import tools.jackson.databind.JsonNode;

public record WorkflowRunResponse(
        UUID id,
        UUID rootRunId,
        UUID replayedFromRunId,
        int replayEpoch,
        UUID workflowDefinitionId,
        RunState state,
        String idempotencyKey,
        JsonNode input,
        int totalTaskCount,
        int nonTerminalTaskCount,
        int succeededTaskCount,
        int deadTaskCount,
        int cancelledTaskCount,
        OffsetDateTime createdAt,
        OffsetDateTime startedAt,
        OffsetDateTime completedAt,
        List<TaskInstanceSummaryView> tasks
) {

    public record TaskInstanceSummaryView(
            UUID id,
            String taskKey,
            String taskType,
            TaskState state,
            int pendingDeps,
            String idempotencyKey,
            int replayEpoch,
            int attemptCount,
            int maxAttempts,
            long fencingToken,
            String leaseOwner,
            CancelReason cancelReason,
            OffsetDateTime readyAt,
            OffsetDateTime completedAt
    ) {
    }
}
