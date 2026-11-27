package com.hasse.server.domain;

import java.time.OffsetDateTime;
import java.util.UUID;

public record WorkflowRun(
        UUID id,
        UUID rootRunId,
        UUID replayedFromRunId,
        int replayEpoch,
        UUID workflowDefinitionId,
        RunState state,
        String idempotencyKey,
        String requestFingerprint,
        String inputPayloadJson,
        int totalTaskCount,
        int nonTerminalTaskCount,
        int succeededTaskCount,
        int deadTaskCount,
        int cancelledTaskCount,
        OffsetDateTime createdAt,
        OffsetDateTime startedAt,
        OffsetDateTime completedAt,
        OffsetDateTime updatedAt
) {
}
