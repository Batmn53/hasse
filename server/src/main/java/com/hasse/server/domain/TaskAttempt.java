package com.hasse.server.domain;

import java.time.OffsetDateTime;
import java.util.UUID;

public record TaskAttempt(
        UUID id,
        UUID taskInstanceId,
        UUID workflowRunId,
        int attemptNumber,
        long fencingToken,
        String workerId,
        AttemptStatus status,
        Boolean retryable,
        String errorCode,
        String errorMessage,
        String errorDetailsJson,
        Long scheduledDelayMs,
        OffsetDateTime startedAt,
        OffsetDateTime finishedAt
) {
}
