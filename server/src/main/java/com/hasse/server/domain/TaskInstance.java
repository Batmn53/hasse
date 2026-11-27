package com.hasse.server.domain;

import java.time.OffsetDateTime;
import java.util.UUID;

public record TaskInstance(
        UUID id,
        UUID workflowRunId,
        String taskKey,
        String taskType,
        TaskState state,
        int pendingDeps,
        String idempotencyKey,
        int replayEpoch,
        String inputPayloadJson,
        String outputPayloadJson,
        int attemptCount,
        int maxAttempts,
        long baseDelayMs,
        long maxDelayMs,
        long timeoutMs,
        long fencingToken,
        String leaseOwner,
        OffsetDateTime leaseExpiresAt,
        OffsetDateTime attemptDeadlineAt,
        OffsetDateTime nextRetryAt,
        CancelReason cancelReason,
        String lastErrorCode,
        String lastErrorMessage,
        OffsetDateTime readyAt,
        OffsetDateTime claimedAt,
        OffsetDateTime completedAt,
        OffsetDateTime createdAt,
        OffsetDateTime updatedAt
) {
}
