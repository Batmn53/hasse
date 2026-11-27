package com.hasse.server.engine;

import java.time.OffsetDateTime;
import java.util.UUID;

public record ClaimedTask(
        UUID taskId,
        UUID attemptId,
        UUID workflowRunId,
        String taskKey,
        String taskType,
        String idempotencyKey,
        int replayEpoch,
        String inputPayloadJson,
        int attemptNumber,
        int maxAttempts,
        long timeoutMs,
        long fencingToken,
        String leaseOwner,
        long grantedLeaseMs,
        OffsetDateTime leaseExpiresAt,
        OffsetDateTime attemptDeadlineAt,
        OffsetDateTime claimedAt
) {
}
