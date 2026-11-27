package com.hasse.server.engine;

import com.hasse.server.domain.RunState;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;

public sealed interface FailureResult
        permits FailureResult.RetryScheduled,
                FailureResult.DeadLettered,
                FailureResult.DuplicateAcknowledged,
                FailureResult.Rejected {

    record RetryScheduled(
            UUID taskId,
            UUID workflowRunId,
            int attemptNumber,
            long delayMs,
            OffsetDateTime nextRetryAt
    ) implements FailureResult {
    }

    record DeadLettered(
            UUID taskId,
            UUID workflowRunId,
            UUID deadLetterId,
            List<UUID> cancelledDescendantIds,
            RunState resultingRunState
    ) implements FailureResult {
    }

    record DuplicateAcknowledged(
            UUID taskId,
            UUID workflowRunId,
            boolean wasRetryScheduled
    ) implements FailureResult {
    }

    record Rejected(
            UUID taskId,
            RejectionReason reason,
            String detail
    ) implements FailureResult {
    }
}
