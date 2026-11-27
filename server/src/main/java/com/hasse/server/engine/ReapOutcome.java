package com.hasse.server.engine;

import com.hasse.server.domain.AttemptStatus;
import com.hasse.server.domain.TaskState;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;

public sealed interface ReapOutcome
        permits ReapOutcome.ReclaimedToReady,
                ReapOutcome.ScheduledRetry,
                ReapOutcome.DeadLettered,
                ReapOutcome.Skipped {

    UUID taskId();

    record ReclaimedToReady(
            UUID taskId,
            UUID workflowRunId,
            long newFencingToken,
            AttemptStatus attemptStatus
    ) implements ReapOutcome {
    }

    record ScheduledRetry(
            UUID taskId,
            UUID workflowRunId,
            long newFencingToken,
            AttemptStatus attemptStatus,
            long delayMs,
            OffsetDateTime nextRetryAt
    ) implements ReapOutcome {
    }

    record DeadLettered(
            UUID taskId,
            UUID workflowRunId,
            UUID deadLetterId,
            AttemptStatus attemptStatus,
            List<UUID> cancelledDescendantIds
    ) implements ReapOutcome {
    }

    record Skipped(
            UUID taskId,
            TaskState currentState,
            String reason
    ) implements ReapOutcome {
    }
}
