package com.hasse.server.engine;

import com.hasse.server.domain.RunState;
import java.util.List;
import java.util.UUID;

public sealed interface CompletionResult
        permits CompletionResult.Applied, CompletionResult.DuplicateAcknowledged, CompletionResult.Rejected {

    record Applied(
            UUID taskId,
            UUID workflowRunId,
            List<UUID> newlyReadyChildIds,
            RunState resultingRunState
    ) implements CompletionResult {
    }

    record DuplicateAcknowledged(
            UUID taskId,
            UUID workflowRunId
    ) implements CompletionResult {
    }

    record Rejected(
            UUID taskId,
            RejectionReason reason,
            String detail
    ) implements CompletionResult {
    }
}
