package com.hasse.server.engine;

import com.hasse.server.domain.TaskState;
import java.time.OffsetDateTime;
import java.util.UUID;

public sealed interface HeartbeatResult
        permits HeartbeatResult.Renewed, HeartbeatResult.AlreadyFinalized, HeartbeatResult.Rejected {

    record Renewed(
            UUID taskId,
            long fencingToken,
            long grantedLeaseMs,
            OffsetDateTime leaseExpiresAt,
            OffsetDateTime attemptDeadlineAt
    ) implements HeartbeatResult {
    }

    record AlreadyFinalized(
            UUID taskId,
            long fencingToken,
            TaskState currentTaskState
    ) implements HeartbeatResult {
    }

    record Rejected(
            UUID taskId,
            RejectionReason reason,
            TaskState currentTaskState,
            long currentFencingToken,
            String detail
    ) implements HeartbeatResult {
    }
}
