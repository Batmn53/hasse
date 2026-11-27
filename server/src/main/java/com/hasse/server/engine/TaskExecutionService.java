package com.hasse.server.engine;

import com.hasse.server.config.HasseProperties;
import com.hasse.server.config.PayloadLimitValidator;
import com.hasse.server.domain.AttemptStatus;
import com.hasse.server.domain.DeadLetterFailureReason;
import com.hasse.server.domain.RunState;
import com.hasse.server.domain.TaskAttempt;
import com.hasse.server.domain.TaskState;
import com.hasse.server.engine.TaskExecutionRepository.LockedTaskState;
import com.hasse.server.engine.TaskExecutionRepository.RenewedLeaseRow;
import com.hasse.server.engine.TaskExecutionRepository.TaskHeader;
import com.hasse.server.engine.TaskExecutionRepository.TaskStateSnapshot;
import com.hasse.server.support.CanonicalJson;
import java.time.OffsetDateTime;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.springframework.stereotype.Service;
import tools.jackson.databind.JsonNode;

/**
 * Orchestrates PostgreSQL-backed task state transitions under global lock ordering,
 * fencing token validation, and exact {@code task_attempts}-backed idempotency checks.
 */
@Service
public class TaskExecutionService {

    private final TaskExecutionRepository repository;
    private final DeadlockRetryExecutor deadlockRetryExecutor;
    private final BackoffCalculator backoffCalculator;
    private final PayloadLimitValidator payloadLimitValidator;
    private final CanonicalJson canonicalJson;
    private final HasseProperties properties;

    public TaskExecutionService(
            TaskExecutionRepository repository,
            DeadlockRetryExecutor deadlockRetryExecutor,
            BackoffCalculator backoffCalculator,
            PayloadLimitValidator payloadLimitValidator,
            CanonicalJson canonicalJson,
            HasseProperties properties
    ) {
        this.repository = repository;
        this.deadlockRetryExecutor = deadlockRetryExecutor;
        this.backoffCalculator = backoffCalculator;
        this.payloadLimitValidator = payloadLimitValidator;
        this.canonicalJson = canonicalJson;
        this.properties = properties;
    }

    public List<ClaimedTask> claimTasks(String workerId, List<String> supportedTaskTypes, int requestedBatchSize) {
        if (workerId == null || workerId.isBlank()) {
            throw new IllegalArgumentException("workerId must not be blank");
        }
        if (supportedTaskTypes == null || supportedTaskTypes.isEmpty()) {
            throw new IllegalArgumentException("supportedTaskTypes must contain at least one non-blank task type");
        }
        List<String> normalizedTypes = supportedTaskTypes.stream()
                .filter(Objects::nonNull)
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .distinct()
                .toList();
        if (normalizedTypes.isEmpty()) {
            throw new IllegalArgumentException("supportedTaskTypes must contain at least one non-blank task type");
        }
        int effectiveBatch = requestedBatchSize <= 0
                ? properties.engine().defaultClaimBatchSize()
                : Math.min(requestedBatchSize, properties.engine().maxClaimBatchSize());

        return deadlockRetryExecutor.executeInTransaction(
                "claimTasks",
                () -> repository.claimBatch(
                        workerId.trim(),
                        normalizedTypes,
                        effectiveBatch,
                        properties.engine().leaseDurationMs()
                )
        );
    }

    public CompletionResult completeTask(
            UUID taskId,
            String workerId,
            long fencingToken,
            JsonNode outputPayload
    ) {
        validateWorkerAndToken(workerId, fencingToken);
        if (outputPayload != null && !outputPayload.isNull() && !outputPayload.isObject()) {
            throw new IllegalArgumentException("Task output payload must be a JSON object if provided");
        }
        String canonicalOutput = canonicalJson.canonicalize(outputPayload);
        payloadLimitValidator.validateTaskOutput(canonicalOutput);

        return deadlockRetryExecutor.executeInTransaction("completeTask", () -> {
            List<UUID> childIds = repository.findChildTaskIds(taskId);
            Set<UUID> toLock = new LinkedHashSet<>(1 + childIds.size());
            toLock.add(taskId);
            toLock.addAll(childIds);

            Map<UUID, LockedTaskState> locked = repository.lockTasksInOrder(toLock);
            LockedTaskState task = locked.get(taskId);
            if (task == null) {
                return new CompletionResult.Rejected(
                        taskId,
                        RejectionReason.TASK_NOT_FOUND,
                        "Task instance '%s' not found".formatted(taskId)
                );
            }

            Optional<UUID> updatedRunId = repository.transitionRunningToSucceeded(
                    taskId, workerId.trim(), fencingToken, canonicalOutput
            );
            if (updatedRunId.isEmpty()) {
                return diagnoseCompleteRejectionOrDuplicate(task, workerId.trim(), fencingToken, canonicalOutput);
            }

            repository.finishAttempt(
                    taskId, fencingToken, AttemptStatus.SUCCEEDED, null, null, null, null, null
            );

            List<UUID> satisfiedChildren = repository.markDependenciesSatisfied(taskId);
            List<UUID> newlyReadyChildren = repository.decrementChildrenPendingDeps(satisfiedChildren);
            RunState resultingRunState = repository.recordRunTaskSucceeded(updatedRunId.get());

            return new CompletionResult.Applied(taskId, updatedRunId.get(), newlyReadyChildren, resultingRunState);
        });
    }

    public FailureResult failTask(
            UUID taskId,
            String workerId,
            long fencingToken,
            boolean retryable,
            String errorCode,
            String errorMessage,
            JsonNode errorDetails
    ) {
        validateWorkerAndToken(workerId, fencingToken);
        String trimmedWorker = workerId.trim();
        String normalizedCode = errorCode == null || errorCode.isBlank() ? null : errorCode.trim();
        String normalizedMsg = errorMessage == null || errorMessage.isBlank() ? null : errorMessage;
        String errorDetailsJson = errorDetails == null || errorDetails.isNull()
                ? null
                : canonicalJson.canonicalize(errorDetails);

        return deadlockRetryExecutor.executeInTransaction("failTask", () -> {
            Optional<TaskHeader> headerOpt = repository.findTaskHeader(taskId);
            if (headerOpt.isEmpty()) {
                return new FailureResult.Rejected(
                        taskId,
                        RejectionReason.TASK_NOT_FOUND,
                        "Task instance '%s' not found".formatted(taskId)
                );
            }
            TaskHeader header = headerOpt.get();
            List<UUID> descendantIds = repository.findTransitiveDescendantIds(taskId);

            Set<UUID> toLock = new LinkedHashSet<>(1 + descendantIds.size());
            toLock.add(taskId);
            toLock.addAll(descendantIds);

            Map<UUID, LockedTaskState> locked = repository.lockTasksInOrder(toLock);
            LockedTaskState task = locked.get(taskId);
            if (task == null) {
                return new FailureResult.Rejected(
                        taskId,
                        RejectionReason.TASK_NOT_FOUND,
                        "Task instance '%s' not found".formatted(taskId)
                );
            }

            boolean leaseValid = task.state() == TaskState.RUNNING
                    && trimmedWorker.equals(task.leaseOwner())
                    && task.fencingToken() == fencingToken
                    && !task.leaseExpired()
                    && !task.deadlineExpired();
            if (!leaseValid) {
                return diagnoseFailRejectionOrDuplicate(
                        task, trimmedWorker, fencingToken, retryable, normalizedCode
                );
            }

            boolean willRetry = retryable && task.attemptCount() < task.maxAttempts();
            if (willRetry) {
                long delayMs = backoffCalculator.computeDelayMs(
                        task.attemptCount(), task.baseDelayMs(), task.maxDelayMs()
                );
                Optional<OffsetDateTime> nextRetryAt = repository.transitionRunningToRetryWait(
                        taskId, trimmedWorker, fencingToken, delayMs, normalizedCode, normalizedMsg
                );
                if (nextRetryAt.isEmpty()) {
                    LockedTaskState refreshed = repository.lockTasksInOrder(List.of(taskId)).get(taskId);
                    return diagnoseFailRejectionOrDuplicate(
                            refreshed, trimmedWorker, fencingToken, retryable, normalizedCode
                    );
                }
                repository.finishAttempt(
                        taskId,
                        fencingToken,
                        AttemptStatus.FAILED,
                        true,
                        normalizedCode,
                        normalizedMsg,
                        errorDetailsJson,
                        delayMs
                );
                return new FailureResult.RetryScheduled(
                        taskId,
                        header.workflowRunId(),
                        task.attemptCount(),
                        delayMs,
                        nextRetryAt.get()
                );
            }

            Optional<UUID> deadRunId = repository.transitionRunningToDead(
                    taskId, trimmedWorker, fencingToken, normalizedCode, normalizedMsg
            );
            if (deadRunId.isEmpty()) {
                LockedTaskState refreshed = repository.lockTasksInOrder(List.of(taskId)).get(taskId);
                return diagnoseFailRejectionOrDuplicate(
                        refreshed, trimmedWorker, fencingToken, retryable, normalizedCode
                );
            }

            repository.finishAttempt(
                    taskId,
                    fencingToken,
                    AttemptStatus.FAILED,
                    retryable,
                    normalizedCode,
                    normalizedMsg,
                    errorDetailsJson,
                    null
            );

            List<TaskAttempt> attemptHistory = repository.findAttemptsByTaskId(taskId);
            String snapshotJson = canonicalJson.canonicalizeObject(attemptHistory);
            DeadLetterFailureReason dlqReason = !retryable
                    ? DeadLetterFailureReason.PERMANENT_ERROR
                    : DeadLetterFailureReason.MAX_ATTEMPTS_EXCEEDED;
            UUID dlqId = repository.insertDeadLetterRecord(
                    taskId,
                    header.workflowRunId(),
                    header.workflowDefinitionId(),
                    header.taskKey(),
                    header.taskType(),
                    task.attemptCount(),
                    dlqReason,
                    normalizedCode,
                    normalizedMsg,
                    snapshotJson
            );

            List<UUID> cancelledDescendants = repository.cascadeBlockedDescendantsToCancelled(descendantIds);
            RunState resultingRunState = repository.recordRunTaskDead(
                    header.workflowRunId(), cancelledDescendants.size()
            );

            return new FailureResult.DeadLettered(
                    taskId,
                    header.workflowRunId(),
                    dlqId,
                    cancelledDescendants,
                    resultingRunState
            );
        });
    }

    public HeartbeatResult heartbeatTask(UUID taskId, String workerId, long fencingToken) {
        if (taskId == null) {
            throw new IllegalArgumentException("taskId must not be null");
        }
        validateWorkerAndToken(workerId, fencingToken);
        String trimmedWorker = workerId.trim();

        return deadlockRetryExecutor.executeInTransaction("heartbeatTask", () -> {
            Map<UUID, LockedTaskState> locked = repository.lockTasksInOrder(List.of(taskId));
            LockedTaskState task = locked.get(taskId);
            if (task == null) {
                return new HeartbeatResult.Rejected(
                        taskId,
                        RejectionReason.TASK_NOT_FOUND,
                        null,
                        0L,
                        "Task instance '%s' not found".formatted(taskId)
                );
            }

            boolean leaseValid = task.state() == TaskState.RUNNING
                    && trimmedWorker.equals(task.leaseOwner())
                    && task.fencingToken() == fencingToken
                    && !task.leaseExpired()
                    && !task.deadlineExpired();
            if (leaseValid) {
                Optional<RenewedLeaseRow> renewed = repository.renewLease(
                        taskId, trimmedWorker, fencingToken, properties.engine().leaseDurationMs()
                );
                if (renewed.isPresent()) {
                    RenewedLeaseRow row = renewed.get();
                    return new HeartbeatResult.Renewed(
                            row.taskId(),
                            row.fencingToken(),
                            row.grantedLeaseMs(),
                            row.leaseExpiresAt(),
                            row.attemptDeadlineAt()
                    );
                }
            }

            Optional<TaskAttempt> attemptOpt = repository.findAttemptByTaskAndToken(taskId, fencingToken);
            if (attemptOpt.isPresent()) {
                TaskAttempt attempt = attemptOpt.get();
                if ((attempt.status() == AttemptStatus.SUCCEEDED || attempt.status() == AttemptStatus.FAILED)
                        && trimmedWorker.equals(attempt.workerId())) {
                    return new HeartbeatResult.AlreadyFinalized(taskId, fencingToken, task.state());
                }
                if (attempt.status() == AttemptStatus.CANCELLED) {
                    return new HeartbeatResult.Rejected(
                            taskId,
                            RejectionReason.TASK_CANCELLED,
                            task.state(),
                            task.fencingToken(),
                            "Task was cancelled while attempt with token %d was active".formatted(fencingToken)
                    );
                }
                if (attempt.status() == AttemptStatus.TIMED_OUT) {
                    return new HeartbeatResult.Rejected(
                            taskId,
                            RejectionReason.TASK_TIMED_OUT,
                            task.state(),
                            task.fencingToken(),
                            "Attempt with token %d already timed out".formatted(fencingToken)
                    );
                }
                if (attempt.status() == AttemptStatus.LEASE_EXPIRED) {
                    return new HeartbeatResult.Rejected(
                            taskId,
                            RejectionReason.LEASE_EXPIRED,
                            task.state(),
                            task.fencingToken(),
                            "Attempt with token %d already expired".formatted(fencingToken)
                    );
                }
            }

            RejectionReason reason = classifyCurrentStateRejection(task, trimmedWorker, fencingToken);
            return new HeartbeatResult.Rejected(
                    taskId,
                    reason,
                    task.state(),
                    task.fencingToken(),
                    "Heartbeat rejected (%s) for task state=%s, currentToken=%d, providedToken=%d"
                            .formatted(reason, task.state(), task.fencingToken(), fencingToken)
            );
        });
    }

    public Optional<TaskStateSnapshot> findTaskStateSnapshot(UUID taskId) {
        return repository.findTaskStateSnapshot(taskId);
    }

    public List<UUID> promoteDueRetries(int batchSize) {
        if (batchSize < 1) {
            throw new IllegalArgumentException("batchSize must be >= 1");
        }
        return deadlockRetryExecutor.executeInTransaction(
                "promoteDueRetries",
                () -> repository.promoteDueRetries(batchSize)
        );
    }

    private CompletionResult diagnoseCompleteRejectionOrDuplicate(
            LockedTaskState task,
            String workerId,
            long fencingToken,
            String canonicalOutput
    ) {
        Optional<TaskAttempt> attemptOpt = repository.findAttemptByTaskAndToken(task.id(), fencingToken);
        if (attemptOpt.isPresent()) {
            TaskAttempt attempt = attemptOpt.get();
            if (attempt.status() == AttemptStatus.SUCCEEDED && workerId.equals(attempt.workerId())) {
                String storedCanonical = task.outputPayloadJson() == null
                        ? "{}"
                        : canonicalJson.canonicalize(canonicalJson.parseTree(task.outputPayloadJson()));
                if (storedCanonical.equals(canonicalOutput)) {
                    return new CompletionResult.DuplicateAcknowledged(task.id(), task.workflowRunId());
                }
                return new CompletionResult.Rejected(
                        task.id(),
                        RejectionReason.CONFLICTING_DUPLICATE_OPERATION,
                        "Task already SUCCEEDED under token %d with a different output payload".formatted(fencingToken)
                );
            }
            if (attempt.status() == AttemptStatus.FAILED) {
                return new CompletionResult.Rejected(
                        task.id(),
                        RejectionReason.CONFLICTING_DUPLICATE_OPERATION,
                        "Cannot complete task: attempt with token %d already recorded FAILED".formatted(fencingToken)
                );
            }
            if (attempt.status() == AttemptStatus.CANCELLED) {
                return new CompletionResult.Rejected(
                        task.id(),
                        RejectionReason.TASK_CANCELLED,
                        "Task was cancelled while attempt with token %d was active".formatted(fencingToken)
                );
            }
            if (attempt.status() == AttemptStatus.TIMED_OUT) {
                return new CompletionResult.Rejected(
                        task.id(),
                        RejectionReason.TASK_TIMED_OUT,
                        "Attempt with token %d already timed out".formatted(fencingToken)
                );
            }
            if (attempt.status() == AttemptStatus.LEASE_EXPIRED) {
                return new CompletionResult.Rejected(
                        task.id(),
                        RejectionReason.LEASE_EXPIRED,
                        "Attempt with token %d already expired".formatted(fencingToken)
                );
            }
        }

        RejectionReason reason = classifyCurrentStateRejection(task, workerId, fencingToken);
        return new CompletionResult.Rejected(
                task.id(),
                reason,
                "Complete rejected (%s) for task state=%s, currentToken=%d, providedToken=%d"
                        .formatted(reason, task.state(), task.fencingToken(), fencingToken)
        );
    }

    private FailureResult diagnoseFailRejectionOrDuplicate(
            LockedTaskState task,
            String workerId,
            long fencingToken,
            boolean retryable,
            String normalizedCode
    ) {
        Optional<TaskAttempt> attemptOpt = repository.findAttemptByTaskAndToken(task.id(), fencingToken);
        if (attemptOpt.isPresent()) {
            TaskAttempt attempt = attemptOpt.get();
            if (attempt.status() == AttemptStatus.FAILED && workerId.equals(attempt.workerId())) {
                if (Boolean.valueOf(retryable).equals(attempt.retryable())
                        && Objects.equals(normalizedCode, attempt.errorCode())) {
                    return new FailureResult.DuplicateAcknowledged(
                            task.id(),
                            task.workflowRunId(),
                            attempt.scheduledDelayMs() != null
                    );
                }
                return new FailureResult.Rejected(
                        task.id(),
                        RejectionReason.CONFLICTING_DUPLICATE_OPERATION,
                        "Attempt with token %d already FAILED with different retryable/errorCode parameters"
                                .formatted(fencingToken)
                );
            }
            if (attempt.status() == AttemptStatus.SUCCEEDED) {
                return new FailureResult.Rejected(
                        task.id(),
                        RejectionReason.CONFLICTING_DUPLICATE_OPERATION,
                        "Cannot fail task: attempt with token %d already SUCCEEDED".formatted(fencingToken)
                );
            }
            if (attempt.status() == AttemptStatus.CANCELLED) {
                return new FailureResult.Rejected(
                        task.id(),
                        RejectionReason.TASK_CANCELLED,
                        "Task was cancelled while attempt with token %d was active".formatted(fencingToken)
                );
            }
            if (attempt.status() == AttemptStatus.TIMED_OUT) {
                return new FailureResult.Rejected(
                        task.id(),
                        RejectionReason.TASK_TIMED_OUT,
                        "Attempt with token %d already timed out".formatted(fencingToken)
                );
            }
            if (attempt.status() == AttemptStatus.LEASE_EXPIRED) {
                return new FailureResult.Rejected(
                        task.id(),
                        RejectionReason.LEASE_EXPIRED,
                        "Attempt with token %d already expired".formatted(fencingToken)
                );
            }
        }

        RejectionReason reason = classifyCurrentStateRejection(task, workerId, fencingToken);
        return new FailureResult.Rejected(
                task.id(),
                reason,
                "Fail rejected (%s) for task state=%s, currentToken=%d, providedToken=%d"
                        .formatted(reason, task.state(), task.fencingToken(), fencingToken)
        );
    }

    private RejectionReason classifyCurrentStateRejection(
            LockedTaskState task,
            String workerId,
            long fencingToken
    ) {
        if (task.state() == TaskState.CANCELLED) {
            return RejectionReason.TASK_CANCELLED;
        }
        if (task.state() != TaskState.RUNNING) {
            if (task.fencingToken() > fencingToken) {
                return RejectionReason.STALE_FENCING_TOKEN;
            }
            return RejectionReason.INVALID_TASK_STATE;
        }
        if (task.fencingToken() != fencingToken) {
            return RejectionReason.STALE_FENCING_TOKEN;
        }
        if (!workerId.equals(task.leaseOwner())) {
            return RejectionReason.WORKER_MISMATCH;
        }
        if (task.deadlineExpired()) {
            return RejectionReason.TASK_TIMED_OUT;
        }
        if (task.leaseExpired()) {
            return RejectionReason.LEASE_EXPIRED;
        }
        return RejectionReason.INVALID_TASK_STATE;
    }

    private void validateWorkerAndToken(String workerId, long fencingToken) {
        if (workerId == null || workerId.isBlank()) {
            throw new IllegalArgumentException("workerId must not be blank");
        }
        if (fencingToken < 1) {
            throw new IllegalArgumentException("fencingToken must be >= 1");
        }
    }
}
