package com.hasse.server.engine;

import com.hasse.server.config.HasseProperties;
import com.hasse.server.domain.AttemptStatus;
import com.hasse.server.domain.DeadLetterFailureReason;
import com.hasse.server.domain.TaskAttempt;
import com.hasse.server.domain.TaskState;
import com.hasse.server.engine.TaskExecutionRepository.LockedTaskState;
import com.hasse.server.engine.TaskExecutionRepository.ReapedRetryWaitRow;
import com.hasse.server.engine.TaskExecutionRepository.TaskHeader;
import com.hasse.server.support.CanonicalJson;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

/**
 * Periodically scans expired {@code RUNNING} task leases and attempt deadlines against PostgreSQL
 * {@code statement_timestamp()}, atomically reclaiming expired leases, scheduling timeouts for retry,
 * or dead-lettering exhausted tasks under the global lock order.
 */
@Service
public class LeaseReaperService {

    private static final Logger log = LoggerFactory.getLogger(LeaseReaperService.class);

    private final TaskExecutionRepository repository;
    private final DeadlockRetryExecutor deadlockRetryExecutor;
    private final BackoffCalculator backoffCalculator;
    private final CanonicalJson canonicalJson;
    private final HasseProperties properties;
    private final Counter reclaimedCounter;
    private final Counter timedOutRetryCounter;
    private final Counter deadLetteredCounter;

    public LeaseReaperService(
            TaskExecutionRepository repository,
            DeadlockRetryExecutor deadlockRetryExecutor,
            BackoffCalculator backoffCalculator,
            CanonicalJson canonicalJson,
            HasseProperties properties,
            MeterRegistry meterRegistry
    ) {
        this.repository = repository;
        this.deadlockRetryExecutor = deadlockRetryExecutor;
        this.backoffCalculator = backoffCalculator;
        this.canonicalJson = canonicalJson;
        this.properties = properties;
        this.reclaimedCounter = Counter.builder("hasse.reaper.reclaimed.count")
                .description("Expired RUNNING tasks reclaimed directly back to READY")
                .register(meterRegistry);
        this.timedOutRetryCounter = Counter.builder("hasse.reaper.timed_out.count")
                .description("Timed-out RUNNING tasks scheduled into RETRY_WAIT")
                .register(meterRegistry);
        this.deadLetteredCounter = Counter.builder("hasse.reaper.dead_lettered.count")
                .description("Expired or timed-out RUNNING tasks moved to DEAD/DLQ after exhausting attempts")
                .register(meterRegistry);
    }

    public List<ReapOutcome> reapExpiredTasks() {
        return reapExpiredTasks(properties.engine().reaperBatchSize());
    }

    public List<ReapOutcome> reapExpiredTasks(int batchSize) {
        if (batchSize < 1) {
            throw new IllegalArgumentException("batchSize must be >= 1");
        }
        List<UUID> candidateIds = repository.findExpiredRunningTaskIds(batchSize);
        if (candidateIds.isEmpty()) {
            return List.of();
        }
        List<ReapOutcome> outcomes = new ArrayList<>(candidateIds.size());
        for (UUID taskId : candidateIds) {
            outcomes.add(reapSingleTask(taskId));
        }
        return outcomes;
    }

    public ReapOutcome reapSingleTask(UUID taskId) {
        return deadlockRetryExecutor.executeInTransaction("reapExpiredTask", () -> {
            Optional<TaskHeader> headerOpt = repository.findTaskHeader(taskId);
            if (headerOpt.isEmpty()) {
                return new ReapOutcome.Skipped(taskId, null, "TASK_NOT_FOUND");
            }
            TaskHeader header = headerOpt.get();
            List<UUID> descendantIds = repository.findTransitiveDescendantIds(taskId);

            Set<UUID> toLock = new LinkedHashSet<>(1 + descendantIds.size());
            toLock.add(taskId);
            toLock.addAll(descendantIds);

            Map<UUID, LockedTaskState> locked = repository.lockTasksInOrder(toLock);
            LockedTaskState task = locked.get(taskId);
            if (task == null) {
                return new ReapOutcome.Skipped(taskId, null, "TASK_NOT_FOUND");
            }
            if (task.state() != TaskState.RUNNING) {
                return new ReapOutcome.Skipped(taskId, task.state(), "NOT_RUNNING");
            }
            if (!task.leaseExpired() && !task.deadlineExpired()) {
                return new ReapOutcome.Skipped(taskId, task.state(), "NOT_EXPIRED");
            }

            boolean timedOut = task.deadlineExpired();
            AttemptStatus attemptStatus = timedOut ? AttemptStatus.TIMED_OUT : AttemptStatus.LEASE_EXPIRED;
            String errorCode = timedOut ? "ATTEMPT_TIMED_OUT" : "LEASE_EXPIRED";
            String errorMessage = timedOut
                    ? "Attempt deadline exceeded while running on worker '%s'".formatted(task.leaseOwner())
                    : "Worker lease expired while running on worker '%s'".formatted(task.leaseOwner());

            if (task.attemptCount() < task.maxAttempts()) {
                if (!timedOut) {
                    long newToken = repository.reapRunningToReady(
                                    taskId, task.fencingToken(), errorCode, errorMessage
                            )
                            .orElseThrow(() -> new IllegalStateException(
                                    "Expected RUNNING task '%s' with token %d to transition to READY"
                                            .formatted(taskId, task.fencingToken())
                            ));
                    repository.finishAttempt(
                            taskId,
                            task.fencingToken(),
                            AttemptStatus.LEASE_EXPIRED,
                            true,
                            errorCode,
                            errorMessage,
                            null,
                            null
                    );
                    reclaimedCounter.increment();
                    log.info(
                            "Reaped expired lease for task {} (run={}, previousWorker={}, attempt={}/{}, newToken={}) -> READY",
                            taskId,
                            task.workflowRunId(),
                            task.leaseOwner(),
                            task.attemptCount(),
                            task.maxAttempts(),
                            newToken
                    );
                    return new ReapOutcome.ReclaimedToReady(
                            taskId,
                            task.workflowRunId(),
                            newToken,
                            AttemptStatus.LEASE_EXPIRED
                    );
                }

                long delayMs = backoffCalculator.computeDelayMs(
                        task.attemptCount(), task.baseDelayMs(), task.maxDelayMs()
                );
                ReapedRetryWaitRow retryRow = repository.reapRunningToRetryWait(
                                taskId, task.fencingToken(), delayMs, errorCode, errorMessage
                        )
                        .orElseThrow(() -> new IllegalStateException(
                                "Expected RUNNING task '%s' with token %d to transition to RETRY_WAIT"
                                        .formatted(taskId, task.fencingToken())
                        ));
                repository.finishAttempt(
                        taskId,
                        task.fencingToken(),
                        AttemptStatus.TIMED_OUT,
                        true,
                        errorCode,
                        errorMessage,
                        null,
                        delayMs
                );
                timedOutRetryCounter.increment();
                log.info(
                        "Reaped timed-out task {} (run={}, previousWorker={}, attempt={}/{}, delayMs={}) -> RETRY_WAIT",
                        taskId,
                        task.workflowRunId(),
                        task.leaseOwner(),
                        task.attemptCount(),
                        task.maxAttempts(),
                        delayMs
                );
                return new ReapOutcome.ScheduledRetry(
                        taskId,
                        task.workflowRunId(),
                        retryRow.newFencingToken(),
                        AttemptStatus.TIMED_OUT,
                        delayMs,
                        retryRow.nextRetryAt()
                );
            }

            repository.reapRunningToDead(taskId, task.fencingToken(), errorCode, errorMessage)
                    .orElseThrow(() -> new IllegalStateException(
                            "Expected RUNNING task '%s' with token %d to transition to DEAD"
                                    .formatted(taskId, task.fencingToken())
                    ));
            repository.finishAttempt(
                    taskId,
                    task.fencingToken(),
                    attemptStatus,
                    false,
                    errorCode,
                    errorMessage,
                    null,
                    null
            );

            List<TaskAttempt> attemptHistory = repository.findAttemptsByTaskId(taskId);
            String snapshotJson = canonicalJson.canonicalizeObject(attemptHistory);
            UUID dlqId = repository.insertDeadLetterRecord(
                    taskId,
                    header.workflowRunId(),
                    header.workflowDefinitionId(),
                    header.taskKey(),
                    header.taskType(),
                    task.attemptCount(),
                    DeadLetterFailureReason.MAX_ATTEMPTS_EXCEEDED,
                    errorCode,
                    errorMessage,
                    snapshotJson
            );

            List<UUID> cancelledDescendants = repository.cascadeBlockedDescendantsToCancelled(descendantIds);
            repository.recordRunTaskDead(header.workflowRunId(), cancelledDescendants.size());
            deadLetteredCounter.increment();
            log.warn(
                    "Dead-lettered {} task {} (run={}, previousWorker={}, attempts={}/{}, dlqId={}, cancelledDescendants={})",
                    attemptStatus,
                    taskId,
                    header.workflowRunId(),
                    task.leaseOwner(),
                    task.attemptCount(),
                    task.maxAttempts(),
                    dlqId,
                    cancelledDescendants.size()
            );
            return new ReapOutcome.DeadLettered(
                    taskId,
                    header.workflowRunId(),
                    dlqId,
                    attemptStatus,
                    cancelledDescendants
            );
        });
    }
}
