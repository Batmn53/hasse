package com.hasse.worker.handler;

import java.util.UUID;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

/**
 * Execution context passed to {@link TaskHandler} implementations, carrying task metadata,
 * idempotency key for safe external deduplication, and cooperative abort inspection.
 */
public final class TaskExecutionContext {

    private final UUID taskId;
    private final UUID attemptId;
    private final UUID workflowRunId;
    private final String taskKey;
    private final String taskType;
    private final String idempotencyKey;
    private final int replayEpoch;
    private final int attemptNumber;
    private final int maxAttempts;
    private final long timeoutMs;
    private final long fencingToken;
    private final String workerId;
    private final String inputPayloadJson;
    private final BooleanSupplier abortSupplier;
    private final Supplier<AbortReason> abortReasonSupplier;

    public TaskExecutionContext(
            UUID taskId,
            UUID attemptId,
            UUID workflowRunId,
            String taskKey,
            String taskType,
            String idempotencyKey,
            int replayEpoch,
            int attemptNumber,
            int maxAttempts,
            long timeoutMs,
            long fencingToken,
            String workerId,
            String inputPayloadJson,
            BooleanSupplier abortSupplier,
            Supplier<AbortReason> abortReasonSupplier
    ) {
        this.taskId = taskId;
        this.attemptId = attemptId;
        this.workflowRunId = workflowRunId;
        this.taskKey = taskKey;
        this.taskType = taskType;
        this.idempotencyKey = idempotencyKey;
        this.replayEpoch = replayEpoch;
        this.attemptNumber = attemptNumber;
        this.maxAttempts = maxAttempts;
        this.timeoutMs = timeoutMs;
        this.fencingToken = fencingToken;
        this.workerId = workerId;
        this.inputPayloadJson = inputPayloadJson;
        this.abortSupplier = abortSupplier;
        this.abortReasonSupplier = abortReasonSupplier;
    }

    public UUID taskId() {
        return taskId;
    }

    public UUID attemptId() {
        return attemptId;
    }

    public UUID workflowRunId() {
        return workflowRunId;
    }

    public String taskKey() {
        return taskKey;
    }

    public String taskType() {
        return taskType;
    }

    public String idempotencyKey() {
        return idempotencyKey;
    }

    public int replayEpoch() {
        return replayEpoch;
    }

    public int attemptNumber() {
        return attemptNumber;
    }

    public int maxAttempts() {
        return maxAttempts;
    }

    public long timeoutMs() {
        return timeoutMs;
    }

    public long fencingToken() {
        return fencingToken;
    }

    public String workerId() {
        return workerId;
    }

    public String inputPayloadJson() {
        return inputPayloadJson;
    }

    public boolean isAbortRequested() {
        return abortSupplier.getAsBoolean() || Thread.currentThread().isInterrupted();
    }

    public AbortReason abortReason() {
        return abortReasonSupplier.get();
    }
}
