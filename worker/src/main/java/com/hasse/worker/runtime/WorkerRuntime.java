package com.hasse.worker.runtime;

import com.hasse.proto.v1.ClaimTasksResponse;
import com.hasse.proto.v1.ClaimedTaskProto;
import com.hasse.proto.v1.CompleteTaskResponse;
import com.hasse.proto.v1.FailTaskResponse;
import com.hasse.proto.v1.HeartbeatTaskResponse;
import com.hasse.proto.v1.MutationOutcomeProto;
import com.hasse.proto.v1.RejectionReasonProto;
import com.hasse.worker.config.WorkerProperties;
import com.hasse.worker.handler.AbortReason;
import com.hasse.worker.handler.TaskExecutionContext;
import com.hasse.worker.handler.TaskHandler;
import com.hasse.worker.handler.TaskHandlerResult;
import com.hasse.worker.runtime.ActiveTaskTracker.ActiveTask;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

/**
 * Isolated Hasse worker execution runtime.
 *
 * <p>Concurrency and liveness guarantees:
 * <ul>
 *   <li>Dedicated control threads send heartbeats and check local monotonic lease deadlines so
 *       long-running or blocking task code cannot starve lease renewal or abort triggers.</li>
 *   <li>Local lease deadlines are computed conservatively from when the last successful claim
 *       or heartbeat RPC was <em>sent</em>, minus {@code leaseSafetyMarginMs}.</li>
 *   <li>Concurrency slot permits are released strictly when task execution code physically exits
 *       ({@code finally}), never prematurely upon {@code Future.cancel(true)}.</li>
 * </ul>
 */
@Component
public class WorkerRuntime implements SmartLifecycle, AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(WorkerRuntime.class);

    private final WorkerProperties properties;
    private final WorkerGrpcClient client;
    private final NanoClock nanoClock;
    private final String workerId;
    private final Map<String, TaskHandler> handlersByType;
    private final ActiveTaskTracker activeTaskTracker = new ActiveTaskTracker();
    private final Semaphore slotSemaphore;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicLong localLeaseAbortedCount = new AtomicLong();
    private final AtomicLong cancelledAbortCount = new AtomicLong();
    private final List<Long> recordedIdlePollDelaysMs = new CopyOnWriteArrayList<>();

    private ExecutorService taskExecutor;
    private ScheduledExecutorService controlScheduler;
    private ScheduledExecutorService pollScheduler;

    @Autowired
    public WorkerRuntime(
            WorkerProperties properties,
            WorkerGrpcClient client,
            List<TaskHandler> handlers
    ) {
        this(properties, client, handlers, NanoClock.SYSTEM);
    }

    public WorkerRuntime(
            WorkerProperties properties,
            WorkerGrpcClient client,
            List<TaskHandler> handlers,
            NanoClock nanoClock
    ) {
        this.properties = properties;
        this.client = client;
        this.nanoClock = nanoClock;
        this.workerId = WorkerIdentity.generate(properties.workerIdPrefix());
        this.handlersByType = handlers.stream()
                .collect(Collectors.toUnmodifiableMap(TaskHandler::taskType, Function.identity()));
        this.slotSemaphore = new Semaphore(properties.maxConcurrentTasks());
    }

    @Override
    public synchronized void start() {
        if (running.get()) {
            return;
        }
        String shortTag = workerId.length() > 16
                ? workerId.substring(workerId.length() - 16)
                : workerId;
        this.taskExecutor = Executors.newFixedThreadPool(
                properties.maxConcurrentTasks(),
                daemonThreadFactory("hasse-exec-" + shortTag + "-")
        );
        this.controlScheduler = Executors.newScheduledThreadPool(
                2,
                daemonThreadFactory("hasse-ctrl-" + shortTag + "-")
        );
        this.pollScheduler = Executors.newSingleThreadScheduledExecutor(
                daemonThreadFactory("hasse-poll-" + shortTag + "-")
        );
        running.set(true);

        controlScheduler.scheduleWithFixedDelay(
                this::safeRunWatchdog,
                properties.watchdogIntervalMs(),
                properties.watchdogIntervalMs(),
                TimeUnit.MILLISECONDS
        );
        controlScheduler.scheduleWithFixedDelay(
                this::safeRunHeartbeats,
                properties.heartbeatIntervalMs(),
                properties.heartbeatIntervalMs(),
                TimeUnit.MILLISECONDS
        );
        pollScheduler.execute(this::pollLoopIteration);
        log.info(
                "Started Hasse worker {} (target={}:{}, types={}, maxConcurrentTasks={}, claimBatchSize={})",
                workerId,
                properties.serverHost(),
                properties.serverPort(),
                properties.supportedTaskTypes(),
                properties.maxConcurrentTasks(),
                properties.claimBatchSize()
        );
    }

    @Override
    public synchronized void stop() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        log.info("Stopping Hasse worker {} (activeTasks={})", workerId, activeTaskTracker.size());
        for (ActiveTask task : activeTaskTracker.activeTasks()) {
            task.requestAbort(AbortReason.WORKER_SHUTTING_DOWN);
        }
        shutdownExecutor(pollScheduler);
        shutdownExecutor(controlScheduler);
        shutdownExecutor(taskExecutor);
        pollScheduler = null;
        controlScheduler = null;
        taskExecutor = null;
    }

    @Override
    public void stop(Runnable callback) {
        stop();
        callback.run();
    }

    @Override
    public void close() {
        stop();
        client.close();
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }

    @Override
    public boolean isAutoStartup() {
        return properties.autoStart();
    }

    public String workerId() {
        return workerId;
    }

    public int availableSlots() {
        return slotSemaphore.availablePermits();
    }

    public int activeTaskCount() {
        return activeTaskTracker.size();
    }

    public long localLeaseAbortedCount() {
        return localLeaseAbortedCount.get();
    }

    public long cancelledAbortCount() {
        return cancelledAbortCount.get();
    }

    public List<Long> recordedIdlePollDelaysMs() {
        return Collections.unmodifiableList(recordedIdlePollDelaysMs);
    }

    long computeConservativeDeadlineNanos(long sendStartNanos, long grantedLeaseMs) {
        long effectiveMs = Math.max(0L, grantedLeaseMs - properties.leaseSafetyMarginMs());
        return sendStartNanos + TimeUnit.MILLISECONDS.toNanos(effectiveMs);
    }

    long nextIdlePollDelayMs() {
        long min = properties.pollMinIntervalMs();
        long max = properties.pollMaxIntervalMs();
        if (min >= max) {
            return min;
        }
        return ThreadLocalRandom.current().nextLong(min, max + 1);
    }

    private void pollLoopIteration() {
        if (!running.get()) {
            return;
        }
        long nextDelayMs = properties.pollMinIntervalMs();
        int acquired = 0;
        try {
            int available = slotSemaphore.availablePermits();
            int requested = Math.min(properties.claimBatchSize(), available);
            if (requested <= 0) {
                scheduleNextPoll(properties.pollMinIntervalMs());
                return;
            }
            acquired = acquireUpToPermits(requested);
            if (acquired <= 0) {
                scheduleNextPoll(properties.pollMinIntervalMs());
                return;
            }

            long sendStartNanos = nanoClock.nanoTime();
            ClaimTasksResponse response = client.claimTasks(
                    workerId,
                    properties.supportedTaskTypes(),
                    acquired
            );
            List<ClaimedTaskProto> claimed = response.getTasksList();
            int acceptedCount = Math.min(acquired, claimed.size());
            int unusedPermits = acquired - acceptedCount;
            if (unusedPermits > 0) {
                slotSemaphore.release(unusedPermits);
            }
            acquired = 0; // remaining permits transferred to submitted task wrappers

            for (int i = 0; i < acceptedCount; i++) {
                dispatchClaimedTask(claimed.get(i), sendStartNanos);
            }

            if (acceptedCount == 0) {
                nextDelayMs = nextIdlePollDelayMs();
                recordIdleDelay(nextDelayMs);
            } else if (slotSemaphore.availablePermits() > 0 && acceptedCount == requested) {
                nextDelayMs = 10L;
            } else {
                nextDelayMs = properties.pollMinIntervalMs();
            }
        } catch (StatusRuntimeException ex) {
            releaseIfPositive(acquired);
            acquired = 0;
            nextDelayMs = nextIdlePollDelayMs();
            recordIdleDelay(nextDelayMs);
            log.debug("ClaimTasks poll RPC failed for worker {}: {}", workerId, ex.getStatus());
        } catch (RuntimeException ex) {
            releaseIfPositive(acquired);
            acquired = 0;
            nextDelayMs = nextIdlePollDelayMs();
            recordIdleDelay(nextDelayMs);
            log.warn("Unexpected error during poll iteration for worker {}", workerId, ex);
        }
        scheduleNextPoll(nextDelayMs);
    }

    private void dispatchClaimedTask(ClaimedTaskProto task, long claimSendStartNanos) {
        UUID taskId = UUID.fromString(task.getTaskId());
        long initialDeadlineNanos = computeConservativeDeadlineNanos(
                claimSendStartNanos, task.getGrantedLeaseMs()
        );
        ActiveTask activeTask = activeTaskTracker.register(
                taskId, task.getFencingToken(), initialDeadlineNanos
        );
        ExecutorService exec = this.taskExecutor;
        if (!running.get() || exec == null) {
            activeTaskTracker.remove(taskId, activeTask);
            slotSemaphore.release();
            return;
        }
        try {
            Future<?> future = exec.submit(() -> {
                try {
                    executeSingleTask(task, taskId, activeTask);
                } finally {
                    activeTaskTracker.remove(taskId, activeTask);
                    slotSemaphore.release();
                }
            });
            activeTask.attachFuture(future);
        } catch (RejectedExecutionException ex) {
            activeTaskTracker.remove(taskId, activeTask);
            slotSemaphore.release();
        }
    }

    private void executeSingleTask(ClaimedTaskProto task, UUID taskId, ActiveTask activeTask) {
        if (activeTask.isAborted()) {
            return;
        }
        TaskHandler handler = handlersByType.get(task.getTaskType());
        TaskHandlerResult result;
        if (handler == null) {
            result = new TaskHandlerResult.Failure(
                    false,
                    "UNSUPPORTED_TASK_TYPE",
                    "Worker does not have a handler for task type '" + task.getTaskType() + "'",
                    null
            );
        } else {
            TaskExecutionContext context = new TaskExecutionContext(
                    taskId,
                    UUID.fromString(task.getAttemptId()),
                    UUID.fromString(task.getWorkflowRunId()),
                    task.getTaskKey(),
                    task.getTaskType(),
                    task.getIdempotencyKey(),
                    task.getReplayEpoch(),
                    task.getAttemptNumber(),
                    task.getMaxAttempts(),
                    task.getTimeoutMs(),
                    task.getFencingToken(),
                    workerId,
                    task.getInputPayloadJson(),
                    activeTask::isAborted,
                    activeTask::abortReason
            );
            try {
                result = handler.execute(context);
                if (result == null) {
                    result = new TaskHandlerResult.Success("{}");
                }
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                if (activeTask.isAborted()) {
                    log.debug(
                            "Task {} attempt {} interrupted after abort ({})",
                            taskId,
                            task.getAttemptNumber(),
                            activeTask.abortReason()
                    );
                    return;
                }
                result = new TaskHandlerResult.Failure(
                        true,
                        "TASK_INTERRUPTED",
                        "Task thread interrupted unexpectedly",
                        null
                );
            } catch (RuntimeException ex) {
                if (activeTask.isAborted()) {
                    log.debug(
                            "Task {} threw {} while aborted ({})",
                            taskId,
                            ex.getClass().getSimpleName(),
                            activeTask.abortReason()
                    );
                    return;
                }
                result = new TaskHandlerResult.Failure(
                        true,
                        "HANDLER_EXCEPTION",
                        ex.getMessage() == null ? ex.getClass().getSimpleName() : ex.getMessage(),
                        null
                );
            }
        }

        if (activeTask.isAborted()) {
            log.debug("Skipping completion/failure report for aborted task {} ({})",
                    taskId, activeTask.abortReason());
            return;
        }

        reportResultWithRetries(taskId, task.getFencingToken(), activeTask, result);
    }

    private void reportResultWithRetries(
            UUID taskId,
            long fencingToken,
            ActiveTask activeTask,
            TaskHandlerResult result
    ) {
        int maxAttempts = properties.reportMaxAttempts();
        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            if (activeTask.isAborted() || activeTask.isServerAlreadyFinalized()) {
                return;
            }
            try {
                switch (result) {
                    case TaskHandlerResult.Success success -> {
                        CompleteTaskResponse response = client.completeTask(
                                workerId, taskId, fencingToken, success.outputPayloadJson()
                        );
                        if (response.getOutcome() == MutationOutcomeProto.REJECTED) {
                            log.warn(
                                    "CompleteTask rejected for task {} token {}: reason={}, serverState={}",
                                    taskId,
                                    fencingToken,
                                    response.getRejectionReason(),
                                    response.getCurrentTaskState()
                            );
                        }
                        return;
                    }
                    case TaskHandlerResult.Failure failure -> {
                        FailTaskResponse response = client.failTask(
                                workerId,
                                taskId,
                                fencingToken,
                                failure.retryable(),
                                failure.errorCode(),
                                failure.errorMessage(),
                                failure.errorDetailsJson()
                        );
                        if (response.getOutcome() == MutationOutcomeProto.REJECTED) {
                            log.warn(
                                    "FailTask rejected for task {} token {}: reason={}, serverState={}",
                                    taskId,
                                    fencingToken,
                                    response.getRejectionReason(),
                                    response.getCurrentTaskState()
                            );
                        }
                        return;
                    }
                }
            } catch (StatusRuntimeException ex) {
                Status.Code code = ex.getStatus().getCode();
                if (!isRetryableReportStatus(code) || attempt == maxAttempts) {
                    log.warn(
                            "Aborting result report for task {} token {} on attempt {}/{}: {}",
                            taskId,
                            fencingToken,
                            attempt,
                            maxAttempts,
                            ex.getStatus()
                    );
                    return;
                }
                long delayMs = computeReportRetryDelayMs(attempt);
                log.debug(
                        "Transient error reporting task {} token {} (attempt {}/{}): {}; retrying in {}ms",
                        taskId,
                        fencingToken,
                        attempt,
                        maxAttempts,
                        code,
                        delayMs
                );
                try {
                    Thread.sleep(delayMs);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    private void safeRunWatchdog() {
        try {
            long now = nanoClock.nanoTime();
            for (ActiveTask task : activeTaskTracker.activeTasks()) {
                if (task.isAborted() || task.isServerAlreadyFinalized()) {
                    continue;
                }
                if (task.isLeaseExpired(now)) {
                    if (task.requestAbort(AbortReason.LOCAL_LEASE_EXPIRED)) {
                        localLeaseAbortedCount.incrementAndGet();
                        log.warn(
                                "Local monotonic lease expired for task {} (token={}); interrupting execution immediately",
                                task.taskId(),
                                task.fencingToken()
                        );
                    }
                }
            }
        } catch (Throwable ex) {
            log.error("Unexpected watchdog error on worker {}", workerId, ex);
        }
    }

    private void safeRunHeartbeats() {
        try {
            for (ActiveTask task : activeTaskTracker.activeTasks()) {
                if (!running.get()) {
                    return;
                }
                if (task.isAborted() || task.isServerAlreadyFinalized()) {
                    continue;
                }
                try {
                    long sendStartNanos = nanoClock.nanoTime();
                    HeartbeatTaskResponse response = client.heartbeatTask(
                            workerId, task.taskId(), task.fencingToken()
                    );
                    switch (response.getOutcome()) {
                        case APPLIED -> task.extendLocalDeadlineNanos(
                                computeConservativeDeadlineNanos(sendStartNanos, response.getGrantedLeaseMs())
                        );
                        case ALREADY_APPLIED -> task.markServerAlreadyFinalized();
                        case REJECTED -> {
                            AbortReason reason = (response.getCancelRequested()
                                    || response.getRejectionReason() == RejectionReasonProto.TASK_CANCELLED)
                                    ? AbortReason.TASK_CANCELLED
                                    : AbortReason.HEARTBEAT_REJECTED;
                            if (task.requestAbort(reason)) {
                                if (reason == AbortReason.TASK_CANCELLED) {
                                    cancelledAbortCount.incrementAndGet();
                                }
                                log.info(
                                        "Heartbeat rejected for task {} (token={}, reason={}, serverState={}); aborting execution",
                                        task.taskId(),
                                        task.fencingToken(),
                                        response.getRejectionReason(),
                                        response.getCurrentTaskState()
                                );
                            }
                        }
                        default -> log.warn("Unexpected heartbeat outcome {} for task {}",
                                response.getOutcome(), task.taskId());
                    }
                } catch (StatusRuntimeException ex) {
                    log.debug(
                            "Heartbeat RPC failed for task {} (token={}): {}",
                            task.taskId(),
                            task.fencingToken(),
                            ex.getStatus()
                    );
                }
            }
        } catch (Throwable ex) {
            log.error("Unexpected heartbeat loop error on worker {}", workerId, ex);
        }
    }

    private void scheduleNextPoll(long delayMs) {
        ScheduledExecutorService scheduler = this.pollScheduler;
        if (!running.get() || scheduler == null || scheduler.isShutdown()) {
            return;
        }
        try {
            scheduler.schedule(this::pollLoopIteration, Math.max(0L, delayMs), TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException ignored) {
            // Runtime shutting down cleanly.
        }
    }

    private int acquireUpToPermits(int maxPermits) {
        int acquired = 0;
        while (acquired < maxPermits && slotSemaphore.tryAcquire()) {
            acquired++;
        }
        return acquired;
    }

    private void releaseIfPositive(int count) {
        if (count > 0) {
            slotSemaphore.release(count);
        }
    }

    private void recordIdleDelay(long delayMs) {
        if (recordedIdlePollDelaysMs.size() >= 256) {
            recordedIdlePollDelaysMs.remove(0);
        }
        recordedIdlePollDelaysMs.add(delayMs);
    }

    private boolean isRetryableReportStatus(Status.Code code) {
        return code == Status.Code.UNAVAILABLE
                || code == Status.Code.DEADLINE_EXCEEDED
                || code == Status.Code.ABORTED;
    }

    private long computeReportRetryDelayMs(int attempt) {
        long base = properties.reportRetryBaseDelayMs();
        long max = properties.reportRetryMaxDelayMs();
        int shift = Math.min(attempt - 1, 16);
        long delay = Math.min(max, base << shift);
        return Math.max(10L, delay);
    }

    private static ThreadFactory daemonThreadFactory(String prefix) {
        AtomicInteger counter = new AtomicInteger(1);
        return runnable -> {
            Thread thread = new Thread(runnable, prefix + counter.getAndIncrement());
            thread.setDaemon(true);
            return thread;
        };
    }

    private static void shutdownExecutor(ExecutorService executor) {
        if (executor == null) {
            return;
        }
        executor.shutdown();
        try {
            if (!executor.awaitTermination(2, TimeUnit.SECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException ex) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}
