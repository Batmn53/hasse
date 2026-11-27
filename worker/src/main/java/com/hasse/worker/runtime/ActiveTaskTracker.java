package com.hasse.worker.runtime;

import com.hasse.worker.handler.AbortReason;
import java.util.Collection;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Tracks in-flight worker tasks and enforces cooperative thread interruption upon local lease
 * expiration, server cancellation, or heartbeat rejection.
 */
public final class ActiveTaskTracker {

    private final ConcurrentHashMap<UUID, ActiveTask> activeTasks = new ConcurrentHashMap<>();

    public ActiveTask register(
            UUID taskId,
            long fencingToken,
            long initialLocalLeaseDeadlineNanos
    ) {
        ActiveTask task = new ActiveTask(taskId, fencingToken, initialLocalLeaseDeadlineNanos);
        ActiveTask previous = activeTasks.put(taskId, task);
        if (previous != null) {
            previous.requestAbort(AbortReason.HEARTBEAT_REJECTED);
        }
        return task;
    }

    public void remove(UUID taskId, ActiveTask expected) {
        activeTasks.remove(taskId, expected);
    }

    public Collection<ActiveTask> activeTasks() {
        return activeTasks.values();
    }

    public int size() {
        return activeTasks.size();
    }

    public static final class ActiveTask {

        private final UUID taskId;
        private final long fencingToken;
        private final AtomicLong localLeaseDeadlineNanos;
        private final AtomicReference<AbortReason> abortReason = new AtomicReference<>();
        private final AtomicBoolean serverAlreadyFinalized = new AtomicBoolean(false);
        private volatile Future<?> executionFuture;

        private ActiveTask(UUID taskId, long fencingToken, long initialLocalLeaseDeadlineNanos) {
            this.taskId = taskId;
            this.fencingToken = fencingToken;
            this.localLeaseDeadlineNanos = new AtomicLong(initialLocalLeaseDeadlineNanos);
        }

        public UUID taskId() {
            return taskId;
        }

        public long fencingToken() {
            return fencingToken;
        }

        public long localLeaseDeadlineNanos() {
            return localLeaseDeadlineNanos.get();
        }

        public void extendLocalDeadlineNanos(long newDeadlineNanos) {
            localLeaseDeadlineNanos.accumulateAndGet(newDeadlineNanos, Math::max);
        }

        public boolean isLeaseExpired(long nowNanos) {
            return nowNanos >= localLeaseDeadlineNanos.get();
        }

        public void attachFuture(Future<?> future) {
            this.executionFuture = future;
            if (abortReason.get() != null && future != null) {
                future.cancel(true);
            }
        }

        public boolean requestAbort(AbortReason reason) {
            if (abortReason.compareAndSet(null, reason)) {
                Future<?> future = this.executionFuture;
                if (future != null) {
                    future.cancel(true);
                }
                return true;
            }
            return false;
        }

        public boolean isAborted() {
            return abortReason.get() != null;
        }

        public AbortReason abortReason() {
            return abortReason.get();
        }

        public void markServerAlreadyFinalized() {
            serverAlreadyFinalized.set(true);
        }

        public boolean isServerAlreadyFinalized() {
            return serverAlreadyFinalized.get();
        }
    }
}
