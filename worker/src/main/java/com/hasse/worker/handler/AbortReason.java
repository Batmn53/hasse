package com.hasse.worker.handler;

public enum AbortReason {
    LOCAL_LEASE_EXPIRED,
    TASK_CANCELLED,
    HEARTBEAT_REJECTED,
    WORKER_SHUTTING_DOWN
}
