package com.hasse.server.domain;

public enum TaskState {
    BLOCKED,
    READY,
    RUNNING,
    RETRY_WAIT,
    SUCCEEDED,
    DEAD,
    CANCELLED;

    public boolean isTerminal() {
        return this == SUCCEEDED || this == DEAD || this == CANCELLED;
    }
}
