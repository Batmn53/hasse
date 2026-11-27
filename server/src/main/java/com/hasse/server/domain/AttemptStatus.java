package com.hasse.server.domain;

public enum AttemptStatus {
    RUNNING,
    SUCCEEDED,
    FAILED,
    TIMED_OUT,
    LEASE_EXPIRED,
    CANCELLED
}
