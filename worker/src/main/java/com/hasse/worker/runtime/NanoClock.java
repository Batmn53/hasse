package com.hasse.worker.runtime;

/**
 * Monotonic elapsed-time source used for conservative local lease tracking.
 */
@FunctionalInterface
public interface NanoClock {

    NanoClock SYSTEM = System::nanoTime;

    long nanoTime();
}
