package com.hasse.worker.handler;

/**
 * Task handler contract executed inside worker slot threads.
 *
 * <p>Implementations MUST respond promptly to {@link InterruptedException},
 * {@link Thread#isInterrupted()}, and {@link TaskExecutionContext#isAbortRequested()} so cooperative
 * cancellation and local lease expiry terminate execution without delaying slot release.
 */
public interface TaskHandler {

    String taskType();

    TaskHandlerResult execute(TaskExecutionContext context) throws InterruptedException;
}
