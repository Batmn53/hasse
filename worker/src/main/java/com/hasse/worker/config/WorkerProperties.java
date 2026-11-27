package com.hasse.worker.config;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties(prefix = "hasse.worker")
public record WorkerProperties(
        @NotBlank String serverHost,
        @Min(1) int serverPort,
        @NotBlank String workerIdPrefix,
        @NotEmpty List<@NotBlank String> supportedTaskTypes,
        @Min(1) int maxConcurrentTasks,
        @Min(1) int claimBatchSize,
        @Min(10) long pollMinIntervalMs,
        @Min(10) long pollMaxIntervalMs,
        @Min(50) long heartbeatIntervalMs,
        @Min(10) long watchdogIntervalMs,
        @Min(0) long leaseSafetyMarginMs,
        @Min(50) long rpcDeadlineMs,
        @Min(1) int reportMaxAttempts,
        @Min(10) long reportRetryBaseDelayMs,
        @Min(10) long reportRetryMaxDelayMs,
        boolean autoStart
) {

    public WorkerProperties {
        serverHost = serverHost == null || serverHost.isBlank() ? "localhost" : serverHost.trim();
        serverPort = serverPort <= 0 ? 9090 : serverPort;
        workerIdPrefix = workerIdPrefix == null || workerIdPrefix.isBlank() ? "worker" : workerIdPrefix.trim();
        supportedTaskTypes = (supportedTaskTypes == null || supportedTaskTypes.isEmpty())
                ? List.of("noop", "sleep", "echo", "fail")
                : List.copyOf(supportedTaskTypes);
        maxConcurrentTasks = maxConcurrentTasks <= 0 ? 4 : maxConcurrentTasks;
        claimBatchSize = claimBatchSize <= 0 ? 2 : claimBatchSize;
        pollMinIntervalMs = pollMinIntervalMs <= 0 ? 200L : pollMinIntervalMs;
        pollMaxIntervalMs = pollMaxIntervalMs < pollMinIntervalMs ? pollMinIntervalMs : pollMaxIntervalMs;
        heartbeatIntervalMs = heartbeatIntervalMs <= 0 ? 3_000L : heartbeatIntervalMs;
        watchdogIntervalMs = watchdogIntervalMs <= 0 ? 100L : watchdogIntervalMs;
        leaseSafetyMarginMs = Math.max(0L, leaseSafetyMarginMs);
        rpcDeadlineMs = rpcDeadlineMs <= 0 ? 2_000L : rpcDeadlineMs;
        reportMaxAttempts = reportMaxAttempts <= 0 ? 5 : reportMaxAttempts;
        reportRetryBaseDelayMs = reportRetryBaseDelayMs <= 0 ? 250L : reportRetryBaseDelayMs;
        reportRetryMaxDelayMs = reportRetryMaxDelayMs < reportRetryBaseDelayMs
                ? reportRetryBaseDelayMs
                : reportRetryMaxDelayMs;
    }

    public static WorkerProperties defaults() {
        return new WorkerProperties(
                "localhost",
                9090,
                "worker",
                List.of("noop", "sleep", "echo", "fail"),
                4,
                2,
                200L,
                1_000L,
                3_000L,
                100L,
                2_000L,
                2_000L,
                5,
                250L,
                2_000L,
                true
        );
    }
}
