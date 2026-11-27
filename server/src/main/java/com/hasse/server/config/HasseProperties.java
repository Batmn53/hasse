package com.hasse.server.config;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties(prefix = "hasse")
public record HasseProperties(
        @Valid @NotNull Dag dag,
        @Valid @NotNull Limits limits,
        @Valid @NotNull Defaults defaults,
        @Valid @NotNull Engine engine
) {

    public HasseProperties {
        dag = dag == null ? new Dag(1, 500, 2500) : dag;
        limits = limits == null ? new Limits(262_144, 262_144, 65_536, 65_536) : limits;
        defaults = defaults == null ? new Defaults(3, 1_000L, 30_000L, 30_000L) : defaults;
        engine = engine == null
                ? new Engine(10_000L, 10, 100, 3, 1_000L, 100, 500L, 100, true)
                : engine;
    }

    public record Dag(
            @Min(1) int minTasks,
            @Min(1) int maxTasks,
            @Min(0) int maxEdges
    ) {
    }

    public record Limits(
            @Min(1) int maxWorkflowDefinitionBytes,
            @Min(1) int maxRunInputBytes,
            @Min(1) int maxTaskOutputBytes,
            @Min(1) int maxCheckpointBytes
    ) {
    }

    public record Defaults(
            @Min(1) int maxAttempts,
            @Min(0) long baseDelayMs,
            @Min(0) long maxDelayMs,
            @Min(1) long timeoutMs
    ) {
    }

    public record Engine(
            @Min(100) long leaseDurationMs,
            @Min(1) int defaultClaimBatchSize,
            @Min(1) int maxClaimBatchSize,
            @Min(1) int deadlockMaxRetries,
            @Min(100) long reaperScanIntervalMs,
            @Min(1) int reaperBatchSize,
            @Min(50) long retryPollIntervalMs,
            @Min(1) int retryPollBatchSize,
            boolean schedulingEnabled
    ) {
    }
}
