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
        @Valid @NotNull Defaults defaults
) {

    public HasseProperties {
        dag = dag == null ? new Dag(1, 500, 2500) : dag;
        limits = limits == null ? new Limits(262_144, 262_144, 65_536, 65_536) : limits;
        defaults = defaults == null ? new Defaults(3, 1_000L, 30_000L, 30_000L) : defaults;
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
}
