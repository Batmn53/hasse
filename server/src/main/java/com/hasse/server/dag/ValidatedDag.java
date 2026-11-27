package com.hasse.server.dag;

import java.util.List;

public record ValidatedDag(
        String name,
        String description,
        List<NormalizedTask> tasks,
        List<NormalizedEdge> edges,
        List<String> topologicalOrder,
        String canonicalDefinitionJson,
        String checksum
) {

    public record NormalizedTask(
            String taskKey,
            String taskType,
            String defaultPayloadJson,
            List<String> dependsOn,
            int maxAttempts,
            long baseDelayMs,
            long maxDelayMs,
            long timeoutMs
    ) {
    }

    public record NormalizedEdge(
            String parentTaskKey,
            String childTaskKey
    ) {
    }
}
