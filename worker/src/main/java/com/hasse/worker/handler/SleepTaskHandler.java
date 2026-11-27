package com.hasse.worker.handler;

import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

@Component
public class SleepTaskHandler implements TaskHandler {

    private static final long DEFAULT_SLEEP_MS = 1_000L;

    private final ObjectMapper objectMapper;

    public SleepTaskHandler(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    @Override
    public String taskType() {
        return "sleep";
    }

    @Override
    public TaskHandlerResult execute(TaskExecutionContext context) throws InterruptedException {
        long durationMs = parseDurationMs(context.inputPayloadJson());
        if (context.isAbortRequested()) {
            throw new InterruptedException("Task aborted before sleep: " + context.abortReason());
        }
        if (durationMs > 0) {
            Thread.sleep(durationMs);
        }
        if (context.isAbortRequested()) {
            throw new InterruptedException("Task aborted after sleep: " + context.abortReason());
        }
        return new TaskHandlerResult.Success("{\"sleptMs\":" + durationMs + "}");
    }

    private long parseDurationMs(String inputJson) {
        if (inputJson == null || inputJson.isBlank()) {
            return DEFAULT_SLEEP_MS;
        }
        try {
            JsonNode tree = objectMapper.readTree(inputJson);
            if (tree.has("durationMs") && tree.get("durationMs").canConvertToLong()) {
                return Math.max(0L, tree.get("durationMs").asLong());
            }
            if (tree.has("sleepMs") && tree.get("sleepMs").canConvertToLong()) {
                return Math.max(0L, tree.get("sleepMs").asLong());
            }
            return DEFAULT_SLEEP_MS;
        } catch (JacksonException ex) {
            return DEFAULT_SLEEP_MS;
        }
    }
}
