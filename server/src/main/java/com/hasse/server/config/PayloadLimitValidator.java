package com.hasse.server.config;

import java.nio.charset.StandardCharsets;
import org.springframework.stereotype.Component;

/**
 * Enforces configurable byte-size bounds across workflow definitions,
 * run inputs, task outputs, and checkpoints.
 */
@Component
public class PayloadLimitValidator {

    public static final String WORKFLOW_DEFINITION_LIMIT = "hasse.limits.max-workflow-definition-bytes";
    public static final String RUN_INPUT_LIMIT = "hasse.limits.max-run-input-bytes";
    public static final String TASK_OUTPUT_LIMIT = "hasse.limits.max-task-output-bytes";
    public static final String CHECKPOINT_LIMIT = "hasse.limits.max-checkpoint-bytes";

    private final HasseProperties properties;

    public PayloadLimitValidator(HasseProperties properties) {
        this.properties = properties;
    }

    public void validateWorkflowDefinitionBytes(long actualBytes) {
        validate(WORKFLOW_DEFINITION_LIMIT, properties.limits().maxWorkflowDefinitionBytes(), actualBytes);
    }

    public void validateRunInput(String json) {
        long bytes = json == null ? 0L : json.getBytes(StandardCharsets.UTF_8).length;
        validate(RUN_INPUT_LIMIT, properties.limits().maxRunInputBytes(), bytes);
    }

    public void validateRunInputBytes(long actualBytes) {
        validate(RUN_INPUT_LIMIT, properties.limits().maxRunInputBytes(), actualBytes);
    }

    public void validateTaskOutput(String json) {
        long bytes = json == null ? 0L : json.getBytes(StandardCharsets.UTF_8).length;
        validate(TASK_OUTPUT_LIMIT, properties.limits().maxTaskOutputBytes(), bytes);
    }

    public void validateTaskOutputBytes(byte[] payload) {
        long bytes = payload == null ? 0L : payload.length;
        validate(TASK_OUTPUT_LIMIT, properties.limits().maxTaskOutputBytes(), bytes);
    }

    public void validateCheckpoint(String json) {
        long bytes = json == null ? 0L : json.getBytes(StandardCharsets.UTF_8).length;
        validate(CHECKPOINT_LIMIT, properties.limits().maxCheckpointBytes(), bytes);
    }

    public void validateCheckpointBytes(byte[] payload) {
        long bytes = payload == null ? 0L : payload.length;
        validate(CHECKPOINT_LIMIT, properties.limits().maxCheckpointBytes(), bytes);
    }

    private void validate(String limitName, int maxBytes, long actualBytes) {
        if (actualBytes > maxBytes) {
            throw new PayloadTooLargeException(limitName, maxBytes, actualBytes);
        }
    }
}
