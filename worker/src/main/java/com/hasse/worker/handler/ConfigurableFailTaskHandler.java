package com.hasse.worker.handler;

import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

@Component
public class ConfigurableFailTaskHandler implements TaskHandler {

    private final ObjectMapper objectMapper;

    public ConfigurableFailTaskHandler(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    @Override
    public String taskType() {
        return "fail";
    }

    @Override
    public TaskHandlerResult execute(TaskExecutionContext context) {
        boolean retryable = false;
        String errorCode = "CONFIGURED_FAILURE";
        String errorMessage = "Configured failure triggered on attempt " + context.attemptNumber();
        String errorDetailsJson = null;

        if (context.inputPayloadJson() != null && !context.inputPayloadJson().isBlank()) {
            try {
                JsonNode tree = objectMapper.readTree(context.inputPayloadJson());
                if (tree.has("failUntilAttempt") && tree.get("failUntilAttempt").canConvertToInt()) {
                    int recoverAttempt = tree.get("failUntilAttempt").asInt();
                    if (context.attemptNumber() >= recoverAttempt) {
                        return new TaskHandlerResult.Success(
                                "{\"recoveredOnAttempt\":" + context.attemptNumber() + "}"
                        );
                    }
                }
                if (tree.has("retryable") && tree.get("retryable").isBoolean()) {
                    retryable = tree.get("retryable").asBoolean();
                }
                if (tree.has("errorCode") && tree.get("errorCode").isString()) {
                    errorCode = tree.get("errorCode").asString();
                }
                if (tree.has("errorMessage") && tree.get("errorMessage").isString()) {
                    errorMessage = tree.get("errorMessage").asString();
                }
                if (tree.has("errorDetails") && tree.get("errorDetails").isObject()) {
                    errorDetailsJson = objectMapper.writeValueAsString(tree.get("errorDetails"));
                }
            } catch (JacksonException ex) {
                return new TaskHandlerResult.Failure(
                        false,
                        "INVALID_FAIL_CONFIG",
                        "Invalid fail handler JSON: " + ex.getOriginalMessage(),
                        null
                );
            }
        }
        return new TaskHandlerResult.Failure(retryable, errorCode, errorMessage, errorDetailsJson);
    }
}
