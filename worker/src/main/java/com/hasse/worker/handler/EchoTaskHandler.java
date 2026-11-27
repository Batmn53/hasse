package com.hasse.worker.handler;

import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

@Component
public class EchoTaskHandler implements TaskHandler {

    private final ObjectMapper objectMapper;

    public EchoTaskHandler(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    @Override
    public String taskType() {
        return "echo";
    }

    @Override
    public TaskHandlerResult execute(TaskExecutionContext context) {
        try {
            JsonNode input = context.inputPayloadJson() == null || context.inputPayloadJson().isBlank()
                    ? objectMapper.createObjectNode()
                    : objectMapper.readTree(context.inputPayloadJson());
            Map<String, Object> output = new LinkedHashMap<>();
            output.put("taskKey", context.taskKey());
            output.put("attemptNumber", context.attemptNumber());
            output.put("idempotencyKey", context.idempotencyKey());
            output.put("input", input);
            return new TaskHandlerResult.Success(objectMapper.writeValueAsString(output));
        } catch (JacksonException ex) {
            return new TaskHandlerResult.Failure(
                    false,
                    "INVALID_INPUT_JSON",
                    "Failed to parse echo input JSON: " + ex.getOriginalMessage(),
                    null
            );
        }
    }
}
