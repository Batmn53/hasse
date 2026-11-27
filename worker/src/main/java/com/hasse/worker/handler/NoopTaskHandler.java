package com.hasse.worker.handler;

import org.springframework.stereotype.Component;

@Component
public class NoopTaskHandler implements TaskHandler {

    @Override
    public String taskType() {
        return "noop";
    }

    @Override
    public TaskHandlerResult execute(TaskExecutionContext context) {
        return new TaskHandlerResult.Success("{\"status\":\"noop\"}");
    }
}
