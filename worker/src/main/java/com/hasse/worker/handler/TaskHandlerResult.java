package com.hasse.worker.handler;

/**
 * Outcome returned by a {@link TaskHandler} execution.
 */
public sealed interface TaskHandlerResult
        permits TaskHandlerResult.Success, TaskHandlerResult.Failure {

    record Success(String outputPayloadJson) implements TaskHandlerResult {
        public Success {
            outputPayloadJson = (outputPayloadJson == null || outputPayloadJson.isBlank())
                    ? "{}"
                    : outputPayloadJson;
        }
    }

    record Failure(
            boolean retryable,
            String errorCode,
            String errorMessage,
            String errorDetailsJson
    ) implements TaskHandlerResult {
        public Failure {
            errorCode = (errorCode == null || errorCode.isBlank()) ? "HANDLER_FAILURE" : errorCode;
            errorMessage = (errorMessage == null || errorMessage.isBlank()) ? errorCode : errorMessage;
        }
    }
}
