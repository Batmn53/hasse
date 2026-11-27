package com.hasse.server.dag;

import java.util.List;

public class DagValidationException extends RuntimeException {

    private final List<String> errors;

    public DagValidationException(String message) {
        this(message, List.of(message));
    }

    public DagValidationException(String message, List<String> errors) {
        super(message);
        this.errors = List.copyOf(errors);
    }

    public List<String> getErrors() {
        return errors;
    }
}
