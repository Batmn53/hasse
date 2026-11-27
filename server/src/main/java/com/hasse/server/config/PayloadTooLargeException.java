package com.hasse.server.config;

public class PayloadTooLargeException extends RuntimeException {

    private final String limitName;
    private final int maxBytes;
    private final long actualBytes;

    public PayloadTooLargeException(String limitName, int maxBytes, long actualBytes) {
        super("Payload exceeds %s: %d bytes > max %d bytes".formatted(limitName, actualBytes, maxBytes));
        this.limitName = limitName;
        this.maxBytes = maxBytes;
        this.actualBytes = actualBytes;
    }

    public String getLimitName() {
        return limitName;
    }

    public int getMaxBytes() {
        return maxBytes;
    }

    public long getActualBytes() {
        return actualBytes;
    }
}
