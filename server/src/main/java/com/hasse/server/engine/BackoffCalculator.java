package com.hasse.server.engine;

import java.util.concurrent.ThreadLocalRandom;
import java.util.function.LongUnaryOperator;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/**
 * Computes full-jitter exponential backoff delays:
 * {@code delay = random(0, min(cap, base * 2^(attempt - 1)))}.
 */
@Component
public class BackoffCalculator {

    private final LongUnaryOperator uniformLongGenerator;

    @Autowired
    public BackoffCalculator() {
        this(boundExclusive -> ThreadLocalRandom.current().nextLong(boundExclusive));
    }

    BackoffCalculator(LongUnaryOperator uniformLongGenerator) {
        this.uniformLongGenerator = uniformLongGenerator;
    }

    public long computeDelayMs(int attemptNumber, long baseDelayMs, long maxDelayMs) {
        long cap = computeCapMs(attemptNumber, baseDelayMs, maxDelayMs);
        if (cap == 0L) {
            return 0L;
        }
        long boundExclusive = cap == Long.MAX_VALUE ? Long.MAX_VALUE : cap + 1L;
        long sampled = uniformLongGenerator.applyAsLong(boundExclusive);
        if (sampled < 0L || sampled > cap) {
            throw new IllegalStateException("Random delay %d outside [0, %d]".formatted(sampled, cap));
        }
        return sampled;
    }

    public long computeCapMs(int attemptNumber, long baseDelayMs, long maxDelayMs) {
        if (attemptNumber < 1) {
            throw new IllegalArgumentException("attemptNumber must be >= 1, got " + attemptNumber);
        }
        if (baseDelayMs < 0L) {
            throw new IllegalArgumentException("baseDelayMs must be >= 0, got " + baseDelayMs);
        }
        if (maxDelayMs < baseDelayMs) {
            throw new IllegalArgumentException(
                    "maxDelayMs (%d) must be >= baseDelayMs (%d)".formatted(maxDelayMs, baseDelayMs)
            );
        }
        if (baseDelayMs == 0L || maxDelayMs == 0L) {
            return 0L;
        }
        int shift = Math.min(attemptNumber - 1, 62);
        long multiplier = 1L << shift;
        if (baseDelayMs > maxDelayMs / multiplier) {
            return maxDelayMs;
        }
        return Math.min(maxDelayMs, baseDelayMs * multiplier);
    }
}
