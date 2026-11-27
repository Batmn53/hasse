package com.hasse.server.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.concurrent.ThreadLocalRandom;
import org.junit.jupiter.api.Test;

class BackoffCalculatorTest {

    @Test
    void computesFullJitterWithinExponentialBounds() {
        BackoffCalculator calculator = new BackoffCalculator();
        long baseMs = 1_000L;
        long maxMs = 10_000L;

        // attempt 1 -> cap = 1000, attempt 2 -> 2000, attempt 3 -> 4000, attempt 4 -> 8000, attempt 5 -> 10000
        long[] expectedCaps = {1_000L, 2_000L, 4_000L, 8_000L, 10_000L, 10_000L};
        for (int attempt = 1; attempt <= expectedCaps.length; attempt++) {
            long expectedCap = expectedCaps[attempt - 1];
            assertThat(calculator.computeCapMs(attempt, baseMs, maxMs)).isEqualTo(expectedCap);

            long minSeen = Long.MAX_VALUE;
            long maxSeen = Long.MIN_VALUE;
            for (int sample = 0; sample < 200; sample++) {
                long delay = calculator.computeDelayMs(attempt, baseMs, maxMs);
                assertThat(delay).isBetween(0L, expectedCap);
                minSeen = Math.min(minSeen, delay);
                maxSeen = Math.max(maxSeen, delay);
            }
            assertThat(maxSeen).isGreaterThan(minSeen);
        }
    }

    @Test
    void handlesZeroBaseDelayAndHighAttemptOverflowSafely() {
        BackoffCalculator maxCapCalculator = new BackoffCalculator(bound -> bound - 1L);
        assertThat(maxCapCalculator.computeDelayMs(1, 0L, 30_000L)).isZero();
        assertThat(maxCapCalculator.computeDelayMs(100, 1_000L, 30_000L)).isEqualTo(30_000L);
        assertThat(maxCapCalculator.computeCapMs(63, 500L, 60_000L)).isEqualTo(60_000L);
        assertThat(maxCapCalculator.computeCapMs(10_000, 500L, Long.MAX_VALUE)).isEqualTo(Long.MAX_VALUE);

        BackoffCalculator zeroCalculator = new BackoffCalculator(bound -> 0L);
        assertThat(zeroCalculator.computeDelayMs(5, 1_000L, 30_000L)).isZero();
    }

    @Test
    void rejectsInvalidArguments() {
        BackoffCalculator calculator = new BackoffCalculator(bound -> ThreadLocalRandom.current().nextLong(bound));
        assertThatThrownBy(() -> calculator.computeDelayMs(0, 1000L, 5000L))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> calculator.computeDelayMs(1, -1L, 5000L))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> calculator.computeDelayMs(1, 5000L, 1000L))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
