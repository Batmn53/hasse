package com.hasse.server.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.sql.SQLException;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.UncategorizedSQLException;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.SimpleTransactionStatus;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionOperations;

class DeadlockRetryExecutorTest {

    private static final TransactionOperations PASSTHROUGH_TX = new TransactionOperations() {
        @Override
        public <T> T execute(TransactionCallback<T> action) {
            TransactionStatus status = new SimpleTransactionStatus();
            return action.doInTransaction(status);
        }
    };

    @Test
    void retriesWholeTransactionOn40P01AndCountsOccurrences() {
        SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
        DeadlockRetryExecutor executor = new DeadlockRetryExecutor(PASSTHROUGH_TX, meterRegistry, 3, ms -> {});
        AtomicInteger calls = new AtomicInteger(0);

        String result = executor.executeInTransaction("testOp", () -> {
            int attempt = calls.incrementAndGet();
            if (attempt < 3) {
                throw new UncategorizedSQLException(
                        "deadlock",
                        "UPDATE task_instances",
                        new SQLException("deadlock detected", "40P01")
                );
            }
            return "committed";
        });

        assertThat(result).isEqualTo("committed");
        assertThat(calls.get()).isEqualTo(3);
        assertThat(executor.deadlockCount()).isEqualTo(2L);
        assertThat(meterRegistry.counter("hasse.db.deadlock.retries", "operation", "testOp").count())
                .isEqualTo(2.0);
    }

    @Test
    void stopsAfterMaxRetriesAndDoesNotRetryNonDeadlockErrors() {
        SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
        DeadlockRetryExecutor executor = new DeadlockRetryExecutor(PASSTHROUGH_TX, meterRegistry, 2, ms -> {});
        AtomicInteger deadlockCalls = new AtomicInteger(0);

        assertThatThrownBy(() -> executor.executeInTransaction("exhaustOp", () -> {
            deadlockCalls.incrementAndGet();
            throw new UncategorizedSQLException("deadlock", "SQL", new SQLException("deadlock", "40P01"));
        })).isInstanceOf(UncategorizedSQLException.class);

        assertThat(deadlockCalls.get()).isEqualTo(2);
        assertThat(executor.deadlockCount()).isEqualTo(2L);

        AtomicInteger nonDeadlockCalls = new AtomicInteger(0);
        assertThatThrownBy(() -> executor.executeInTransaction("constraintOp", () -> {
            nonDeadlockCalls.incrementAndGet();
            throw new DataIntegrityViolationException("chk", new SQLException("check violation", "23514"));
        })).isInstanceOf(DataIntegrityViolationException.class);

        assertThat(nonDeadlockCalls.get()).isEqualTo(1);
        assertThat(executor.deadlockCount()).isEqualTo(2L);
    }
}
