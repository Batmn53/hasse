package com.hasse.server.engine;

import com.hasse.server.config.HasseProperties;
import io.micrometer.core.instrument.MeterRegistry;
import java.sql.SQLException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongConsumer;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionOperations;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Executes an entire database transaction inside {@code PROPAGATION_REQUIRES_NEW} and retries
 * cleanly from scratch on PostgreSQL deadlock SQLState {@code 40P01}, logging and counting every occurrence.
 *
 * <p>Deadlock retries exist strictly as a resilience backstop for transient engine/index contention;
 * concurrency tests assert {@code deadlockCount() == 0} so retries never mask a lock-ordering bug.
 */
@Component
public class DeadlockRetryExecutor {

    private static final Logger log = LoggerFactory.getLogger(DeadlockRetryExecutor.class);
    private static final String PG_DEADLOCK_SQL_STATE = "40P01";

    private final TransactionOperations txOperations;
    private final MeterRegistry meterRegistry;
    private final int maxAttempts;
    private final LongConsumer sleeper;
    private final AtomicLong deadlockCounter = new AtomicLong(0L);

    @Autowired
    public DeadlockRetryExecutor(
            PlatformTransactionManager transactionManager,
            MeterRegistry meterRegistry,
            HasseProperties properties
    ) {
        this(
                createRequiresNewTemplate(transactionManager),
                meterRegistry,
                properties.engine().deadlockMaxRetries(),
                ms -> {
                    try {
                        Thread.sleep(ms);
                    } catch (InterruptedException ex) {
                        Thread.currentThread().interrupt();
                    }
                }
        );
    }

    DeadlockRetryExecutor(
            TransactionOperations txOperations,
            MeterRegistry meterRegistry,
            int maxAttempts,
            LongConsumer sleeper
    ) {
        if (maxAttempts < 1) {
            throw new IllegalArgumentException("maxAttempts must be >= 1");
        }
        this.txOperations = txOperations;
        this.meterRegistry = meterRegistry;
        this.maxAttempts = maxAttempts;
        this.sleeper = sleeper;
    }

    public <T> T executeInTransaction(String operationName, Supplier<T> action) {
        for (int attempt = 1; ; attempt++) {
            try {
                return txOperations.execute(status -> action.get());
            } catch (RuntimeException ex) {
                if (!isDeadlock(ex)) {
                    throw ex;
                }
                deadlockCounter.incrementAndGet();
                meterRegistry.counter("hasse.db.deadlock.retries", "operation", operationName).increment();
                log.warn(
                        "PostgreSQL deadlock (40P01) on operation='{}' (attempt {}/{}): {}",
                        operationName,
                        attempt,
                        maxAttempts,
                        ex.getMessage()
                );
                if (attempt >= maxAttempts) {
                    throw ex;
                }
                long jitterMs = 5L + ThreadLocalRandom.current().nextLong(16L);
                sleeper.accept(jitterMs);
            }
        }
    }

    public long deadlockCount() {
        return deadlockCounter.get();
    }

    public void resetDeadlockCountForTesting() {
        deadlockCounter.set(0L);
    }

    static boolean isDeadlock(Throwable throwable) {
        Throwable current = throwable;
        while (current != null) {
            if (current instanceof SQLException sqlEx && PG_DEADLOCK_SQL_STATE.equals(sqlEx.getSQLState())) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    private static TransactionTemplate createRequiresNewTemplate(PlatformTransactionManager transactionManager) {
        TransactionTemplate template = new TransactionTemplate(transactionManager);
        template.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        return template;
    }
}
