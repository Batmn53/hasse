package com.hasse.server.engine;

import com.hasse.server.config.HasseProperties;
import java.util.List;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Periodic control-plane background loops for reaping expired leases/deadlines and promoting
 * due {@code RETRY_WAIT} tasks to {@code READY} against PostgreSQL {@code statement_timestamp()}.
 */
@Component
@EnableScheduling
@ConditionalOnProperty(
        prefix = "hasse.engine",
        name = "scheduling-enabled",
        havingValue = "true",
        matchIfMissing = true
)
public class EngineScheduler {

    private static final Logger log = LoggerFactory.getLogger(EngineScheduler.class);

    private final LeaseReaperService leaseReaperService;
    private final TaskExecutionService taskExecutionService;
    private final HasseProperties properties;

    public EngineScheduler(
            LeaseReaperService leaseReaperService,
            TaskExecutionService taskExecutionService,
            HasseProperties properties
    ) {
        this.leaseReaperService = leaseReaperService;
        this.taskExecutionService = taskExecutionService;
        this.properties = properties;
    }

    @Scheduled(fixedDelayString = "${hasse.engine.reaper-scan-interval-ms:1000}")
    public void runLeaseReaper() {
        try {
            leaseReaperService.reapExpiredTasks();
        } catch (RuntimeException ex) {
            log.error("Lease reaper scan failed", ex);
        }
    }

    @Scheduled(fixedDelayString = "${hasse.engine.retry-poll-interval-ms:500}")
    public void promoteDueRetries() {
        try {
            List<UUID> promoted = taskExecutionService.promoteDueRetries(properties.engine().retryPollBatchSize());
            if (!promoted.isEmpty()) {
                log.debug("Promoted {} due retry tasks to READY", promoted.size());
            }
        } catch (RuntimeException ex) {
            log.error("Retry promotion poll failed", ex);
        }
    }
}
