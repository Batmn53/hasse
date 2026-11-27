package com.hasse.server.engine;

import com.hasse.server.domain.TaskInstance;
import com.hasse.server.domain.WorkflowRun;
import com.hasse.server.persistence.WorkflowRunRepository;
import com.hasse.server.service.ResourceNotFoundException;
import com.hasse.server.service.WorkflowRunService.RunDetails;
import java.util.List;
import java.util.UUID;
import org.springframework.stereotype.Service;

/**
 * Implements hard cooperative cancellation for workflow runs.
 *
 * <p>Cancellation immediately increments {@code fencing_token} and transitions all
 * non-terminal tasks to {@code CANCELLED}, blocking any subsequent database writes
 * from workers. In-flight worker code and external side effects may continue briefly
 * until the worker observes {@code TASK_CANCELLED} on its next heartbeat or RPC
 * response and interrupts its execution thread.
 */
@Service
public class WorkflowCancellationService {

    private final WorkflowRunRepository runRepository;
    private final TaskExecutionRepository executionRepository;
    private final DeadlockRetryExecutor deadlockRetryExecutor;

    public WorkflowCancellationService(
            WorkflowRunRepository runRepository,
            TaskExecutionRepository executionRepository,
            DeadlockRetryExecutor deadlockRetryExecutor
    ) {
        this.runRepository = runRepository;
        this.executionRepository = executionRepository;
        this.deadlockRetryExecutor = deadlockRetryExecutor;
    }

    public RunDetails cancelRun(UUID runId) {
        WorkflowRun initialCheck = runRepository.findById(runId)
                .orElseThrow(() -> new ResourceNotFoundException("Workflow run '%s' not found".formatted(runId)));
        if (initialCheck.state().isTerminal()) {
            return new RunDetails(initialCheck, runRepository.findTaskInstancesByRunId(runId));
        }

        return deadlockRetryExecutor.executeInTransaction("cancelRun", () -> {
            // Strict global lock order: lock all non-terminal task_instances ascending BEFORE
            // touching task_attempts, dead_letter_records, or workflow_runs.
            List<UUID> nonTerminalIds = executionRepository.lockNonTerminalRunTasks(runId);
            if (nonTerminalIds.isEmpty()) {
                WorkflowRun settled = runRepository.findById(runId)
                        .orElseThrow(() -> new ResourceNotFoundException("Workflow run '%s' not found".formatted(runId)));
                return new RunDetails(settled, runRepository.findTaskInstancesByRunId(runId));
            }

            executionRepository.cancelOpenAttemptsForTasks(runId, nonTerminalIds);
            int cancelledTasks = executionRepository.cancelLockedTasks(nonTerminalIds);
            executionRepository.discardPendingDeadLettersForRun(runId);

            if (cancelledTasks > 0) {
                executionRepository.markRunCancelled(runId, cancelledTasks);
            }

            WorkflowRun updatedRun = runRepository.findById(runId)
                    .orElseThrow(() -> new ResourceNotFoundException("Workflow run '%s' not found".formatted(runId)));
            List<TaskInstance> updatedTasks = runRepository.findTaskInstancesByRunId(runId);
            return new RunDetails(updatedRun, updatedTasks);
        });
    }
}
