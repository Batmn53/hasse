package com.hasse.server.grpc;

import com.hasse.proto.v1.ClaimTasksRequest;
import com.hasse.proto.v1.ClaimTasksResponse;
import com.hasse.proto.v1.ClaimedTaskProto;
import com.hasse.proto.v1.CompleteTaskRequest;
import com.hasse.proto.v1.CompleteTaskResponse;
import com.hasse.proto.v1.FailTaskRequest;
import com.hasse.proto.v1.FailTaskResponse;
import com.hasse.proto.v1.HeartbeatTaskRequest;
import com.hasse.proto.v1.HeartbeatTaskResponse;
import com.hasse.proto.v1.MutationOutcomeProto;
import com.hasse.proto.v1.PingRequest;
import com.hasse.proto.v1.PingResponse;
import com.hasse.proto.v1.RejectionReasonProto;
import com.hasse.proto.v1.WorkerCoordinatorServiceGrpc;
import com.hasse.server.config.PayloadTooLargeException;
import com.hasse.server.engine.ClaimedTask;
import com.hasse.server.engine.CompletionResult;
import com.hasse.server.engine.FailureResult;
import com.hasse.server.engine.HeartbeatResult;
import com.hasse.server.engine.RejectionReason;
import com.hasse.server.engine.TaskExecutionRepository.TaskStateSnapshot;
import com.hasse.server.engine.TaskExecutionService;
import com.hasse.server.support.CanonicalJson;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.Optional;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;

/**
 * Authoritative gRPC control-plane endpoint for worker leases, heartbeats, completions, and failures.
 *
 * <p>Note: Phase 3 intentionally binds plaintext gRPC without transport authentication; in Compose
 * port 9090 is published only on {@code 127.0.0.1} until transport security is introduced.
 */
@Service
public class WorkerCoordinatorGrpcService extends WorkerCoordinatorServiceGrpc.WorkerCoordinatorServiceImplBase {

    private static final Logger log = LoggerFactory.getLogger(WorkerCoordinatorGrpcService.class);

    private final TaskExecutionService taskExecutionService;
    private final CanonicalJson canonicalJson;
    private final String serverId;

    public WorkerCoordinatorGrpcService(TaskExecutionService taskExecutionService, CanonicalJson canonicalJson) {
        this.taskExecutionService = taskExecutionService;
        this.canonicalJson = canonicalJson;
        this.serverId = resolveHostname() + "-" + UUID.randomUUID().toString().substring(0, 8);
    }

    @Override
    public void ping(PingRequest request, StreamObserver<PingResponse> responseObserver) {
        try {
            if (request.getWorkerId().isBlank()) {
                throw new IllegalArgumentException("worker_id must not be blank");
            }
            responseObserver.onNext(PingResponse.newBuilder()
                    .setServerId(serverId)
                    .setServerEpochMs(System.currentTimeMillis())
                    .build());
            responseObserver.onCompleted();
        } catch (IllegalArgumentException ex) {
            responseObserver.onError(Status.INVALID_ARGUMENT.withDescription(ex.getMessage()).asRuntimeException());
        } catch (RuntimeException ex) {
            log.error("gRPC Ping failed for worker {}", request.getWorkerId(), ex);
            responseObserver.onError(Status.INTERNAL.withDescription("Internal coordinator error").asRuntimeException());
        }
    }

    @Override
    public void claimTasks(ClaimTasksRequest request, StreamObserver<ClaimTasksResponse> responseObserver) {
        try {
            ClaimTasksResponse.Builder builder = ClaimTasksResponse.newBuilder()
                    .setServerEpochMs(System.currentTimeMillis());
            for (ClaimedTask task : taskExecutionService.claimTasks(
                    request.getWorkerId(),
                    request.getSupportedTaskTypesList(),
                    request.getMaxTasks()
            )) {
                builder.addTasks(toProtoTask(task));
            }
            responseObserver.onNext(builder.build());
            responseObserver.onCompleted();
        } catch (IllegalArgumentException ex) {
            responseObserver.onError(Status.INVALID_ARGUMENT.withDescription(ex.getMessage()).asRuntimeException());
        } catch (RuntimeException ex) {
            log.error("gRPC ClaimTasks failed for worker {}", request.getWorkerId(), ex);
            responseObserver.onError(Status.INTERNAL.withDescription("Internal coordinator error").asRuntimeException());
        }
    }

    @Override
    public void heartbeatTask(HeartbeatTaskRequest request, StreamObserver<HeartbeatTaskResponse> responseObserver) {
        try {
            UUID taskId = parseUuid(request.getTaskId(), "task_id");
            HeartbeatResult result = taskExecutionService.heartbeatTask(
                    taskId,
                    request.getWorkerId(),
                    request.getFencingToken()
            );
            HeartbeatTaskResponse response = switch (result) {
                case HeartbeatResult.Renewed renewed -> HeartbeatTaskResponse.newBuilder()
                        .setOutcome(MutationOutcomeProto.APPLIED)
                        .setRejectionReason(RejectionReasonProto.REJECTION_REASON_UNSPECIFIED)
                        .setCurrentFencingToken(renewed.fencingToken())
                        .setCurrentTaskState("RUNNING")
                        .setCancelRequested(false)
                        .setGrantedLeaseMs(renewed.grantedLeaseMs())
                        .setLeaseExpiresAtEpochMs(renewed.leaseExpiresAt().toInstant().toEpochMilli())
                        .setAttemptDeadlineAtEpochMs(renewed.attemptDeadlineAt().toInstant().toEpochMilli())
                        .setServerEpochMs(System.currentTimeMillis())
                        .build();
                case HeartbeatResult.AlreadyFinalized finalized -> HeartbeatTaskResponse.newBuilder()
                        .setOutcome(MutationOutcomeProto.ALREADY_APPLIED)
                        .setRejectionReason(RejectionReasonProto.REJECTION_REASON_UNSPECIFIED)
                        .setCurrentFencingToken(finalized.fencingToken())
                        .setCurrentTaskState(finalized.currentTaskState().name())
                        .setCancelRequested(false)
                        .setServerEpochMs(System.currentTimeMillis())
                        .build();
                case HeartbeatResult.Rejected rejected -> HeartbeatTaskResponse.newBuilder()
                        .setOutcome(MutationOutcomeProto.REJECTED)
                        .setRejectionReason(mapRejectionReason(rejected.reason()))
                        .setCurrentFencingToken(rejected.currentFencingToken())
                        .setCurrentTaskState(rejected.currentTaskState() == null ? "" : rejected.currentTaskState().name())
                        .setCancelRequested(rejected.reason() == RejectionReason.TASK_CANCELLED)
                        .setServerEpochMs(System.currentTimeMillis())
                        .build();
            };
            responseObserver.onNext(response);
            responseObserver.onCompleted();
        } catch (IllegalArgumentException ex) {
            responseObserver.onError(Status.INVALID_ARGUMENT.withDescription(ex.getMessage()).asRuntimeException());
        } catch (RuntimeException ex) {
            log.error("gRPC HeartbeatTask failed for task {}", request.getTaskId(), ex);
            responseObserver.onError(Status.INTERNAL.withDescription("Internal coordinator error").asRuntimeException());
        }
    }

    @Override
    public void completeTask(CompleteTaskRequest request, StreamObserver<CompleteTaskResponse> responseObserver) {
        try {
            UUID taskId = parseUuid(request.getTaskId(), "task_id");
            JsonNode outputPayload = parseOptionalJsonObject(request.getOutputPayloadJson(), "output_payload_json", true);
            CompletionResult result = taskExecutionService.completeTask(
                    taskId,
                    request.getWorkerId(),
                    request.getFencingToken(),
                    outputPayload
            );
            CompleteTaskResponse.Builder builder = CompleteTaskResponse.newBuilder()
                    .setServerEpochMs(System.currentTimeMillis());
            switch (result) {
                case CompletionResult.Applied applied -> builder
                        .setOutcome(MutationOutcomeProto.APPLIED)
                        .setRejectionReason(RejectionReasonProto.REJECTION_REASON_UNSPECIFIED)
                        .setCurrentFencingToken(request.getFencingToken())
                        .setCurrentTaskState("SUCCEEDED")
                        .setWorkflowRunState(applied.resultingRunState().name());
                case CompletionResult.DuplicateAcknowledged duplicate -> {
                    Optional<TaskStateSnapshot> snapshot = taskExecutionService.findTaskStateSnapshot(taskId);
                    builder.setOutcome(MutationOutcomeProto.ALREADY_APPLIED)
                            .setRejectionReason(RejectionReasonProto.REJECTION_REASON_UNSPECIFIED)
                            .setCurrentFencingToken(snapshot.map(TaskStateSnapshot::fencingToken)
                                    .orElse(request.getFencingToken()))
                            .setCurrentTaskState(snapshot.map(s -> s.taskState().name()).orElse("SUCCEEDED"))
                            .setWorkflowRunState(snapshot.map(s -> s.runState().name()).orElse(""));
                }
                case CompletionResult.Rejected rejected -> {
                    Optional<TaskStateSnapshot> snapshot = taskExecutionService.findTaskStateSnapshot(taskId);
                    builder.setOutcome(MutationOutcomeProto.REJECTED)
                            .setRejectionReason(mapRejectionReason(rejected.reason()))
                            .setCurrentFencingToken(snapshot.map(TaskStateSnapshot::fencingToken).orElse(0L))
                            .setCurrentTaskState(snapshot.map(s -> s.taskState().name()).orElse(""))
                            .setWorkflowRunState(snapshot.map(s -> s.runState().name()).orElse(""));
                }
            }
            responseObserver.onNext(builder.build());
            responseObserver.onCompleted();
        } catch (PayloadTooLargeException ex) {
            responseObserver.onError(Status.RESOURCE_EXHAUSTED.withDescription(ex.getMessage()).asRuntimeException());
        } catch (IllegalArgumentException ex) {
            responseObserver.onError(Status.INVALID_ARGUMENT.withDescription(ex.getMessage()).asRuntimeException());
        } catch (RuntimeException ex) {
            log.error("gRPC CompleteTask failed for task {}", request.getTaskId(), ex);
            responseObserver.onError(Status.INTERNAL.withDescription("Internal coordinator error").asRuntimeException());
        }
    }

    @Override
    public void failTask(FailTaskRequest request, StreamObserver<FailTaskResponse> responseObserver) {
        try {
            UUID taskId = parseUuid(request.getTaskId(), "task_id");
            JsonNode errorDetails = parseOptionalJsonObject(request.getErrorDetailsJson(), "error_details_json", false);
            FailureResult result = taskExecutionService.failTask(
                    taskId,
                    request.getWorkerId(),
                    request.getFencingToken(),
                    request.getRetryable(),
                    request.getErrorCode(),
                    request.getErrorMessage(),
                    errorDetails
            );
            FailTaskResponse.Builder builder = FailTaskResponse.newBuilder()
                    .setServerEpochMs(System.currentTimeMillis());
            Optional<TaskStateSnapshot> snapshot = taskExecutionService.findTaskStateSnapshot(taskId);
            switch (result) {
                case FailureResult.RetryScheduled scheduled -> builder
                        .setOutcome(MutationOutcomeProto.APPLIED)
                        .setRejectionReason(RejectionReasonProto.REJECTION_REASON_UNSPECIFIED)
                        .setCurrentFencingToken(snapshot.map(TaskStateSnapshot::fencingToken)
                                .orElse(request.getFencingToken() + 1))
                        .setCurrentTaskState("RETRY_WAIT")
                        .setWorkflowRunState(snapshot.map(s -> s.runState().name()).orElse("RUNNING"))
                        .setNextRetryAtEpochMs(scheduled.nextRetryAt().toInstant().toEpochMilli())
                        .setDeadLettered(false);
                case FailureResult.DeadLettered deadLettered -> builder
                        .setOutcome(MutationOutcomeProto.APPLIED)
                        .setRejectionReason(RejectionReasonProto.REJECTION_REASON_UNSPECIFIED)
                        .setCurrentFencingToken(snapshot.map(TaskStateSnapshot::fencingToken)
                                .orElse(request.getFencingToken() + 1))
                        .setCurrentTaskState("DEAD")
                        .setWorkflowRunState(deadLettered.resultingRunState().name())
                        .setDeadLettered(true);
                case FailureResult.DuplicateAcknowledged duplicate -> builder
                        .setOutcome(MutationOutcomeProto.ALREADY_APPLIED)
                        .setRejectionReason(RejectionReasonProto.REJECTION_REASON_UNSPECIFIED)
                        .setCurrentFencingToken(snapshot.map(TaskStateSnapshot::fencingToken)
                                .orElse(request.getFencingToken() + 1))
                        .setCurrentTaskState(snapshot.map(s -> s.taskState().name()).orElse(""))
                        .setWorkflowRunState(snapshot.map(s -> s.runState().name()).orElse(""))
                        .setDeadLettered(!duplicate.wasRetryScheduled());
                case FailureResult.Rejected rejected -> builder
                        .setOutcome(MutationOutcomeProto.REJECTED)
                        .setRejectionReason(mapRejectionReason(rejected.reason()))
                        .setCurrentFencingToken(snapshot.map(TaskStateSnapshot::fencingToken).orElse(0L))
                        .setCurrentTaskState(snapshot.map(s -> s.taskState().name()).orElse(""))
                        .setWorkflowRunState(snapshot.map(s -> s.runState().name()).orElse(""))
                        .setDeadLettered(false);
            }
            responseObserver.onNext(builder.build());
            responseObserver.onCompleted();
        } catch (IllegalArgumentException ex) {
            responseObserver.onError(Status.INVALID_ARGUMENT.withDescription(ex.getMessage()).asRuntimeException());
        } catch (RuntimeException ex) {
            log.error("gRPC FailTask failed for task {}", request.getTaskId(), ex);
            responseObserver.onError(Status.INTERNAL.withDescription("Internal coordinator error").asRuntimeException());
        }
    }

    private ClaimedTaskProto toProtoTask(ClaimedTask task) {
        return ClaimedTaskProto.newBuilder()
                .setTaskId(task.taskId().toString())
                .setAttemptId(task.attemptId().toString())
                .setWorkflowRunId(task.workflowRunId().toString())
                .setTaskKey(task.taskKey())
                .setTaskType(task.taskType())
                .setIdempotencyKey(task.idempotencyKey())
                .setReplayEpoch(task.replayEpoch())
                .setInputPayloadJson(task.inputPayloadJson() == null ? "{}" : task.inputPayloadJson())
                .setAttemptNumber(task.attemptNumber())
                .setMaxAttempts(task.maxAttempts())
                .setTimeoutMs(task.timeoutMs())
                .setFencingToken(task.fencingToken())
                .setGrantedLeaseMs(task.grantedLeaseMs())
                .setLeaseExpiresAtEpochMs(task.leaseExpiresAt().toInstant().toEpochMilli())
                .setAttemptDeadlineAtEpochMs(task.attemptDeadlineAt().toInstant().toEpochMilli())
                .setClaimedAtEpochMs(task.claimedAt().toInstant().toEpochMilli())
                .build();
    }

    private UUID parseUuid(String raw, String fieldName) {
        if (raw == null || raw.isBlank()) {
            throw new IllegalArgumentException(fieldName + " must not be blank");
        }
        try {
            return UUID.fromString(raw.trim());
        } catch (IllegalArgumentException ex) {
            throw new IllegalArgumentException("Invalid UUID for " + fieldName + ": " + raw);
        }
    }

    private JsonNode parseOptionalJsonObject(String json, String fieldName, boolean defaultToEmptyObject) {
        if (json == null || json.isBlank()) {
            return defaultToEmptyObject ? canonicalJson.parseTree("{}") : null;
        }
        try {
            JsonNode tree = canonicalJson.parseTree(json);
            if (!tree.isObject()) {
                throw new IllegalArgumentException(fieldName + " must be a JSON object");
            }
            return tree;
        } catch (JacksonException ex) {
            throw new IllegalArgumentException("Invalid JSON for " + fieldName + ": " + ex.getOriginalMessage());
        }
    }

    private RejectionReasonProto mapRejectionReason(RejectionReason reason) {
        return switch (reason) {
            case TASK_NOT_FOUND -> RejectionReasonProto.NOT_FOUND;
            case STALE_FENCING_TOKEN -> RejectionReasonProto.STALE_FENCING_TOKEN;
            case WORKER_MISMATCH -> RejectionReasonProto.WRONG_LEASE_OWNER;
            case TASK_CANCELLED -> RejectionReasonProto.TASK_CANCELLED;
            case LEASE_EXPIRED -> RejectionReasonProto.LEASE_EXPIRED;
            case TASK_TIMED_OUT -> RejectionReasonProto.ATTEMPT_TIMED_OUT;
            case CONFLICTING_DUPLICATE_OPERATION -> RejectionReasonProto.ALREADY_FINALIZED_WITH_DIFFERENT_OUTCOME;
            case INVALID_TASK_STATE -> RejectionReasonProto.INVALID_STATE;
        };
    }

    private static String resolveHostname() {
        try {
            String host = InetAddress.getLocalHost().getHostName();
            return host == null || host.isBlank() ? "server" : host;
        } catch (UnknownHostException ex) {
            return "server";
        }
    }
}
