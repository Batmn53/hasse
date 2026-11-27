package com.hasse.worker.runtime;

import com.hasse.proto.v1.ClaimTasksRequest;
import com.hasse.proto.v1.ClaimTasksResponse;
import com.hasse.proto.v1.CompleteTaskRequest;
import com.hasse.proto.v1.CompleteTaskResponse;
import com.hasse.proto.v1.FailTaskRequest;
import com.hasse.proto.v1.FailTaskResponse;
import com.hasse.proto.v1.HeartbeatTaskRequest;
import com.hasse.proto.v1.HeartbeatTaskResponse;
import com.hasse.proto.v1.PingRequest;
import com.hasse.proto.v1.PingResponse;
import com.hasse.proto.v1.WorkerCoordinatorServiceGrpc;
import com.hasse.worker.config.WorkerProperties;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import jakarta.annotation.PreDestroy;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/**
 * Isolated gRPC client wrapping {@link WorkerCoordinatorServiceGrpc.WorkerCoordinatorServiceBlockingStub}
 * with explicit per-RPC deadlines on every outbound control-plane request.
 */
@Component
public class WorkerGrpcClient implements AutoCloseable {

    private final ManagedChannel channel;
    private final WorkerCoordinatorServiceGrpc.WorkerCoordinatorServiceBlockingStub stub;
    private final long rpcDeadlineMs;

    @Autowired
    public WorkerGrpcClient(WorkerProperties properties) {
        this(
                ManagedChannelBuilder.forAddress(properties.serverHost(), properties.serverPort())
                        .usePlaintext()
                        .build(),
                properties.rpcDeadlineMs()
        );
    }

    public WorkerGrpcClient(String host, int port, long rpcDeadlineMs) {
        this(
                ManagedChannelBuilder.forAddress(host, port)
                        .usePlaintext()
                        .build(),
                rpcDeadlineMs
        );
    }

    public WorkerGrpcClient(ManagedChannel channel, long rpcDeadlineMs) {
        this.channel = channel;
        this.stub = WorkerCoordinatorServiceGrpc.newBlockingStub(channel);
        this.rpcDeadlineMs = Math.max(50L, rpcDeadlineMs);
    }

    public PingResponse ping(String workerId, List<String> supportedTaskTypes) {
        return stub.withDeadlineAfter(rpcDeadlineMs, TimeUnit.MILLISECONDS)
                .ping(PingRequest.newBuilder()
                        .setWorkerId(workerId)
                        .addAllSupportedTaskTypes(supportedTaskTypes)
                        .build());
    }

    public ClaimTasksResponse claimTasks(String workerId, List<String> supportedTaskTypes, int maxTasks) {
        return stub.withDeadlineAfter(rpcDeadlineMs, TimeUnit.MILLISECONDS)
                .claimTasks(ClaimTasksRequest.newBuilder()
                        .setWorkerId(workerId)
                        .addAllSupportedTaskTypes(supportedTaskTypes)
                        .setMaxTasks(maxTasks)
                        .build());
    }

    public HeartbeatTaskResponse heartbeatTask(String workerId, UUID taskId, long fencingToken) {
        return stub.withDeadlineAfter(rpcDeadlineMs, TimeUnit.MILLISECONDS)
                .heartbeatTask(HeartbeatTaskRequest.newBuilder()
                        .setWorkerId(workerId)
                        .setTaskId(taskId.toString())
                        .setFencingToken(fencingToken)
                        .build());
    }

    public CompleteTaskResponse completeTask(
            String workerId,
            UUID taskId,
            long fencingToken,
            String outputPayloadJson
    ) {
        return stub.withDeadlineAfter(rpcDeadlineMs, TimeUnit.MILLISECONDS)
                .completeTask(CompleteTaskRequest.newBuilder()
                        .setWorkerId(workerId)
                        .setTaskId(taskId.toString())
                        .setFencingToken(fencingToken)
                        .setOutputPayloadJson(outputPayloadJson == null ? "{}" : outputPayloadJson)
                        .build());
    }

    public FailTaskResponse failTask(
            String workerId,
            UUID taskId,
            long fencingToken,
            boolean retryable,
            String errorCode,
            String errorMessage,
            String errorDetailsJson
    ) {
        FailTaskRequest.Builder builder = FailTaskRequest.newBuilder()
                .setWorkerId(workerId)
                .setTaskId(taskId.toString())
                .setFencingToken(fencingToken)
                .setRetryable(retryable)
                .setErrorCode(errorCode == null ? "" : errorCode)
                .setErrorMessage(errorMessage == null ? "" : errorMessage);
        if (errorDetailsJson != null && !errorDetailsJson.isBlank()) {
            builder.setErrorDetailsJson(errorDetailsJson);
        }
        return stub.withDeadlineAfter(rpcDeadlineMs, TimeUnit.MILLISECONDS)
                .failTask(builder.build());
    }

    @PreDestroy
    @Override
    public void close() {
        channel.shutdownNow();
        try {
            channel.awaitTermination(2, TimeUnit.SECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
    }
}
