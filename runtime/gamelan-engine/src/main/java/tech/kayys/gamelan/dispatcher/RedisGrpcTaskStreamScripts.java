package tech.kayys.gamelan.dispatcher;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Objects;

/**
 * Redis Lua commands for the partitioned gRPC stream broker.
 *
 * <p>These commands are deliberately isolated from the broker until the matching
 * partition-aware consumer and lifecycle operations are available. A caller must
 * never enable fenced streaming based on assignment alone.</p>
 */
final class RedisGrpcTaskStreamScripts {

    private static final String ASSIGN = load("/redis/grpc-task-stream-assign.lua");
    private static final String ACK = load("/redis/grpc-task-stream-ack.lua");

    private RedisGrpcTaskStreamScripts() {
    }

    static List<String> assignCommand(
            RedisGrpcTaskStreamKeyspace keyspace,
            String serializedPayload,
            String executorId) {
        return assignCommand(keyspace, serializedPayload, executorId, DispatchContext.unfenced());
    }

    static List<String> assignCommand(
            RedisGrpcTaskStreamKeyspace keyspace,
            String serializedPayload,
            String executorId,
            DispatchContext context) {
        Objects.requireNonNull(keyspace, "keyspace cannot be null");
        if (serializedPayload == null || serializedPayload.isEmpty()) {
            throw new IllegalArgumentException("serializedPayload cannot be empty");
        }
        if (executorId == null || executorId.isBlank()) {
            throw new IllegalArgumentException("executorId cannot be blank");
        }
        DispatchContext effective = context != null ? context : DispatchContext.unfenced();
        if (effective.fenced() && effective.leaseId().isBlank()) {
            throw new IllegalArgumentException("fenced assignment requires a leaseId");
        }
        return List.of(
                ASSIGN,
                "4",
                keyspace.streamKey(),
                keyspace.ownerKey(),
                keyspace.messageKey(),
                keyspace.assignmentKey(),
                serializedPayload,
                executorId.trim(),
                effective.leaseId(),
                Long.toString(effective.fencingToken()));
    }

    static String assignScript() {
        return ASSIGN;
    }

    static List<String> acknowledgeCommand(
            RedisGrpcTaskStreamKeyspace keyspace,
            String executorId,
            DispatchContext context,
            long acknowledgedAtEpochMillis,
            String taskId) {
        Objects.requireNonNull(keyspace, "keyspace cannot be null");
        if (executorId == null || executorId.isBlank()) {
            throw new IllegalArgumentException("executorId cannot be blank");
        }
        if (taskId == null || taskId.isBlank()) {
            throw new IllegalArgumentException("taskId cannot be blank");
        }
        if (acknowledgedAtEpochMillis < 0) {
            throw new IllegalArgumentException("acknowledgedAtEpochMillis cannot be negative");
        }
        DispatchContext effective = context != null ? context : DispatchContext.unfenced();
        if (effective.fenced() && effective.leaseId().isBlank()) {
            throw new IllegalArgumentException("fenced acknowledgement requires a leaseId");
        }
        return List.of(
                ACK,
                "3",
                keyspace.ownerKey(),
                keyspace.assignmentKey(),
                keyspace.inFlightKey(),
                executorId.trim(),
                effective.leaseId(),
                Long.toString(effective.fencingToken()),
                Long.toString(acknowledgedAtEpochMillis),
                taskId);
    }

    static String acknowledgeScript() {
        return ACK;
    }


    private static String load(String resource) {
        try (InputStream input = RedisGrpcTaskStreamScripts.class.getResourceAsStream(resource)) {
            if (input == null) {
                throw new IllegalStateException("Missing Redis Lua resource: " + resource);
            }
            return new String(input.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException error) {
            throw new ExceptionInInitializerError(error);
        }
    }
}