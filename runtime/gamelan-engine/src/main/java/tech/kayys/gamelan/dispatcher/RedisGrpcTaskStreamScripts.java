
package tech.kayys.gamelan.dispatcher;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Objects;

/**
 * Redis Lua commands for the partitioned gRPC stream broker.
 *
 * <p>The scripts are isolated primitives. The Redis broker must not advertise
 * fenced support until partition-aware consumption, recovery, and lifecycle
 * wiring are implemented together.</p>
 */
final class RedisGrpcTaskStreamScripts {

    private static final String ASSIGN = load("/redis/grpc-task-stream-assign.lua");
    private static final String VERIFY = load("/redis/grpc-task-stream-verify.lua");
    private static final String RECOVERY_VERIFY = load("/redis/grpc-task-stream-recovery-verify.lua");
    private static final String ACK = load("/redis/grpc-task-stream-ack.lua");
    private static final String COMPLETE = load("/redis/grpc-task-stream-complete.lua");

    private RedisGrpcTaskStreamScripts() {
    }

    static List<String> assignCommand(
            RedisGrpcTaskStreamKeyspace keyspace,
            String serializedPayload,
            String executorId,
            DispatchContext context,
            String taskId) {
        Objects.requireNonNull(keyspace, "keyspace cannot be null");
        Objects.requireNonNull(context, "context cannot be null");
        if (serializedPayload == null || serializedPayload.isEmpty()) {
            throw new IllegalArgumentException("serializedPayload cannot be empty");
        }
        requireText(executorId, "executorId");
        requireText(taskId, "taskId");
        DispatchContext effective = effectiveContext(context);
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
                Long.toString(effective.fencingToken()),
                taskId);
    }

    static String assignScript() {
        return ASSIGN;
    }

    static List<String> verifyCommand(
            RedisGrpcTaskStreamKeyspace keyspace,
            String executorId,
            DispatchContext context) {
        Objects.requireNonNull(keyspace, "keyspace cannot be null");
        requireText(executorId, "executorId");
        DispatchContext effective = effectiveContext(context);
        return List.of(
                VERIFY,
                "2",
                keyspace.ownerKey(),
                keyspace.assignmentKey(),
                executorId.trim(),
                effective.leaseId(),
                Long.toString(effective.fencingToken()));
    }

    static String verifyScript() {
        return VERIFY;
    }

    /**
     * Validates a message already claimed by XAUTOCLAIM against the complete
     * persisted assignment envelope. This is read-only: failed validation must
     * leave the PEL entry and assignment metadata intact for later recovery.
     */
    static List<String> recoveryVerifyCommand(
            RedisGrpcTaskStreamKeyspace keyspace,
            String executorId,
            DispatchContext context,
            String taskId,
            String claimedMessageId) {
        Objects.requireNonNull(keyspace, "keyspace cannot be null");
        requireText(executorId, "executorId");
        requireText(taskId, "taskId");
        requireText(claimedMessageId, "claimedMessageId");
        DispatchContext effective = effectiveContext(context);
        return List.of(
                RECOVERY_VERIFY, "3",
                keyspace.ownerKey(), keyspace.messageKey(), keyspace.assignmentKey(),
                executorId.trim(), effective.leaseId(),
                Long.toString(effective.fencingToken()), taskId, claimedMessageId);
    }

    static String recoveryVerifyScript() {
        return RECOVERY_VERIFY;
    }

    static List<String> acknowledgeCommand(
            RedisGrpcTaskStreamKeyspace keyspace,
            String executorId,
            DispatchContext context,
            long acknowledgedAtEpochMillis,
            String taskId) {
        Objects.requireNonNull(keyspace, "keyspace cannot be null");
        requireText(executorId, "executorId");
        requireText(taskId, "taskId");
        if (acknowledgedAtEpochMillis < 0) {
            throw new IllegalArgumentException("acknowledgedAtEpochMillis cannot be negative");
        }
        DispatchContext effective = effectiveContext(context);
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

    static List<String> completeCommand(
            RedisGrpcTaskStreamKeyspace keyspace,
            String consumerGroup,
            String executorId,
            DispatchContext context,
            String taskId) {
        Objects.requireNonNull(keyspace, "keyspace cannot be null");
        requireText(consumerGroup, "consumerGroup");
        requireText(executorId, "executorId");
        requireText(taskId, "taskId");
        DispatchContext effective = effectiveContext(context);
        return List.of(
                COMPLETE,
                "5",
                keyspace.streamKey(),
                keyspace.ownerKey(),
                keyspace.messageKey(),
                keyspace.assignmentKey(),
                keyspace.inFlightKey(),
                consumerGroup,
                executorId.trim(),
                effective.leaseId(),
                Long.toString(effective.fencingToken()),
                taskId);
    }

    static String completeScript() {
        return COMPLETE;
    }

    private static DispatchContext effectiveContext(DispatchContext context) {
        DispatchContext effective = context != null ? context : DispatchContext.unfenced();
        if (effective.fenced() && effective.leaseId().isBlank()) {
            throw new IllegalArgumentException("fenced operation requires a leaseId");
        }
        return effective;
    }

    private static String requireText(String value, String name) {
        Objects.requireNonNull(value, name + " cannot be null");
        if (value.isBlank()) {
            throw new IllegalArgumentException(name + " cannot be blank");
        }
        return value;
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