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

    private RedisGrpcTaskStreamScripts() {
    }

    static List<String> assignCommand(
            RedisGrpcTaskStreamKeyspace keyspace,
            String serializedPayload,
            String executorId) {
        Objects.requireNonNull(keyspace, "keyspace cannot be null");
        if (serializedPayload == null || serializedPayload.isEmpty()) {
            throw new IllegalArgumentException("serializedPayload cannot be empty");
        }
        if (executorId == null || executorId.isBlank()) {
            throw new IllegalArgumentException("executorId cannot be blank");
        }
        return List.of(
                ASSIGN,
                "3",
                keyspace.streamKey(),
                keyspace.ownerKey(),
                keyspace.messageKey(),
                serializedPayload,
                executorId.trim());
    }

    static String assignScript() {
        return ASSIGN;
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
