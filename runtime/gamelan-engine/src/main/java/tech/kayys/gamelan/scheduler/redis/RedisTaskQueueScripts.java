package tech.kayys.gamelan.scheduler.redis;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Objects;

/**
 * Redis Lua command definitions used by the Streams task queue.
 *
 * <p>Scripts keep ownership checks and their corresponding mutations inside one Redis
 * execution. This renewal script is an incremental safety improvement; it does not by
 * itself mean the adapter supports fencing tokens.</p>
 */
final class RedisTaskQueueScripts {

    private static final String RENEW_LEASE = load("/redis/task-queue-renew.lua");

    private RedisTaskQueueScripts() {
    }

    static List<String> renewLeaseCommand(String messageId, String consumerName, Duration maxIdle) {
        Objects.requireNonNull(maxIdle, "maxIdle cannot be null");
        if (maxIdle.isNegative() || maxIdle.isZero() || maxIdle.toMillis() <= 0) {
            throw new IllegalArgumentException("maxIdle must be at least one millisecond");
        }
        return List.of(
                RENEW_LEASE,
                "1",
                RedisTaskQueue.STREAM_KEY,
                RedisTaskQueue.GROUP_NAME,
                requireText(messageId, "messageId"),
                requireText(consumerName, "consumerName"),
                Long.toString(maxIdle.toMillis()));
    }

    static String renewLeaseScript() {
        return RENEW_LEASE;
    }

    private static String load(String resource) {
        try (InputStream input = RedisTaskQueueScripts.class.getResourceAsStream(resource)) {
            if (input == null) {
                throw new IllegalStateException("Missing Redis Lua resource: " + resource);
            }
            return new String(input.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException error) {
            throw new ExceptionInInitializerError(error);
        }
    }

    private static String requireText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " cannot be blank");
        }
        return value.trim();
    }
}
