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
 * execution. The current scripts are incremental safety primitives; they do not by
 * themselves mean the adapter supports fencing tokens.</p>
 */
final class RedisTaskQueueScripts {

    private static final String RENEW_LEASE = load("/redis/task-queue-renew.lua");
    private static final String ACKNOWLEDGE_UNFENCED = load("/redis/task-queue-acknowledge-unfenced.lua");
    private static final String ACKNOWLEDGE_FENCED = load("/redis/task-queue-acknowledge-fenced.lua");
    private static final String ALLOCATE_FENCING_TOKEN = load("/redis/task-queue-allocate-fencing-token.lua");
    private static final String DEFER_FENCED = load("/redis/task-queue-defer-fenced.lua");
    private static final String RENEW_FENCED = load("/redis/task-queue-renew-fenced.lua");
    private static final String DEFER_DELAYED_FENCED = load("/redis/task-queue-defer-delayed-fenced.lua");
    private static final String PROMOTE_DELAYED = load("/redis/task-queue-promote-delayed.lua");

    private RedisTaskQueueScripts() {
    }

    static List<String> renewLeaseCommand(
            String messageId,
            String consumerName,
            long fencingToken,
            Duration maxIdle) {
        return renewLeaseCommand(RedisTaskQueueKeyspace.legacy(), messageId, consumerName, fencingToken, maxIdle);
    }

    static List<String> renewLeaseCommand(
            RedisTaskQueueKeyspace keyspace,
            String messageId,
            String consumerName,
            long fencingToken,
            Duration maxIdle) {
        Objects.requireNonNull(maxIdle, "maxIdle cannot be null");
        if (maxIdle.isNegative() || maxIdle.isZero() || maxIdle.toMillis() <= 0) {
            throw new IllegalArgumentException("maxIdle must be at least one millisecond");
        }
        if (fencingToken <= 0) {
            throw new IllegalArgumentException("fencingToken must be positive");
        }
        return List.of(
                RENEW_LEASE,
                "2",
                keyspace.streamKey(),
                keyspace.fencingKey(),
                keyspace.consumerGroup(),
                requireText(messageId, "messageId"),
                requireText(consumerName, "consumerName"),
                Long.toString(fencingToken),
                Long.toString(maxIdle.toMillis()));
    }

    /**
     * Builds an atomic token-allocation command. The Lua script validates the current
     * consumer-group owner before incrementing the token for this stream entry.
     */
    static List<String> allocateFencingTokenCommand(String messageId, String consumerName) {
        return allocateFencingTokenCommand(RedisTaskQueueKeyspace.legacy(), messageId, consumerName);
    }

    static List<String> allocateFencingTokenCommand(
            RedisTaskQueueKeyspace keyspace, String messageId, String consumerName) {
        return List.of(
                ALLOCATE_FENCING_TOKEN,
                "2",
                keyspace.streamKey(),
                keyspace.fencingKey(),
                keyspace.consumerGroup(),
                requireText(messageId, "messageId"),
                requireText(consumerName, "consumerName"));
    }

    static List<String> acknowledgeUnfencedCommand(String messageId) {
        return acknowledgeUnfencedCommand(RedisTaskQueueKeyspace.legacy(), messageId);
    }

    static List<String> acknowledgeUnfencedCommand(RedisTaskQueueKeyspace keyspace, String messageId) {
        return List.of(
                ACKNOWLEDGE_UNFENCED,
                "2",
                keyspace.streamKey(),
                keyspace.fencingKey(),
                keyspace.consumerGroup(),
                requireText(messageId, "messageId"));
    }

    static List<String> deferFencedCommand(
            String messageId,
            String consumerName,
            long fencingToken,
            Duration maxIdle,
            String serializedPayload) {
        return deferFencedCommand(RedisTaskQueueKeyspace.legacy(), messageId, consumerName, fencingToken, maxIdle, serializedPayload);
    }

    static List<String> deferFencedCommand(
            RedisTaskQueueKeyspace keyspace,
            String messageId,
            String consumerName,
            long fencingToken,
            Duration maxIdle,
            String serializedPayload) {
        Objects.requireNonNull(maxIdle, "maxIdle cannot be null");
        if (maxIdle.isNegative() || maxIdle.isZero() || maxIdle.toMillis() <= 0) {
            throw new IllegalArgumentException("maxIdle must be at least one millisecond");
        }
        return List.of(
                DEFER_FENCED,
                "2",
                keyspace.streamKey(),
                keyspace.fencingKey(),
                keyspace.consumerGroup(),
                requireText(messageId, "messageId"),
                requireText(consumerName, "consumerName"),
                requireToken(fencingToken),
                Long.toString(maxIdle.toMillis()),
                Objects.requireNonNull(serializedPayload, "serializedPayload cannot be null"));
    }

    static List<String> acknowledgeFencedCommand(
            String messageId,
            String consumerName,
            long fencingToken) {
        return acknowledgeFencedCommand(RedisTaskQueueKeyspace.legacy(), messageId, consumerName, fencingToken);
    }

    static List<String> acknowledgeFencedCommand(
            RedisTaskQueueKeyspace keyspace,
            String messageId,
            String consumerName,
            long fencingToken) {
        return List.of(
                ACKNOWLEDGE_FENCED,
                "2",
                keyspace.streamKey(),
                keyspace.fencingKey(),
                keyspace.consumerGroup(),
                requireText(messageId, "messageId"),
                requireText(consumerName, "consumerName"),
                requireToken(fencingToken));
    }

    static List<String> renewFencedCommand(
            String messageId,
            String consumerName,
            long fencingToken,
            Duration maxIdle) {
        return renewFencedCommand(RedisTaskQueueKeyspace.legacy(), messageId, consumerName, fencingToken, maxIdle);
    }

    static List<String> renewFencedCommand(
            RedisTaskQueueKeyspace keyspace,
            String messageId,
            String consumerName,
            long fencingToken,
            Duration maxIdle) {
        Objects.requireNonNull(maxIdle, "maxIdle cannot be null");
        if (maxIdle.isNegative() || maxIdle.isZero() || maxIdle.toMillis() <= 0) {
            throw new IllegalArgumentException("maxIdle must be at least one millisecond");
        }
        return List.of(
                RENEW_FENCED,
                "2",
                keyspace.streamKey(),
                keyspace.fencingKey(),
                keyspace.consumerGroup(),
                requireText(messageId, "messageId"),
                requireText(consumerName, "consumerName"),
                requireToken(fencingToken),
                Long.toString(maxIdle.toMillis()));
    }

    static List<String> deferDelayedFencedCommand(
            RedisTaskQueueKeyspace keyspace,
            String messageId,
            String consumerName,
            long fencingToken,
            Duration maxIdle,
            long dueAtEpochMillis,
            String delayedRecordId,
            String serializedPayload) {
        requireDelayedKeyspace(keyspace);
        Objects.requireNonNull(maxIdle, "maxIdle cannot be null");
        if (maxIdle.isNegative() || maxIdle.isZero() || maxIdle.toMillis() <= 0) {
            throw new IllegalArgumentException("maxIdle must be at least one millisecond");
        }
        if (dueAtEpochMillis < 0) {
            throw new IllegalArgumentException("dueAtEpochMillis cannot be negative");
        }
        if (fencingToken <= 0) {
            throw new IllegalArgumentException("fencingToken must be positive");
        }
        return List.of(
                DEFER_DELAYED_FENCED,
                "4",
                keyspace.streamKey(),
                keyspace.fencingKey(),
                keyspace.delayedIndexKey(),
                keyspace.delayedPayloadKey(),
                keyspace.consumerGroup(),
                requireText(messageId, "messageId"),
                requireText(consumerName, "consumerName"),
                Long.toString(fencingToken),
                Long.toString(maxIdle.toMillis()),
                Long.toString(dueAtEpochMillis),
                requireText(delayedRecordId, "delayedRecordId"),
                requirePayload(serializedPayload));
    }

    static List<String> promoteDelayedCommand(
            RedisTaskQueueKeyspace keyspace,
            long nowEpochMillis,
            int batchSize) {
        requireDelayedKeyspace(keyspace);
        if (nowEpochMillis < 0) {
            throw new IllegalArgumentException("nowEpochMillis cannot be negative");
        }
        if (batchSize <= 0 || batchSize > 10_000) {
            throw new IllegalArgumentException("batchSize must be between 1 and 10000");
        }
        return List.of(
                PROMOTE_DELAYED,
                "3",
                keyspace.streamKey(),
                keyspace.delayedIndexKey(),
                keyspace.delayedPayloadKey(),
                Long.toString(nowEpochMillis),
                Integer.toString(batchSize));
    }

    private static String requirePayload(String payload) {
        if (payload == null || payload.isEmpty()) {
            throw new IllegalArgumentException("serializedPayload cannot be empty");
        }
        // Do not trim or normalize codec output: Lua must receive the exact serialized bytes.
        return payload;
    }

    private static void requireDelayedKeyspace(RedisTaskQueueKeyspace keyspace) {
        Objects.requireNonNull(keyspace, "keyspace cannot be null");
        if (keyspace.version() != RedisTaskQueueKeyspace.Version.V2
                || keyspace.delayedIndexKey() == null
                || keyspace.delayedPayloadKey() == null) {
            throw new IllegalArgumentException("Durable delayed queue requires a V2 Redis keyspace");
        }
    }

    static String deferDelayedFencedScript() {
        return DEFER_DELAYED_FENCED;
    }

    static String promoteDelayedScript() {
        return PROMOTE_DELAYED;
    }

    static String deferFencedScript() {
        return DEFER_FENCED;
    }

    static String acknowledgeUnfencedScript() {
        return ACKNOWLEDGE_UNFENCED;
    }

    static String acknowledgeFencedScript() {
        return ACKNOWLEDGE_FENCED;
    }

    static String renewFencedScript() {
        return RENEW_FENCED;
    }

    static String renewLeaseScript() {
        return RENEW_LEASE;
    }

    static String allocateFencingTokenScript() {
        return ALLOCATE_FENCING_TOKEN;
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

    private static String requireToken(long token) {
        if (token <= 0) {
            throw new IllegalArgumentException("fencingToken must be positive");
        }
        return Long.toString(token);
    }

    private static String requireText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " cannot be blank");
        }
        return value.trim();
    }
}
