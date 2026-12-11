package tech.kayys.gamelan.scheduler.redis;

import java.util.Objects;
import java.util.regex.Pattern;

/**
 * Immutable, validated Redis key layout for one logical task queue.
 *
 * <p>Resolve this object once when constructing the adapter. Do not refresh or
 * mutate its values while consumers are active.</p>
 */
public record RedisTaskQueueKeyspace(
        Version version,
        String queueName,
        String streamKey,
        String fencingKey,
        String delayedIndexKey,
        String delayedPayloadKey,
        String consumerGroup) {

    public static final String DEFAULT_QUEUE_NAME = "default";
    public static final String LEGACY_STREAM_KEY = "workflow:tasks:stream";
    public static final String LEGACY_FENCING_KEY = "workflow:tasks:fencing";
    public static final String LEGACY_CONSUMER_GROUP = "gamelan-engine-group";

    private static final Pattern QUEUE_NAME_PATTERN =
            Pattern.compile("[A-Za-z0-9][A-Za-z0-9._-]{0,63}");
    private static final Pattern GROUP_NAME_PATTERN =
            Pattern.compile("[A-Za-z0-9][A-Za-z0-9._:-]{0,127}");

    public RedisTaskQueueKeyspace {
        Objects.requireNonNull(version, "version cannot be null");
        requireQueueName(queueName);
        requireKey(streamKey, "streamKey");
        requireKey(fencingKey, "fencingKey");
        requireText(consumerGroup, "consumerGroup");
        if (version == Version.V1) {
            if (!LEGACY_STREAM_KEY.equals(streamKey)
                    || !LEGACY_FENCING_KEY.equals(fencingKey)
                    || delayedIndexKey != null
                    || delayedPayloadKey != null) {
                throw new IllegalArgumentException("V1 keyspace must preserve the fixed legacy keys");
            }
        } else {
            requireKey(delayedIndexKey, "delayedIndexKey");
            requireKey(delayedPayloadKey, "delayedPayloadKey");
            String expectedTag = "{" + queueName + "}";
            if (!containsHashTag(streamKey, expectedTag)
                    || !containsHashTag(fencingKey, expectedTag)
                    || !containsHashTag(delayedIndexKey, expectedTag)
                    || !containsHashTag(delayedPayloadKey, expectedTag)) {
                throw new IllegalArgumentException("All V2 keys must use the queue's common Redis hash tag");
            }
        }
    }

    public static RedisTaskQueueKeyspace resolve(String version, String queueName, String consumerGroupOverride) {
        Version parsedVersion = Version.parse(version);
        String normalizedQueueName = requireQueueName(queueName);
        String group = consumerGroupOverride == null || consumerGroupOverride.isBlank()
                ? defaultGroup(parsedVersion, normalizedQueueName)
                : requireGroupName(consumerGroupOverride);

        if (parsedVersion == Version.V1) {
            return new RedisTaskQueueKeyspace(
                    parsedVersion,
                    normalizedQueueName,
                    LEGACY_STREAM_KEY,
                    LEGACY_FENCING_KEY,
                    null,
                    null,
                    group);
        }

        String prefix = "gamelan:v2:{" + normalizedQueueName + "}:tasks:";
        return new RedisTaskQueueKeyspace(
                parsedVersion,
                normalizedQueueName,
                prefix + "stream",
                prefix + "fencing",
                prefix + "delayed:index",
                prefix + "delayed:payload",
                group);
    }

    public static RedisTaskQueueKeyspace legacy() {
        return resolve("v1", DEFAULT_QUEUE_NAME, null);
    }

    private static String defaultGroup(Version version, String queueName) {
        return version == Version.V1
                ? LEGACY_CONSUMER_GROUP
                : LEGACY_CONSUMER_GROUP + ":v2:" + queueName;
    }

    private static String requireQueueName(String value) {
        if (value == null || !QUEUE_NAME_PATTERN.matcher(value).matches()) {
            throw new IllegalArgumentException(
                    "queueName must match [A-Za-z0-9][A-Za-z0-9._-]{0,63}");
        }
        return value;
    }

    private static String requireGroupName(String value) {
        if (value == null || !GROUP_NAME_PATTERN.matcher(value).matches()) {
            throw new IllegalArgumentException("consumerGroup must be a non-blank safe identifier");
        }
        return value;
    }

    private static void requireKey(String value, String name) {
        requireText(value, name);
    }

    private static String requireText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " cannot be blank");
        }
        return value;
    }

    private static boolean containsHashTag(String key, String expectedTag) {
        int open = key.indexOf('{');
        int close = key.indexOf('}', open + 1);
        return open >= 0 && close > open && expectedTag.equals(key.substring(open, close + 1));
    }

    public enum Version {
        V1,
        V2;

        public static Version parse(String value) {
            if (value == null) {
                throw new IllegalArgumentException("keyspace version cannot be null");
            }
            return switch (value.trim().toLowerCase(java.util.Locale.ROOT)) {
                case "v1" -> V1;
                case "v2" -> V2;
                default -> throw new IllegalArgumentException("Unsupported Redis keyspace version: " + value);
            };
        }
    }
}
