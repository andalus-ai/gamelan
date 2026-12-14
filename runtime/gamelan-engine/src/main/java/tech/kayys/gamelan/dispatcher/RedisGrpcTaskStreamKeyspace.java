package tech.kayys.gamelan.dispatcher;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Objects;

/**
 * Redis Cluster-compatible key layout for one gRPC streamed task assignment.
 *
 * <p>All keys for a task use the same Redis hash tag, allowing assignment,
 * ownership validation, acknowledgement and completion scripts to execute
 * atomically in Redis Cluster. The partition count is part of the persisted
 * layout and must not be changed in place.</p>
 */
public record RedisGrpcTaskStreamKeyspace(
        int partition,
        String hashTag,
        String streamKey,
        String ownerKey,
        String messageKey,
        String assignmentKey,
        String inFlightKey) {

    public static final int DEFAULT_PARTITION_COUNT = 64;
    private static final String PREFIX = "gamelan:grpc-stream:v2:";

    public RedisGrpcTaskStreamKeyspace {
        if (partition < 0) {
            throw new IllegalArgumentException("partition cannot be negative");
        }
        requireText(hashTag, "hashTag");
        requireText(streamKey, "streamKey");
        requireText(ownerKey, "ownerKey");
        requireText(messageKey, "messageKey");
        requireText(assignmentKey, "assignmentKey");
        requireText(inFlightKey, "inFlightKey");
        String expectedTag = "{" + hashTag + "}";
        if (!containsTag(streamKey, expectedTag)
                || !containsTag(ownerKey, expectedTag)
                || !containsTag(messageKey, expectedTag)
                || !containsTag(assignmentKey, expectedTag)
                || !containsTag(inFlightKey, expectedTag)) {
            throw new IllegalArgumentException("All gRPC stream keys must share the same Redis hash tag");
        }
    }

    public static RedisGrpcTaskStreamKeyspace forTask(
            String taskId,
            String executorId,
            int partitionCount) {
        requireText(taskId, "taskId");
        requireText(executorId, "executorId");
        if (partitionCount <= 0) {
            throw new IllegalArgumentException("partitionCount must be positive");
        }

        int partition = Math.floorMod(taskId.hashCode(), partitionCount);
        String tag = hashTag(partition);
        return new RedisGrpcTaskStreamKeyspace(
                partition,
                tag,
                executorStreamKey(executorId, partition),
                taskOwnerKey(taskId, partition),
                taskMessageKey(taskId, partition),
                taskAssignmentKey(taskId, partition),
                executorInFlightKey(executorId, partition));
    }

    /**
     * Returns the executor inbox stream for one partition. Consumers must read
     * every configured partition because task placement is task-hash based.
     */
    public static String executorStreamKey(String executorId, int partition) {
        requireText(executorId, "executorId");
        return partitionRoot(partition) + "executor:" + encode(executorId) + ":tasks";
    }

    public static String executorInFlightKey(String executorId, int partition) {
        requireText(executorId, "executorId");
        return partitionRoot(partition) + "executor:" + encode(executorId) + ":in-flight";
    }

    public static String taskOwnerKey(String taskId, int partition) {
        requireText(taskId, "taskId");
        return partitionRoot(partition) + "task:" + encode(taskId) + ":owner";
    }

    public static String taskMessageKey(String taskId, int partition) {
        requireText(taskId, "taskId");
        return partitionRoot(partition) + "task:" + encode(taskId) + ":message";
    }

    /** Assignment envelope containing executor, lease and fencing token fields. */
    public static String taskAssignmentKey(String taskId, int partition) {
        requireText(taskId, "taskId");
        return partitionRoot(partition) + "task:" + encode(taskId) + ":assignment";
    }

    /** Assignment envelope key for this task's already-derived partition. */
    public String assignmentKey() {
        return taskAssignmentKeyFromOwner(ownerKey);
    }

    private static String taskAssignmentKeyFromOwner(String ownerKey) {
        if (!ownerKey.endsWith(":owner")) {
            throw new IllegalArgumentException("ownerKey must end with :owner");
        }
        return ownerKey.substring(0, ownerKey.length() - ":owner".length()) + ":assignment";
    }

    private static String partitionRoot(int partition) {
        if (partition < 0) {
            throw new IllegalArgumentException("partition cannot be negative");
        }
        return PREFIX + "{" + hashTag(partition) + "}:";
    }

    private static String hashTag(int partition) {
        return "p" + partition;
    }

    private static String encode(String value) {
        return Base64.getUrlEncoder().withoutPadding()
                .encodeToString(value.getBytes(StandardCharsets.UTF_8));
    }

    private static boolean containsTag(String key, String expectedTag) {
        int open = key.indexOf('{');
        int close = key.indexOf('}', open + 1);
        return open >= 0 && close > open && expectedTag.equals(key.substring(open, close + 1));
    }

    private static String requireText(String value, String name) {
        Objects.requireNonNull(value, name + " cannot be null");
        if (value.isBlank()) {
            throw new IllegalArgumentException(name + " cannot be blank");
        }
        return value;
    }
}