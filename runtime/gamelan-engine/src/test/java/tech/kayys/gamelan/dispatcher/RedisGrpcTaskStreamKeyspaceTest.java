package tech.kayys.gamelan.dispatcher;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class RedisGrpcTaskStreamKeyspaceTest {

    @Test
    void allKeysForTaskShareOneClusterHashTag() {
        RedisGrpcTaskStreamKeyspace keys =
                RedisGrpcTaskStreamKeyspace.forTask("run-1:node-2:1", "executor-{west}", 64);

        String tag = "{" + keys.hashTag() + "}";
        assertTrue(keys.streamKey().contains(tag));
        assertTrue(keys.ownerKey().contains(tag));
        assertTrue(keys.messageKey().contains(tag));
        assertTrue(keys.assignmentKey().contains(tag));
        assertTrue(keys.inFlightKey().contains(tag));
        assertTrue(keys.hashTag().matches("p[0-9]+"));
    }

    @Test
    void partitionIsStableForSameTaskAndPartitionCount() {
        RedisGrpcTaskStreamKeyspace first =
                RedisGrpcTaskStreamKeyspace.forTask("task-123", "executor-a", 64);
        RedisGrpcTaskStreamKeyspace second =
                RedisGrpcTaskStreamKeyspace.forTask("task-123", "executor-b", 64);

        assertEquals(first.partition(), second.partition());
        assertEquals(first.hashTag(), second.hashTag());
        assertNotEquals(first.streamKey(), second.streamKey());
    }

    @Test
    void executorAndTaskIdentifiersCannotInjectRedisHashTags() {
        RedisGrpcTaskStreamKeyspace keys =
                RedisGrpcTaskStreamKeyspace.forTask("task:{other}", "executor:{other}", 64);

        assertTrue(keys.streamKey().contains("executor:"));
        assertTrue(keys.ownerKey().contains(":owner"));
        assertEquals(1, keys.streamKey().chars().filter(ch -> ch == '{').count());
        assertEquals(1, keys.ownerKey().chars().filter(ch -> ch == '{').count());
    }

    @Test
    void executorCanDeriveEveryPartitionInboxWithoutChangingTaskPlacement() {
        String executor = "executor-{west}";
        String task = "task-123";
        RedisGrpcTaskStreamKeyspace assigned =
                RedisGrpcTaskStreamKeyspace.forTask(task, executor, 64);

        for (int partition = 0; partition < 64; partition++) {
            String stream = RedisGrpcTaskStreamKeyspace.executorStreamKey(executor, partition);
            String inFlight = RedisGrpcTaskStreamKeyspace.executorInFlightKey(executor, partition);
            String expectedTag = "{p" + partition + "}";

            assertTrue(stream.contains(expectedTag));
            assertTrue(inFlight.contains(expectedTag));
            assertEquals(stream, RedisGrpcTaskStreamKeyspace.executorStreamKey(executor, partition));
        }

        assertEquals(
                RedisGrpcTaskStreamKeyspace.executorStreamKey(executor, assigned.partition()),
                assigned.streamKey());
        assertEquals(
                RedisGrpcTaskStreamKeyspace.executorInFlightKey(executor, assigned.partition()),
                assigned.inFlightKey());
    }

    @Test
    void taskMetadataKeysArePartitionScopedAndShareExecutorInboxSlot() {
        int partition = 17;
        String tag = "{p17}";

        assertTrue(RedisGrpcTaskStreamKeyspace.taskOwnerKey("task:{x}", partition).contains(tag));
        assertTrue(RedisGrpcTaskStreamKeyspace.taskMessageKey("task:{x}", partition).contains(tag));
        assertTrue(RedisGrpcTaskStreamKeyspace.taskAssignmentKey("task:{x}", partition).contains(tag));
        assertTrue(RedisGrpcTaskStreamKeyspace.executorStreamKey("executor", partition).contains(tag));
        assertTrue(RedisGrpcTaskStreamKeyspace.executorInFlightKey("executor", partition).contains(tag));
    }

    @Test
    void rejectsInvalidInputs() {
        assertThrows(IllegalArgumentException.class,
                () -> RedisGrpcTaskStreamKeyspace.forTask("task", "executor", 0));
        assertThrows(IllegalArgumentException.class,
                () -> RedisGrpcTaskStreamKeyspace.forTask(" ", "executor", 64));
        assertThrows(IllegalArgumentException.class,
                () -> RedisGrpcTaskStreamKeyspace.forTask("task", " ", 64));
    }

    @Test
    void rejectsKeysWithMismatchedHashTags() {
        assertThrows(IllegalArgumentException.class, () ->
                new RedisGrpcTaskStreamKeyspace(
                        1, "p1",
                        "gamelan:{p1}:stream",
                        "gamelan:{p2}:owner",
                        "gamelan:{p1}:message",
                        "gamelan:{p1}:assignment",
                        "gamelan:{p1}:in-flight"));
    }
}
