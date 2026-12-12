package tech.kayys.gamelan.dispatcher;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class RedisGrpcTaskStreamScriptsTest {

    @Test
    void assignmentCommandUsesOnlyKeysFromTheSamePartitionAndPersistsContextAsStrings() {
        RedisGrpcTaskStreamKeyspace keyspace =
                RedisGrpcTaskStreamKeyspace.forTask("run-1:node-1:1", "executor/a", 64);
        DispatchContext context = new DispatchContext("lease-123", 9_007_199_254_740_993L);

        var command = RedisGrpcTaskStreamScripts.assignCommand(
                keyspace, "payload-one", "executor/a", context);

        assertEquals("4", command.get(1));
        assertEquals(keyspace.streamKey(), command.get(2));
        assertEquals(keyspace.ownerKey(), command.get(3));
        assertEquals(keyspace.messageKey(), command.get(4));
        assertEquals(keyspace.assignmentKey(), command.get(5));
        assertEquals("payload-one", command.get(6));
        assertEquals("executor/a", command.get(7));
        assertEquals("lease-123", command.get(8));
        assertEquals("9007199254740993", command.get(9));
        assertTrue(command.get(2).contains("{" + keyspace.hashTag() + "}"));
        assertTrue(command.get(3).contains("{" + keyspace.hashTag() + "}"));
        assertTrue(command.get(4).contains("{" + keyspace.hashTag() + "}"));
        assertTrue(command.get(5).contains("{" + keyspace.hashTag() + "}"));
    }

    @Test
    void assignmentCommandRejectsMissingPayloadOrExecutor() {
        RedisGrpcTaskStreamKeyspace keyspace =
                RedisGrpcTaskStreamKeyspace.forTask("run-1:node-1:1", "executor-a", 64);

        assertThrows(IllegalArgumentException.class,
                () -> RedisGrpcTaskStreamScripts.assignCommand(keyspace, "", "executor-a"));
        assertThrows(IllegalArgumentException.class,
                () -> RedisGrpcTaskStreamScripts.assignCommand(keyspace, "payload", " "));
    }

    @Test
    void fencedAssignmentRequiresLeaseId() {
        RedisGrpcTaskStreamKeyspace keyspace =
                RedisGrpcTaskStreamKeyspace.forTask("run-1:node-1:1", "executor-a", 64);

        assertThrows(IllegalArgumentException.class,
                () -> RedisGrpcTaskStreamScripts.assignCommand(
                        keyspace, "payload", "executor-a", new DispatchContext("", 1L)));
    }

    @Test
    void unfencedAssignmentRemainsCompatible() {
        RedisGrpcTaskStreamKeyspace keyspace =
                RedisGrpcTaskStreamKeyspace.forTask("run-1:node-1:1", "executor-a", 64);

        var command = RedisGrpcTaskStreamScripts.assignCommand(keyspace, "payload", "executor-a");

        assertEquals("", command.get(8));
        assertEquals("0", command.get(9));
    }

    @Test
    void assignmentCommandRejectsNullKeyspace() {
        assertThrows(NullPointerException.class,
                () -> RedisGrpcTaskStreamScripts.assignCommand(null, "payload", "executor-a"));
    }
}
