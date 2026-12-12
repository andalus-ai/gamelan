package tech.kayys.gamelan.dispatcher;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class RedisGrpcTaskStreamScriptsTest {

    @Test
    void assignmentCommandUsesOnlyKeysFromTheSamePartition() {
        RedisGrpcTaskStreamKeyspace keyspace =
                RedisGrpcTaskStreamKeyspace.forTask("run-1:node-1:1", "executor/a", 64);

        var command = RedisGrpcTaskStreamScripts.assignCommand(keyspace, "{\\"task\\":1}", "executor/a");

        assertEquals("3", command.get(1));
        assertEquals(keyspace.streamKey(), command.get(2));
        assertEquals(keyspace.ownerKey(), command.get(3));
        assertEquals(keyspace.messageKey(), command.get(4));
        assertEquals("{\\"task\\":1}", command.get(5));
        assertEquals("executor/a", command.get(6));
        assertTrue(command.get(2).contains("{" + keyspace.hashTag() + "}"));
        assertTrue(command.get(3).contains("{" + keyspace.hashTag() + "}"));
        assertTrue(command.get(4).contains("{" + keyspace.hashTag() + "}"));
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
    void assignmentCommandRejectsNullKeyspace() {
        assertThrows(NullPointerException.class,
                () -> RedisGrpcTaskStreamScripts.assignCommand(null, "payload", "executor-a"));
    }
}
